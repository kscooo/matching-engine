use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{Stream, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::impls::ProgressResponder;
use openraft::raft::WriteOption;
use openraft::storage::{EntryResponder, RaftLogReader, RaftStateMachine};
use openraft::{BasicNode, EntryPayload, OptionalSend, RaftSnapshotBuilder, ReadPolicy};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::spawn_blocking;
use tokio::time::timeout;

use crate::ledger::risk::{Command, Phase, Policy};
use crate::ledger::{Changes, Draft, Input, Markets, Notice, Output, Shard, State};
use crate::now;
use crate::risk_runtime::Runtime;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Changes,
        R = (),
        NodeId = u64,
        Node = BasicNode,
);

pub type Raft = openraft::Raft<TypeConfig, Machine>;
pub type Entry = openraft::alias::EntryOf<TypeConfig>;
pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
pub type Vote = openraft::alias::VoteOf<TypeConfig>;
pub type Meta = openraft::alias::SnapshotMetaOf<TypeConfig>;
pub type Snapshot = openraft::alias::SnapshotOf<TypeConfig, Bytes>;
type Membership = openraft::alias::StoredMembershipOf<TypeConfig>;
pub type Feed = broadcast::Sender<Arc<(u64, Notice)>>;

#[derive(Default)]
pub struct Inner {
    pub applied: Option<LogId>,
    pub state: State,
    stops: BTreeSet<(u32, u64, u64)>,
    pub batches: BTreeSet<u64>,
    pub feeds: BTreeMap<u64, Feed>,
    pub pending: BTreeSet<(u64, u64)>,
    membership: Membership,
    current: Option<Snapshot>,
}

impl Inner {
    fn index(&mut self, delta: &State) {
        for (&id, b) in &delta.risk.batches {
            if matches!(b.phase, Phase::Ready | Phase::Adl | Phase::InFlight(_)) {
                self.batches.insert(id);
            } else {
                self.batches.remove(&id);
            }
        }
        for (&user, account) in &delta.users {
            if let Some(old) = self.state.users.get(&user) {
                for (&key, c) in &old.risk.conditions {
                    self.stops.remove(&(c.contract_id, user, key));
                }
                for p in old.orders.values().filter_map(|o| o.pending.as_ref()) {
                    self.pending.remove(&(user, p.client_id));
                }
            }
            self.stops.extend(
                account
                    .risk
                    .conditions
                    .iter()
                    .map(|(&key, c)| (c.contract_id, user, key)),
            );
            self.pending.extend(
                account
                    .orders
                    .values()
                    .filter_map(|o| Some((user, o.pending.as_ref()?.client_id))),
            );
        }
    }
}

#[derive(Clone)]
pub struct Machine {
    pub inner: Arc<RwLock<Inner>>,
    pub progress: watch::Sender<u64>,
    pub updates: broadcast::Sender<(u64, Option<Vec<u64>>)>,
    path: Arc<PathBuf>,
    adopt: bool,
    identity: Arc<String>,
    serial: Arc<tokio::sync::Mutex<()>>,
}

pub fn persist(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = path.parent().expect("directory");
    let mut file = NamedTempFile::new_in(dir)?;
    file.write_all(data)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(dir)?.sync_all()
}

#[derive(Serialize, Deserialize)]
struct Image {
    identity: String,
    meta: Meta,
    ledger: State,
}

fn unpack(data: Bytes, identity: &str) -> io::Result<Inner> {
    let (body, sum) = data
        .split_last_chunk::<32>()
        .ok_or_else(|| io::Error::other("short image"))?;
    if Sha256::digest(body)[..] != sum[..] {
        return Err(io::Error::other("corrupt image"));
    }
    let Image {
        identity: stored,
        meta,
        ledger,
    } = rmp_serde::from_slice(body).map_err(io::Error::other)?;
    if stored != identity || meta.last_log_id.is_none() {
        return Err(io::Error::other("wrong image"));
    }
    let mut inner = Inner {
        applied: meta.last_log_id,
        membership: meta.last_membership.clone(),
        current: Some(Snapshot {
            meta,
            snapshot: data,
        }),
        ..Default::default()
    };
    inner.index(&ledger);
    inner.state = ledger;
    Ok(inner)
}

impl Machine {
    pub fn load(path: PathBuf, identity: String, adopt: bool) -> io::Result<Self> {
        let inner = match fs::read(&path) {
            Ok(data) => unpack(data.into(), &identity)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Inner::default(),
            Err(e) => return Err(e),
        };
        let index = inner.applied.map_or(0, |id| id.index);
        Ok(Self {
            inner: Arc::new(RwLock::new(inner)),
            progress: watch::channel(index).0,
            updates: broadcast::channel(4096).0,
            path: Arc::new(path),
            adopt,
            identity: Arc::new(identity),
            serial: Default::default(),
        })
    }

    pub fn current(&self) -> Option<Snapshot> {
        self.inner.read().current.clone()
    }

    pub async fn follow(self, mut log: crate::wal::LogStore, peers: Vec<String>) {
        let client = reqwest::Client::new();
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let after = self
                .current()
                .and_then(|v| v.meta.last_log_id)
                .map_or(0, |p| p.index);
            if after >= *self.progress.borrow() {
                continue;
            }
            for source in &peers {
                let response = client
                    .get(format!("{source}/{after}"))
                    .timeout(Duration::from_secs(10))
                    .send()
                    .await;
                let Ok(response) = response else {
                    continue;
                };
                if response.status() != reqwest::StatusCode::OK {
                    continue;
                }
                let Ok(bytes) = response.bytes().await else {
                    continue;
                };
                match self.adopt_image(&mut log, bytes).await {
                    Ok(true) => break,
                    Ok(false) => {}
                    Err(error) => tracing::warn!(%error,"rejected learner snapshot"),
                }
            }
        }
    }

    async fn adopt_image(&self, log: &mut crate::wal::LogStore, data: Bytes) -> Result<bool> {
        let identity = self.identity.clone();
        let image =
            spawn_blocking(move || unpack(data, &identity).map(|v| v.current.unwrap())).await??;
        let id = image.meta.last_log_id.context("empty learner image")?;
        let _guard = self.serial.lock().await;
        {
            let inner = self.inner.read();
            if inner.applied.is_none_or(|p| id.index > p.index)
                || inner
                    .current
                    .as_ref()
                    .is_some_and(|s| s.meta.last_log_id >= Some(id))
                || inner.membership != image.meta.last_membership
            {
                return Ok(false);
            }
        }
        let entries = log.try_get_log_entries(id.index..=id.index).await?;
        ensure!(
            entries.first().is_some_and(|e| e.log_id() == id),
            "image does not match committed WAL"
        );
        let path = self.path.clone();
        let data = image.snapshot.clone();
        spawn_blocking(move || persist(&path, &data)).await??;
        self.inner.write().current = Some(image);
        Ok(true)
    }

    fn build(&self) -> io::Result<Snapshot> {
        let image = {
            let inner = self.inner.read();
            Image {
                identity: (*self.identity).clone(),
                meta: Meta {
                    last_log_id: inner.applied,
                    last_membership: inner.membership.clone(),
                },
                ledger: inner.state.clone(),
            }
        };
        let mut bytes = rmp_serde::to_vec_named(&image).map_err(io::Error::other)?;
        bytes.extend_from_slice(&Sha256::digest(&bytes));
        persist(&self.path, &bytes)?;
        let snapshot = Snapshot {
            meta: image.meta,
            snapshot: bytes.into(),
        };
        self.inner.write().current = Some(snapshot.clone());
        Ok(snapshot)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for Machine {
    type SnapshotData = Bytes;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        let _guard = self.serial.lock().await;
        if self.adopt {
            return self
                .current()
                .ok_or_else(|| io::Error::other("no learner image"));
        }
        let this = self.clone();
        spawn_blocking(move || this.build()).await?
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotData = Bytes;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, Membership)> {
        let inner = self.inner.read();
        Ok((inner.applied, inner.membership.clone()))
    }

    async fn apply<S>(&mut self, mut stream: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = stream.try_next().await? {
            let id = entry.log_id();
            let mut inner = self.inner.write();
            let mut touched = Vec::new();
            match entry.payload {
                EntryPayload::Blank => {}
                EntryPayload::Membership(m) => inner.membership = Membership::new(Some(id), m),
                EntryPayload::Normal(changes) => {
                    if self.updates.receiver_count() > 0 {
                        touched.extend(changes.values.users.keys().copied());
                    }
                    inner.index(&changes.values);
                    inner.state.apply(changes.values);
                    for notice in changes.notices {
                        if let Some(feed) = inner.feeds.get(&notice.user_id) {
                            let _ = feed.send(Arc::new((id.index, notice)));
                        }
                    }
                }
            }
            inner.applied = Some(id);
            self.progress.send_replace(id.index);
            let _ = self.updates.send((id.index, Some(touched)));
            if let Some(tx) = responder {
                tx.send(());
            }
        }
        Ok(())
    }

    async fn install_snapshot(&mut self, meta: &Meta, data: Bytes) -> io::Result<()> {
        let _guard = self.serial.lock().await;
        let this = self.clone();
        let expected = meta.clone();
        let next = spawn_blocking(move || {
            let next = unpack(data.clone(), &this.identity)?;
            if next.current.as_ref().map(|s| &s.meta) != Some(&expected)
                || next.applied < this.inner.read().applied
            {
                return Err(io::Error::other("invalid snapshot position"));
            }
            persist(&this.path, &data)?;
            Ok(next)
        })
        .await??;
        let index = next.applied.unwrap().index;
        *self.inner.write() = next;
        self.progress.send_replace(index);
        let _ = self.updates.send((index, None));
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        Ok(self.current())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
}

type Answer = Result<Output, String>;
type Job = (Input, oneshot::Sender<Option<Answer>>);

pub struct Group {
    pub raft: Raft,
    pub sm: Machine,
    pub shard: Shard,
    pub shards: Shard,
    pub markets: Arc<RwLock<Markets>>,
    pub ttl: u64,
    pub risk: Runtime,
    queue: mpsc::Sender<Job>,
}

impl Group {
    pub fn start(
        raft: Raft,
        sm: Machine,
        shard: Shard,
        shards: Shard,
        markets: Arc<RwLock<Markets>>,
        ttl: u64,
        policy: Option<Policy>,
    ) -> Arc<Self> {
        let (queue, mut rx) = mpsc::channel(4096);
        let group = Arc::new(Self {
            raft,
            sm,
            shard,
            shards,
            markets,
            ttl,
            risk: Runtime::new(policy),
            queue,
        });
        let writer = group.clone();
        tokio::spawn(async move {
            let mut jobs = vec![];
            while rx.recv_many(&mut jobs, 64).await > 0 {
                let (inputs, replies): (Vec<_>, Vec<_>) = jobs.drain(..).unzip();
                let results = timeout(Duration::from_secs(4), writer.commit(inputs)).await;
                let mut answers = match results {
                    Ok(Ok(ok)) => ok.into_iter(),
                    Ok(Err(error)) => {
                        tracing::warn!(shard=writer.shard,%error,"batch outcome unknown");
                        Vec::new().into_iter()
                    }
                    Err(_) => {
                        tracing::warn!(shard = writer.shard, "batch timed out");
                        Vec::new().into_iter()
                    }
                };
                for tx in replies {
                    let _ = tx.send(answers.next());
                }
            }
        });
        group
    }

    pub fn trigger(&self, price: crate::prices::Price, value: i64) {
        if self.raft.as_leader().is_err() {
            return;
        }
        let inner = self.sm.inner.read();
        let id = price.contract_id;
        for &(_, user, key) in inner.stops.range((id, 0, 0)..=(id, u64::MAX, u64::MAX)) {
            let c = &inner.state.users[&user].risk.conditions[&key];
            if c.triggered(value)
                && self
                    .enqueue(Input::Risk(Command::Trigger(user, key, price)))
                    .is_err()
            {
                tracing::warn!(
                    shard = self.shard,
                    contract = id,
                    "condition queue unavailable"
                );
                return;
            }
        }
    }

    fn enqueue(&self, input: Input) -> Result<oneshot::Receiver<Option<Answer>>> {
        let (tx, rx) = oneshot::channel();
        self.raft
            .as_leader()
            .map_err(|_| anyhow::anyhow!("not leader"))?;
        self.queue
            .try_send((input, tx))
            .map_err(|_| anyhow::anyhow!("busy"))?;
        Ok(rx)
    }

    pub async fn submit(&self, input: Input) -> Result<Answer> {
        timeout(Duration::from_secs(5), self.enqueue(input)?)
            .await??
            .context("retry with same client_id")
    }

    pub async fn barrier(&self) -> Result<()> {
        timeout(
            Duration::from_secs(1),
            self.raft.ensure_linearizable(ReadPolicy::ReadIndex),
        )
        .await??;
        Ok(())
    }

    async fn commit(&self, inputs: Vec<Input>) -> Result<Vec<Answer>> {
        let leader = self.raft.as_leader()?.to_committed_leader_id();
        self.barrier().await?;
        let (base, changes, answers) = {
            let inner = self.sm.inner.read();
            let base = inner.applied.context("empty log")?;
            ensure!(base.committed_leader_id() == &leader, "term changed");
            let state = &inner.state;
            let mut changes = Changes::default();
            changes.values.serial = state.serial;
            changes.values.archived = state.archived;
            changes.values.pushed = state.pushed;
            let markets = self.markets.read();
            let mut draft = Draft {
                policy: self.risk.policy.as_ref(),
                term: leader.term,
                base: state,
                active_batches: &inner.batches,
                changes,
                markets: &markets,
                shard: self.shard,
                shards: self.shards,
                index: base.index + 1,
                now: now(),
                ttl: self.ttl,
            };
            let answers = inputs
                .into_iter()
                .map(|i| {
                    if let Input::Risk(Command::Propose(l, _) | Command::Indicators(l, _, _)) = &i
                        && !self.risk.active(*l)
                    {
                        return Err("expired lease".to_owned());
                    }
                    let save = (!matches!(i, Input::Client(_) | Input::Archive { .. }))
                        .then(|| draft.changes.clone());
                    draft.run(i).map_err(|e| {
                        if let Some(previous) = save {
                            draft.changes = previous;
                        }
                        e.to_string()
                    })
                })
                .collect::<Vec<_>>();
            (base, draft.changes, answers)
        };
        if answers.iter().all(Result::is_err) {
            return Ok(answers);
        }
        let (responder, done) = ProgressResponder::complete_only();
        self.raft
            .write(changes)
            .with_option(WriteOption::expect_leader(leader).with_last_log_id(base))
            .responder(responder)
            .await?;
        done.await??;
        Ok(answers)
    }
}
