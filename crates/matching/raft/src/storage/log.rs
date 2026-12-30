use std::fmt::Debug;
use std::fs;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

use match_core::RULE_VERSIONS;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{EntryPayload, LogState, OptionalSend, RaftLogReader};
use raft_log::api::raft_log_writer::RaftLogWriter;
use raft_log::codeq::{Decode, Encode, OffsetWriter};
use raft_log::{Config, FlushMetrics, RaftLog};
use rmp_serde::decode::Error as DecodeError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, watch};

use crate::Activation;
use crate::config::{Entry, LogId, MatchRaft, RaftPayload, TypeConfig, Vote, cluster_id};
use crate::invalid;
use crate::metrics::{GroupMetrics, monotonic_ns};
use crate::storage::snapshot::persist;

const MAX_SENT_COMMANDS: usize = 1 << 16;
const PURGE_SEGMENTS: usize = 2;
const PURGE_PAUSE: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MsgPack<T>(T);

impl<T: Serialize> Encode for MsgPack<T> {
    fn encode<W: io::Write>(&self, mut w: W) -> io::Result<usize> {
        let mut writer = OffsetWriter::new(&mut w);
        rmp_serde::encode::write(&mut writer, &self.0).map_err(io::Error::other)?;
        Ok(writer.offset())
    }
}

impl<T: DeserializeOwned> Decode for MsgPack<T> {
    fn decode<R: io::Read>(r: R) -> io::Result<Self> {
        rmp_serde::from_read(r).map(Self).map_err(|e| match e {
            DecodeError::InvalidMarkerRead(io) | DecodeError::InvalidDataRead(io) => io,
            e => invalid(e),
        })
    }
}

struct Flushed(Option<Box<dyn FnOnce(io::Result<()>) + Send>>);

impl Flushed {
    fn new(done: impl FnOnce(io::Result<()>) + Send + 'static) -> Self {
        Self(Some(Box::new(done)))
    }
}

impl raft_log::Callback for Flushed {
    fn send(mut self, result: io::Result<()>) {
        if let Some(done) = self.0.take() {
            done(result);
        }
    }
}

impl Drop for Flushed {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done(Err(io::Error::other("the WAL writer stopped")));
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct WalTypes;

impl raft_log::Types for WalTypes {
    type LogId = MsgPack<LogId>;
    type LogPayload = (u32, MsgPack<Entry>);
    type Vote = MsgPack<Vote>;
    type Callback = Flushed;
    type UserData = MsgPack<String>;

    fn log_index(log_id: &Self::LogId) -> u64 {
        log_id.0.index
    }

    fn payload_size(payload: &Self::LogPayload) -> u64 {
        payload.encode(io::sink()).unwrap_or(0) as u64
    }
}

#[derive(Clone)]
pub(crate) struct LogStore {
    log: Arc<RwLock<RaftLog<WalTypes>>>,
    metrics: Arc<GroupMetrics>,
    lifetime: watch::Sender<()>,
    pub version: Arc<AtomicU32>,
}

impl LogStore {
    pub fn open(
        dir: &Path,
        identity: &impl Serialize,
        segment_bytes: usize,
        metrics: Arc<GroupMetrics>,
    ) -> io::Result<Self> {
        let identity = bincode::serialize(identity).map_err(io::Error::other)?;
        check_identity(dir, &identity)?;
        let mut config = Config::new(dir.join("wal").to_string_lossy());
        config.wal.flush_batch_wait = Some(Duration::ZERO);
        config.wal.chunk_max_size = Some(segment_bytes);
        let mut log = RaftLog::<WalTypes>::open(Arc::new(config))?;
        let chunks = log.stat();
        let wal = &log.config().wal;
        for chunk in chunks.closed_chunks.iter().chain([&chunks.open_chunk]) {
            rewrite(Path::new(&wal.chunk_path(chunk.chunk_id)))?;
        }
        wal.sync_dir()?;
        flush(&mut log)?;
        Ok(Self {
            log: Arc::new(RwLock::new(log)),
            metrics,
            lifetime: watch::channel(()).0,
            version: Arc::new(AtomicU32::new(Activation::default().version)),
        })
    }

    pub async fn flush_metrics(&self) -> FlushMetrics {
        self.log.read().await.stat().flush_metrics
    }

    pub async fn purge_wal(self, raft: MatchRaft, keep: u64) {
        let mut snapshots = raft.watch_snapshot_progress();
        let mut seen = None;
        while let Ok(Some(id)) = snapshots.wait_until(|s| *s > seen).await {
            seen = Some(id);
            let Some(end) = id.index.checked_sub(keep) else {
                continue;
            };
            let chunks = self.log.read().await.stat().closed_chunks;
            let steps = chunks
                .iter()
                .skip(PURGE_SEGMENTS - 1)
                .step_by(PURGE_SEGMENTS)
                .filter_map(|chunk| chunk.log_state.last())
                .map(|id| id.0.index)
                .take_while(|&index| index < end);
            for upto in steps.chain([end]) {
                if raft.trigger().purge_log(upto).await.is_err() {
                    return;
                }
                let done = raft
                    .wait(None)
                    .metrics(|m| m.purged.is_some_and(|p| p.index >= upto), "WAL purge")
                    .await;
                if done.is_err() {
                    return;
                }
                if upto < end {
                    tokio::time::sleep(PURGE_PAUSE).await;
                }
            }
        }
    }

    async fn read(&self, start: u64, end: u64, max_commands: usize) -> io::Result<Vec<Entry>> {
        let log = self.log.read().await;
        let end = end.min(log.log_state().last().map_or(0, |id| id.0.index + 1));
        let (mut entries, mut commands) = (Vec::new(), 0);
        if start >= end {
            return Ok(entries);
        }
        for entry in log.read(start, end) {
            let (version, MsgPack(entry)) = entry?.1;
            if !RULE_VERSIONS.contains(&version) {
                return Err(invalid("unsupported matching rules in WAL"));
            }
            if let EntryPayload::Normal(RaftPayload::Batch { commands: sent, .. }) = &entry.payload
            {
                commands += sent.len();
            }
            entries.push(entry);
            if commands >= max_commands {
                break;
            }
        }
        Ok(entries)
    }

    pub async fn contains(&self, id: LogId) -> io::Result<bool> {
        let entries = self.read(id.index, id.index + 1, usize::MAX).await?;
        let entry = entries.first();
        let entry = entry.ok_or_else(|| invalid("incomplete recovery log"))?;
        Ok(entry.log_id() == id)
    }

    pub async fn cluster(&self) -> Option<String> {
        let log = self.log.read().await;
        log.log_state().user_data.as_ref().map(|id| id.0.clone())
    }

    pub async fn wait_for_close(self) {
        let mut closed = self.lifetime.subscribe();
        drop(self);
        let _ = closed.changed().await;
    }
}

fn rewrite(path: &Path) -> io::Result<()> {
    let file = fs::File::options().read(true).write(true).open(path)?;
    let (mut buffer, mut offset) = (vec![0; 1 << 20], 0);
    loop {
        let read = file.read_at(&mut buffer, offset)?;
        if read == 0 {
            return file.sync_all();
        }
        file.write_all_at(&buffer[..read], offset)?;
        offset += read as u64;
    }
}

fn flush(log: &mut RaftLog<WalTypes>) -> io::Result<()> {
    log.flush(true, None)?;
    log.wait_worker_idle()
}

async fn persisted(mut log: OwnedRwLockWriteGuard<RaftLog<WalTypes>>) -> io::Result<()> {
    tokio::task::spawn_blocking(move || flush(&mut log)).await?
}

fn check_identity(dir: &Path, identity: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let (marker, wal) = (dir.join("group.meta"), dir.join("wal"));
    match fs::read(&marker) {
        Ok(stored) if stored != identity => {
            return Err(invalid(
                "WAL group identity mismatch, the role or the contract range changed",
            ));
        }
        Ok(_) if !wal.is_dir() => return Err(invalid("missing WAL segment directory")),
        Ok(_) => return Ok(()),
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        Err(_) => {}
    }
    if fs::read_dir(dir)?.next().is_some() {
        return Err(invalid("missing group.meta in non-empty WAL directory"));
    }
    fs::create_dir(wal)?;
    persist(&marker, identity)
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
        let start = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => n.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&n) => n.saturating_add(1),
            Bound::Excluded(&n) => n,
            Bound::Unbounded => u64::MAX,
        };
        self.read(start, end, usize::MAX).await
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        self.read(start, end, MAX_SENT_COMMANDS).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.log.read().await.log_state().vote().map(|v| v.0))
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let log = self.log.read().await;
        let purged = log.log_state().purged().map(|id| id.0);
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: log.log_state().last().map(|id| id.0).or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let mut log = self.log.clone().write_owned().await;
        log.save_vote(MsgPack(*vote))?;
        persisted(log).await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        if let Some(id) = committed {
            self.log.write().await.commit(MsgPack(id))?;
        }
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.log.read().await.log_state().committed().map(|id| id.0))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let start_ns = monotonic_ns();
        let metrics = self.metrics.clone();
        let flushed = move |result| {
            metrics.wal_flush_ns.record_since(start_ns);
            callback.io_completed(result);
        };
        let mut log = self.log.write().await;
        let mut cluster = None;
        let entries = entries.into_iter().inspect(|e| {
            if let EntryPayload::Membership(members) = &e.payload {
                cluster = cluster_id(members);
            }
        });
        let version = self.version.load(Relaxed);
        log.append(entries.map(|e| (MsgPack(e.log_id()), (version, MsgPack(e)))))?;
        if let Some(id) = cluster {
            log.save_user_data(Some(MsgPack(id)))?;
        }
        log.flush(true, Some(Flushed::new(flushed)))?;
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let from = last.map_or(0, |id| id.index + 1);
        let mut log = self.log.write().await;
        if (log.log_state().last()).is_some_and(|id| id.0.index >= from) {
            log.truncate(from)?;
        }
        Ok(())
    }

    async fn purge(&mut self, id: LogId) -> io::Result<()> {
        let mut log = self.log.clone().write_owned().await;
        if (log.log_state().purged()).is_none_or(|purged| purged.0.index < id.index) {
            log.purge(MsgPack(id))?;
            persisted(log).await?;
        }
        Ok(())
    }
}
