use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use adl_service::{Lamps, Page, Pull, Select, Selection, Summary, candidates};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use futures::{StreamExt, stream};
use openraft::async_runtime::WatchReceiver;
use parking_lot::Mutex;
use rdkafka::producer::FutureProducer;
use reqwest::Client;
use risk_engine::{Index, Marks, Proposal};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio::time::sleep;

use crate::consensus::Group;
use crate::ledger::{
    Input, Output, Shard,
    risk::{Ack, Batch, Command, Lease, Phase, Policy, Task, live},
};
use crate::{Config, now, service::App};

#[derive(Default)]
struct Mirror {
    applied: u64,
    index: Index,
    marks: Marks,
    grant: Option<(Lease, Instant)>,
}

#[derive(Default)]
pub struct Runtime {
    pub policy: Option<Policy>,
    mirror: Mutex<Mirror>,
    heartbeat: Mutex<Option<(Lease, Instant)>>,
    gate: tokio::sync::Mutex<()>,
}

impl Runtime {
    pub fn new(policy: Option<Policy>) -> Self {
        Self {
            policy,
            ..Default::default()
        }
    }
    pub fn active(&self, lease: Lease) -> bool {
        self.heartbeat
            .lock()
            .is_some_and(|(l, until)| l == lease && until > Instant::now())
    }
}

#[derive(Serialize, Deserialize)]
struct Beat {
    replica: u64,
    applied: u64,
}

#[derive(Serialize, Deserialize)]
struct Grant {
    lease: Lease,
    applied: u64,
}

impl App {
    fn auth(&self, h: &HeaderMap, id: Shard) -> Result<&Arc<Group>, StatusCode> {
        let p = self.config.risk.as_ref().ok_or(StatusCode::NOT_FOUND)?;
        if h.get("x-risk-token").and_then(|s| s.to_str().ok()) != Some(&p.token) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        self.groups.get(id as usize).ok_or(StatusCode::BAD_REQUEST)
    }
}

async fn apply(g: &Group, cmd: Command) -> Result<Output, StatusCode> {
    g.submit(Input::Risk(cmd))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map_err(|e| {
            tracing::debug!(shard=g.shard,%e,"risk proposal rejected");
            StatusCode::CONFLICT
        })
}

async fn beat(
    State(n): State<App>,
    headers: HeaderMap,
    Path(id): Path<Shard>,
    Json(b): Json<Beat>,
) -> Result<Json<Grant>, StatusCode> {
    let g = n.auth(&headers, id)?;
    let _guard = g.risk.gate.lock().await;
    g.barrier()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let term = n
        .learner_term(g, b.replica, b.applied)
        .ok_or(StatusCode::CONFLICT)?;
    let mut lease = g.sm.inner.read().state.risk.lease.unwrap_or_default();
    let at = *g.sm.progress.borrow();
    if b.applied == at && (lease.term != term || !g.risk.active(lease)) {
        apply(
            g,
            Command::Activate {
                replica: b.replica,
                applied: at,
                term,
            },
        )
        .await?;
        lease = g.sm.inner.read().state.risk.lease.unwrap();
    }
    if lease.term == term && lease.replica == b.replica && b.applied == at {
        let ttl = Duration::from_millis(g.risk.policy.as_ref().unwrap().lease_ms);
        *g.risk.heartbeat.lock() = Some((lease, Instant::now() + ttl));
    }
    Ok(Json(Grant {
        lease,
        applied: *g.sm.progress.borrow(),
    }))
}

async fn propose(
    State(n): State<App>,
    headers: HeaderMap,
    Path(id): Path<Shard>,
    Json(cmd): Json<Command>,
) -> Result<Json<bool>, StatusCode> {
    let g = n.auth(&headers, id)?;
    if !matches!(cmd, Command::Propose(..) | Command::Indicators(..)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    apply(g, cmd).await?;
    Ok(Json(true))
}

async fn task(
    State(n): State<App>,
    headers: HeaderMap,
    Json(t): Json<Task>,
) -> Result<Json<Ack>, StatusCode> {
    let g = n.auth(&headers, t.target)?;
    let Output::Adl(a) = apply(g, Command::Execute(t)).await? else {
        return Err(StatusCode::CONFLICT);
    };
    Ok(Json(a))
}

async fn confirm(
    State(n): State<App>,
    headers: HeaderMap,
    Json(ack): Json<Ack>,
) -> Result<Json<bool>, StatusCode> {
    let g = n.auth(&headers, ack.task.source)?;
    apply(g, Command::Confirm(ack)).await?;
    Ok(Json(true))
}

async fn state(
    State(n): State<App>,
    headers: HeaderMap,
    Path(id): Path<Shard>,
) -> Result<Json<Value>, StatusCode> {
    let g = n.auth(&headers, id)?;
    let mirror = g.risk.mirror.lock();
    let inner = g.sm.inner.read();
    let fund = crate::ledger::control::system_user(g.shard, g.shards, 1)
        .map_err(|_| StatusCode::CONFLICT)?;
    let view = inner.state.users.get(&fund);
    Ok(Json(
        json!({"applied":inner.applied.map(|l|l.index),"mirror":mirror.applied,"results":inner.state.risk,"fund":view.map(|a|json!({"available":a.available,"reserved":a.frozen})),
        "marks":live(&g.markets.read(),now(),g.ttl),"prices":inner.state.prices}),
    ))
}

async fn top(
    State(n): State<App>,
    headers: HeaderMap,
    Json(p): Json<Pull>,
) -> Result<Json<Page>, StatusCode> {
    let g = n.auth(&headers, p.shard)?;
    if p.limit == 0 || p.limit > 1024 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let m = g.risk.mirror.lock();
    let (lease, until) = m.grant.ok_or(StatusCode::CONFLICT)?;
    if until <= Instant::now()
        || m.applied != *g.sm.progress.borrow()
        || lease.term != g.raft.metrics().borrow_watched().current_term
    {
        return Err(StatusCode::CONFLICT);
    }
    let marks = live(&g.markets.read(), now(), g.ttl);
    let mut rows = candidates(&m.index, &marks, p.shard, p.contract_id, p.side, p.price)
        .map_err(|_| StatusCode::CONFLICT)?;
    let end = p.offset.saturating_add(p.limit);
    let more = rows.len() > end;
    if more {
        rows.select_nth_unstable_by_key(end, adl_service::Candidate::key);
        rows.truncate(end);
    }
    rows.sort_unstable_by_key(adl_service::Candidate::key);
    Ok(Json(Page {
        shard: p.shard,
        applied: m.applied,
        replica: lease.replica,
        generation: lease.generation,
        mark: marks[&p.contract_id],
        rows: rows.into_iter().skip(p.offset).take(p.limit).collect(),
        more,
    }))
}

pub fn router(config: Arc<Config>, groups: Vec<Arc<Group>>) -> Result<Router> {
    let Some(cfg) = config.risk.as_ref() else {
        return Ok(Router::new());
    };
    let client = Client::builder()
        .timeout(Duration::from_millis(cfg.lease_ms.max(1000)))
        .build()?;
    let producer = config
        .voters
        .contains(&config.node)
        .then(|| cfg.queue.producer())
        .transpose()?;
    for g in &groups {
        if let Some(producer) = &producer {
            tokio::spawn(relay(producer.clone(), g.clone(), client.clone()));
        } else {
            tokio::spawn(scanner(config.clone(), g.clone(), client.clone()));
        }
    }
    Ok(Router::new()
        .route("/risk/beat/{id}", post(beat))
        .route("/risk/propose/{id}", post(propose))
        .route("/risk/state/{id}", get(state))
        .route("/risk/task", post(task))
        .route("/risk/ack", post(confirm))
        .route("/risk/top", post(top))
        .with_state(App { config, groups }))
}

type Updates = broadcast::Receiver<(u64, Option<Vec<u64>>)>;

fn refresh(g: &Group, updates: &mut Updates) -> Result<(u64, Vec<Proposal>)> {
    let policy = g.risk.policy.as_ref().unwrap();
    let mut m = g.risk.mirror.lock();
    let mut dirty = BTreeSet::new();
    let mut reload = m.applied == 0;
    let mut next = m.applied;
    loop {
        match updates.try_recv() {
            Ok((i, _)) if i <= next => continue,
            Ok((i, Some(users))) if i == next + 1 => {
                next = i;
                dirty.extend(users);
            }
            Err(broadcast::error::TryRecvError::Empty) => break,
            _ => {
                reload = true;
                break;
            }
        }
    }
    {
        let inner = g.sm.inner.read();
        let applied = inner.applied.map_or(0, |l| l.index);
        if reload || applied != next {
            m.index = Index::default();
            for (&user_id, a) in &inner.state.users {
                m.index.replace(user_id, a.views(user_id));
            }
        } else {
            for user_id in dirty {
                let a = &inner.state.users[&user_id];
                m.index.replace(user_id, a.views(user_id));
            }
        }
        m.applied = applied;
    }
    let marks = live(&g.markets.read(), now(), g.ttl);
    for (&id, mark) in &marks {
        if m.marks.get(&id).is_none_or(|old| old.value != mark.value) {
            m.index.moved(id, mark.value);
        }
    }
    let plans = m.index.scan(&policy.rules, policy.version, &marks)?;
    m.marks = marks;
    Ok((m.applied, plans))
}

async fn indicators(g: &Group, client: &Client, url: &str, lease: Lease) -> Result<()> {
    let cfg = g.risk.policy.as_ref().unwrap();
    for (&id, service) in &cfg.adl {
        let summaries = {
            let m = g.risk.mirror.lock();
            let Some(&mark) = m.marks.get(&id) else {
                continue;
            };
            [-1, 1].map(|side| -> Result<_> {
                let scores = candidates(&m.index, &m.marks, g.shard, id, side, 0)?
                    .into_iter()
                    .map(|r| (r.user_id, r.score))
                    .collect();
                Ok(Summary {
                    shard: g.shard,
                    contract_id: id,
                    side,
                    mark,
                    scores,
                })
            })
        };
        let mut levels = Lamps::new();
        let mut complete = true;
        for s in summaries {
            let target = format!("{service}/summary");
            match adl_service::post::<Lamps>(client, &cfg.token, &target, &s?).await {
                Ok(batch) => levels.extend(batch),
                Err(_) => complete = false,
            }
        }
        if !complete {
            continue;
        }
        {
            let m = g.risk.mirror.lock();
            let inner = g.sm.inner.read();
            for &(user, _) in m.index.owners.get(&id).into_iter().flatten() {
                levels.entry(user).or_default();
            }
            levels.retain(|user, level| {
                inner
                    .state
                    .users
                    .get(user)
                    .is_some_and(|a| a.risk.adl.get(&id).copied().unwrap_or(0) != *level)
            });
        }
        if !levels.is_empty() {
            let command = Command::Indicators(lease, id, levels);
            adl_service::post::<bool>(client, &cfg.token, url, &command).await?;
        }
    }
    Ok(())
}

async fn scanner(config: Arc<Config>, g: Arc<Group>, client: Client) {
    let mut updates = g.sm.updates.subscribe();
    let policy = config.risk.as_ref().unwrap();
    let mut last = Instant::now();
    let mut lights = None::<tokio::task::JoinHandle<()>>;
    loop {
        sleep(Duration::from_millis(30)).await;
        let (applied, plans) = match refresh(&g, &mut updates) {
            Ok(pair) => pair,
            Err(e) => {
                tracing::error!(shard=g.shard,%e,"risk index rebuild");
                *g.risk.mirror.lock() = Mirror::default();
                continue;
            }
        };
        let leader = g.raft.metrics().borrow_watched().current_leader;
        let Some(addr) = leader.and_then(|id| config.peers.get(&id)) else {
            continue;
        };
        let start = Instant::now();
        let beat = Beat {
            replica: config.node,
            applied,
        };
        let url = format!("http://{addr}/risk/beat/{}", g.shard);
        let Ok(grant) = adl_service::post::<Grant>(&client, &policy.token, &url, &beat).await
        else {
            continue;
        };
        let lease = grant.lease;
        let until = start + Duration::from_millis(policy.lease_ms);
        if lease.replica != config.node || applied < grant.applied || until <= Instant::now() {
            g.risk.mirror.lock().grant = None;
            continue;
        }
        g.risk.mirror.lock().grant = Some((lease, until));
        let url = format!("http://{addr}/risk/propose/{}", g.shard);
        stream::iter(plans)
            .for_each_concurrent(16, |p| {
                let (client, url) = (&client, &url);
                async move {
                    let cmd = Command::Propose(lease, p);
                    let _ = adl_service::post::<bool>(client, &policy.token, url, &cmd).await;
                }
            })
            .await;
        if last.elapsed() >= Duration::from_millis((config.ttl_ms / 2).clamp(100, 1000))
            && lights.as_ref().is_none_or(|h| h.is_finished())
        {
            last = Instant::now();
            let (g, client) = (g.clone(), client.clone());
            lights = Some(tokio::spawn(async move {
                let _ = indicators(&g, &client, &url, lease).await;
            }));
        }
    }
}

async fn advance(producer: &FutureProducer, g: &Group, client: &Client, b: Batch) -> Result<()> {
    let cfg = g.risk.policy.as_ref().unwrap();
    let cmd = match b.phase {
        Phase::Ready => Command::Book(b.id),
        Phase::Adl => {
            let lots = g.sm.inner.read().state.users[&b.system].positions[&b.contract_id].lots;
            let q = Select {
                task_id: b.task_id(g.shard),
                contract_id: b.contract_id,
                side: -lots.signum() as i8,
                qty: lots.unsigned_abs(),
                price: b.price,
                exclude: b.exclude,
            };
            let url = format!("{}/select", cfg.adl[&b.contract_id]);
            let response: Selection = adl_service::post(client, &cfg.token, &url, &q).await?;
            if !response.missing.is_empty() {
                tracing::warn!(missing=?response.missing,"ADL rank incomplete");
            }
            Command::Assign(b.id, response.candidate.context("uncovered exposure")?)
        }
        Phase::InFlight(t) => {
            return cfg
                .queue
                .send(producer, &crate::adl::Message::Task(t))
                .await;
        }
        _ => return Ok(()),
    };
    g.submit(Input::Risk(cmd))
        .await?
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

async fn relay(producer: FutureProducer, g: Arc<Group>, client: Client) {
    let mut sent = BTreeMap::<String, Instant>::new();
    loop {
        sleep(Duration::from_millis(100)).await;
        if g.raft.as_leader().is_err() {
            sent.clear();
            continue;
        }
        sent.retain(|_, when| when.elapsed() < Duration::from_secs(5));
        let marks = live(&g.markets.read(), now(), g.ttl);
        let (batches, triggers) = {
            let inner = g.sm.inner.read();
            let batches = inner
                .batches
                .iter()
                .filter_map(|id| {
                    let b = &inner.state.risk.batches[id];
                    if let Phase::InFlight(t) = &b.phase {
                        if sent.contains_key(&t.task_id) {
                            return None;
                        }
                        sent.insert(t.task_id.clone(), Instant::now());
                    }
                    Some(b.clone())
                })
                .collect::<Vec<_>>();
            let mut triggers = vec![];
            for &user in &inner.stops {
                for (&key, c) in &inner.state.users[&user].risk.conditions {
                    if marks
                        .get(&c.contract_id)
                        .is_some_and(|m| c.triggered(m.value))
                    {
                        triggers.push(Command::Trigger(user, key));
                    }
                }
            }
            (batches, triggers)
        };
        for trigger in triggers {
            let _ = g.submit(Input::Risk(trigger)).await;
        }
        stream::iter(
            batches
                .into_iter()
                .map(|b| advance(&producer, &g, &client, b)),
        )
        .buffer_unordered(16)
        .for_each(|result| async move {
            if let Err(error) = result {
                tracing::debug!(%error,"risk retry");
            }
        })
        .await;
    }
}
