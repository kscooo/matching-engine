use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use futures::future::join_all;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::{Candidate, Lamps, Page, Pull, Select, Selection, Summary, adl};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub contracts: BTreeSet<u32>,
    pub shards: u16,
    pub peers: Vec<SocketAddr>,
    pub queue: crate::queue::Queue,
    pub scanners: Vec<String>,
    pub token: String,
    pub ttl_ms: u64,
    pub k: usize,
}

struct Hold {
    target: (u32, i8, u16, u64, u64),
    qty: u64,
    until: Instant,
}

#[derive(Default)]
struct Cache {
    summaries: BTreeMap<(u32, i8), BTreeMap<u16, Summary>>,
    holds: BTreeMap<String, Hold>,
}

struct Service {
    config: Config,
    client: reqwest::Client,
    cache: Mutex<Cache>,
}

type Response<T> = Result<Json<T>, StatusCode>;

impl Service {
    fn validate(&self, h: &HeaderMap, contract_id: u32, side: i8) -> Result<(), StatusCode> {
        if h.get("x-risk-token").and_then(|s| s.to_str().ok()) != Some(&self.config.token) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if !self.config.contracts.contains(&contract_id) || !matches!(side, -1 | 1) {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(())
    }

    fn live(&self, ts: u64) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        ts <= now && now - ts <= self.config.ttl_ms * 1_000_000
    }

    async fn page(&self, pull: Pull) -> Option<Page> {
        for addr in &self.config.scanners {
            let url = format!("{addr}/risk/top");
            let Ok(page) = super::post::<Page>(&self.client, &self.config.token, &url, &pull).await
            else {
                continue;
            };
            if page.shard == pull.shard
                && self.live(page.mark.timestamp_ns)
                && page.rows.len() <= pull.limit
                && page.rows.iter().all(|row| {
                    row.shard == pull.shard
                        && row.user_id % u64::from(self.config.shards) == u64::from(row.shard)
                        && row.contract_id == pull.contract_id
                        && row.side == pull.side
                        && row.mark == page.mark
                        && row.qty > 0
                })
                && (!page.more || !page.rows.is_empty())
            {
                return Some(page);
            }
        }
        None
    }
}

async fn push(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Json(batch): Json<Summary>,
) -> Response<Lamps> {
    let shard = batch.shard;
    s.validate(&headers, batch.contract_id, batch.side)?;
    if shard >= s.config.shards || !s.live(batch.mark.timestamp_ns) {
        return Err(StatusCode::CONFLICT);
    }
    let mut cache = s.cache.lock();
    let current = cache
        .summaries
        .entry((batch.contract_id, batch.side))
        .or_default();
    if let Some(old) = current.get(&shard)
        && (old.mark.epoch, old.mark.seq) > (batch.mark.epoch, batch.mark.seq)
    {
        return Err(StatusCode::CONFLICT);
    }
    current.insert(shard, batch);
    if current.len() != usize::from(s.config.shards)
        || current.values().any(|b| !s.live(b.mark.timestamp_ns))
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok(Json(adl(current, shard)))
}

async fn select(
    State(s): State<Arc<Service>>,
    headers: HeaderMap,
    Json(request): Json<Select>,
) -> Response<Selection> {
    let (id, side) = (request.contract_id, request.side);
    s.validate(&headers, id, side)?;
    if request.task_id.is_empty() || request.qty == 0 || request.price <= 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut needed = (0..s.config.shards).collect::<Vec<_>>();
    let mut pages = BTreeMap::<u16, Page>::new();
    let mut basis = None;
    let mut result = Selection::default();
    loop {
        let replies = join_all(needed.iter().map(|&shard| {
            s.page(Pull {
                shard,
                contract_id: id,
                side,
                price: request.price,
                limit: s.config.k,
                offset: pages.get(&shard).map_or(0, |p| p.rows.len()),
            })
        }))
        .await;
        for (shard, reply) in needed.drain(..).zip(replies) {
            let Some(page) = reply else {
                result.missing.push(shard);
                continue;
            };
            let price = (page.mark.epoch, page.mark.value);
            if basis.replace(price).is_some_and(|old| old != price) {
                return Err(StatusCode::CONFLICT);
            }
            if let Some(prev) = pages.get_mut(&shard) {
                if (prev.replica, prev.generation, prev.applied)
                    != (page.replica, page.generation, page.applied)
                {
                    return Err(StatusCode::CONFLICT);
                }
                prev.rows.extend(page.rows);
                prev.more = page.more;
            } else {
                pages.insert(shard, page);
            }
        }
        if !result.missing.is_empty() {
            return Ok(Json(result));
        }
        let mut cache = s.cache.lock();
        let now = Instant::now();
        cache.holds.retain(|_, h| h.until > now);
        let target = |c: &Candidate| (id, side, c.shard, c.user_id, c.version);
        let best = pages
            .values()
            .flat_map(|p| &p.rows)
            .copied()
            .filter_map(|mut c| {
                if !s.live(c.mark.timestamp_ns)
                    || request.exclude.contains(&(c.shard, c.user_id, c.version))
                {
                    return None;
                }
                for (other, h) in &cache.holds {
                    if other != &request.task_id && h.target == target(&c) {
                        c.qty = c.qty.saturating_sub(h.qty);
                    }
                }
                (c.qty > 0).then_some(c)
            })
            .min_by_key(Candidate::key);
        for p in pages.values().filter(|p| p.more) {
            if best.is_none_or(|b| p.rows.last().unwrap().key() < b.key()) {
                needed.push(p.shard);
            }
        }
        if needed.is_empty() {
            if let Some(c) = best {
                cache.holds.insert(
                    request.task_id,
                    Hold {
                        target: target(&c),
                        qty: request.qty.min(c.qty),
                        until: now + Duration::from_secs(2),
                    },
                );
            }
            result.candidate = best;
            return Ok(Json(result));
        }
    }
}

pub async fn run(config: Config) -> Result<()> {
    ensure!(
        !config.token.is_empty()
            && !config.peers.is_empty()
            && !config.queue.topic.is_empty()
            && !config.contracts.is_empty()
            && config.shards > 0
            && !config.scanners.is_empty()
            && (1..=1024).contains(&config.k)
            && (1..=60000).contains(&config.ttl_ms),
        "invalid ADL configuration"
    );
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .build()?;
    let state = Arc::new(Service {
        config,
        client,
        cache: Default::default(),
    });
    let app = Router::new()
        .route("/summary", post(push))
        .route("/select", post(select))
        .with_state(state.clone());
    tokio::select! {
        result = axum::serve(listener, app) => Ok(result?),
        result = tokio::spawn(async move { crate::relay::run(&state.config).await }) => result?,
    }
}
