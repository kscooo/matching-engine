use std::sync::Arc;
use std::time::Duration;

use axum::extract::{
    DefaultBodyLimit, Path, Query, State, WebSocketUpgrade,
    ws::{Message, WebSocket},
};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use bytes::Bytes;
use openraft::async_runtime::WatchReceiver;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::{interval, timeout};

use crate::Config;
use crate::archive::{MORE, PAGE};
use crate::consensus::Group;
use crate::ledger::{Input, Output, Receipt, Request, Shard, Terminal};
use crate::{network, settlement};

type Error = (StatusCode, String);
type Reply = Result<Json<Value>, Error>;

#[derive(Clone)]
pub(crate) struct App {
    pub config: Arc<Config>,
    pub groups: Vec<Arc<Group>>,
}

fn unavailable(_: impl std::fmt::Display) -> Error {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "no quorum or outcome unknown, retry with same key".into(),
    )
}

fn invalid(error: impl ToString) -> Error {
    (StatusCode::UNPROCESSABLE_ENTITY, error.to_string())
}

impl App {
    pub fn learner_term(&self, g: &Group, id: u64, applied: u64) -> Option<u64> {
        let metrics = g.raft.metrics().borrow_watched().clone();
        if self.config.voters.contains(&id) || !self.config.peers.contains_key(&id) {
            return None;
        }
        metrics.committed_membership_config.get_node(&id)?;
        let matched = metrics.replication.as_ref()?.get(&id)?.as_ref()?;
        (matched.index >= applied).then_some(metrics.current_term)
    }

    fn group(&self, id: Shard) -> Result<&Arc<Group>, Error> {
        self.groups
            .get(id as usize)
            .ok_or_else(|| invalid("unknown shard"))
    }

    fn route(&self, user: u64) -> &Arc<Group> {
        &self.groups[(user % self.config.shards as u64) as usize]
    }
}

pub fn router(config: Arc<Config>, groups: Vec<Arc<Group>>, client: reqwest::Client) -> Router {
    Router::new()
        .route(
            "/raft/{identity}/{node}/{id}",
            post(raft).layer(DefaultBodyLimit::max(256 << 20)),
        )
        .route("/snapshot/{identity}/{id}/{after}", get(image))
        .route("/write", post(write))
        .route("/review/{id}", post(review))
        .route("/mirror/{id}", get(mirror))
        .route("/account/{user}", get(read))
        .route("/history/{user}", get(history).layer(Extension(client)))
        .route("/status/{id}", get(status))
        .route("/reports/{id}", post(reports))
        .route("/feed/{id}/{user}", get(feed))
        .with_state(App { config, groups })
}

async fn image(
    State(app): State<App>,
    Path((identity, id, after)): Path<(String, Shard, u64)>,
) -> Result<Bytes, StatusCode> {
    if app.config.voters.contains(&app.config.node) || identity != app.config.identity(id) {
        return Err(StatusCode::FORBIDDEN);
    }
    app.groups
        .get(id as usize)
        .and_then(|g| g.sm.current())
        .filter(|v| v.meta.last_log_id.is_some_and(|p| p.index > after))
        .map(|v| v.snapshot)
        .ok_or(StatusCode::NO_CONTENT)
}

async fn raft(
    State(app): State<App>,
    Path((identity, node, id)): Path<(String, u64, Shard)>,
    body: Bytes,
) -> Result<Vec<u8>, Error> {
    let group = app.group(id)?;
    if node != app.config.node || identity != app.config.identity(id) {
        return Err(invalid("wrong cluster"));
    }
    network::handle(&group.raft, body)
        .await
        .map_err(unavailable)
}

fn outcome(receipt: &Receipt) -> Value {
    let mut result = json!({"delivery":receipt.delivery});
    if let Some(id) = receipt.order_id {
        result["order_id"] = json!(id);
    }
    if let Some(end) = receipt.stop_end {
        result["stop_end"] = json!(end);
    }
    if let Some(seq) = receipt.settled_seq {
        result["settled_seq"] = json!(seq);
    }
    result
}

async fn write(State(app): State<App>, Json(request): Json<Request>) -> Reply {
    let g = app.route(request.user_id);
    let output = g
        .submit(Input::Client(request))
        .await
        .map_err(unavailable)?
        .map_err(invalid)?;
    let Output::Receipt(receipt) = output else {
        unreachable!()
    };
    Ok(Json(
        json!({"shard":g.shard,"log_index":receipt.log_index,"receipt":outcome(&receipt)}),
    ))
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Read {
    shard: Option<Shard>,
    min_index: u64,
    timeout_ms: u64,
    client_id: Option<u64>,
    contract_id: Option<u32>,
    consistent: bool,
}

async fn read(State(app): State<App>, Path(user): Path<u64>, Query(q): Query<Read>) -> Reply {
    let g = app.route(user);
    if q.shard.is_some_and(|id| id != g.shard) || q.min_index > 0 && q.shard.is_none() {
        return Err(invalid("wrong shard"));
    }
    if q.consistent {
        g.barrier().await.map_err(unavailable)?;
    }
    let mut progress = g.sm.progress.subscribe();
    if *progress.borrow() < q.min_index {
        let wait = progress.wait_for(|&i| i >= q.min_index);
        if !matches!(
            timeout(Duration::from_millis(q.timeout_ms.min(10000)), wait).await,
            Ok(Ok(_))
        ) {
            return Err((StatusCode::GATEWAY_TIMEOUT, "not applied".into()));
        }
    }
    let (applied, account, receipt, hot, archived, levels) = {
        let inner = g.sm.inner.read();
        let state = &inner.state;
        let hot: Vec<_> = state
            .hot
            .values()
            .filter(|t| t.user_id == user)
            .cloned()
            .collect();
        let receipt = q
            .client_id
            .and_then(|id| state.receipts.get(&(user, id)).cloned());
        (
            inner.applied.map_or(0, |id| id.index),
            state.users.get(&user).cloned().unwrap_or_default(),
            receipt,
            hot,
            state.archived,
            if let (Some(cfg), Some(id)) = (&g.risk.policy, q.contract_id) {
                let table = state.risk.table(&cfg.rules);
                let rules = table.get(&id).ok_or_else(|| invalid("invalid contract"))?;
                Some((
                    id,
                    state.risk.tiers.get(&id).map_or(0, |v| v.revision),
                    rules.clone(),
                ))
            } else {
                None
            },
        )
    };
    let mut view = json!(account);
    view.as_object_mut().unwrap().remove("opened");
    if g.risk.policy.is_some() {
        if let Some((id, revision, rules)) = levels {
            let tiers = rules
                .tiers
                .iter()
                .map(|r| {
                    json!({
                        "cap": r.cap,
                        "max_leverage": r.max_leverage,
                        "bps": r.bps,
                        "deduction": r.deduction
                    })
                })
                .collect::<Vec<_>>();
            let leverage = account.risk.leverage.get(&id).copied().unwrap_or_else(|| {
                counter_margin::DEFAULT_LEVERAGE.min(rules.tiers[0].max_leverage)
            });
            view["risk"]["leverage"][id.to_string()] = json!(leverage);
            view["risk"]["tiers"][id.to_string()] = json!(tiers);
            view["risk"]["revision"][id.to_string()] = json!(revision);
            if let Some(fixed) = rules.fixed_mm {
                view["risk"]["fixed_mm"][id.to_string()] = json!(fixed);
            }
        }
        view["locks"] = json!(account.locks.keys().collect::<Vec<_>>());
    } else {
        view.as_object_mut().unwrap().remove("risk");
    }
    Ok(Json(
        json!({"shard":g.shard,"applied":applied,"account":view,"receipt":receipt.as_ref().map(outcome),"hot":hot,"archived":archived}),
    ))
}

#[derive(Deserialize)]
struct History {
    #[serde(default)]
    after: u64,
    through: Option<u64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct Page {
    shard: Shard,
    through: u64,
    next: Option<u64>,
    items: Vec<Terminal>,
}

async fn history(
    State(app): State<App>,
    Extension(client): Extension<reqwest::Client>,
    Path(user): Path<u64>,
    Query(q): Query<History>,
) -> Result<Json<Page>, Error> {
    let limit = q.limit.unwrap_or(PAGE);
    let g = app.route(user);
    g.barrier().await.map_err(unavailable)?;
    let (through, cold, hot) = {
        let inner = g.sm.inner.read();
        let state = &inner.state;
        let through = q.through.unwrap_or(state.pushed);
        if q.after > through
            || q.after > 0 && q.through.is_none()
            || through > state.pushed
            || !(1..=PAGE).contains(&limit)
        {
            return Err(invalid("invalid history range or limit"));
        }
        let cold = state.archived.min(through);
        let hot = state
            .hot
            .range((
                std::ops::Bound::Excluded(q.after),
                std::ops::Bound::Included(through),
            ))
            .filter(|(_, t)| t.user_id == user)
            .take(limit + 1)
            .map(|(_, t)| t.clone())
            .collect::<Vec<_>>();
        (through, cold, hot)
    };
    let mut items = Vec::new();
    let mut more = false;
    if cold > q.after {
        let failure = || {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "incomplete archive".to_owned(),
            )
        };
        let response = client
            .get(format!("{}/history/{}/{user}", app.config.archive, g.shard))
            .query(&[
                ("after", q.after),
                ("through", cold),
                ("shards", u64::from(g.shards)),
                ("limit", limit as u64),
            ])
            .query(&[("cluster", &app.config.cluster)])
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|_| failure())?;
        more = match response.headers().get(MORE).map(|v| v.as_bytes()) {
            Some(b"true") => true,
            Some(b"false") => false,
            _ => return Err(failure()),
        };
        items = response
            .json::<Vec<Terminal>>()
            .await
            .map_err(|_| failure())?;
        if items.len() > limit || more && items.len() != limit {
            return Err(failure());
        }
        let mut last = q.after;
        for t in &items {
            if t.user_id != user || t.shard != g.shard || t.push_id <= last || t.push_id > cold {
                return Err(failure());
            }
            last = t.push_id;
        }
    }
    items.extend(hot);
    more |= items.len() > limit;
    items.truncate(limit);
    let next = items.last().filter(|_| more).map(|t| t.push_id);
    Ok(Json(Page {
        shard: g.shard,
        through,
        next,
        items,
    }))
}

async fn status(State(app): State<App>, Path(id): Path<Shard>, Query(q): Query<Read>) -> Reply {
    let g = app.group(id)?;
    if q.consistent {
        g.barrier().await.map_err(unavailable)?;
    }
    let metrics = g.raft.metrics().borrow_watched().clone();
    let inner = g.sm.inner.read();
    let reports = inner.state.cursors();
    Ok(Json(
        json!({"shard":id,"shards":g.shards,"node":app.config.node,"leader":metrics.current_leader,"term":metrics.current_term,
        "applied":inner.applied.map_or(0,|v|v.index),"snapshot":metrics.snapshot.map(|v|v.index),
        "purged":metrics.purged.map(|v|v.index),"reports":reports,"feeds":inner.feeds.len(),
        "archived":inner.state.archived,"pushed":inner.state.pushed,"clearing":inner.state.clearing}),
    ))
}

async fn reports(State(app): State<App>, Path(id): Path<Shard>, body: Bytes) -> Reply {
    let g = app.group(id)?;
    let events = match_api::EventBatch::decode(&body)
        .map_err(invalid)?
        .events;
    g.barrier().await.map_err(unavailable)?;
    {
        let inner = g.sm.inner.read();
        settlement::check(&mut inner.state.cursors(), &events).map_err(invalid)?;
    }
    for batch in events.chunks(128) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match g
                .submit(Input::Reports(batch.to_vec()))
                .await
                .map_err(unavailable)?
            {
                Ok(Output::Wait(id, time)) => {
                    tokio::time::timeout_at(deadline, async {
                        while g.raft.as_leader().is_ok()
                            && !crate::clearing::can_resume(g, id, time)
                        {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .map_err(unavailable)?;
                }
                Ok(_) => break,
                Err(e) => {
                    tracing::error!(contract=batch[0].contract_id,first_seq=batch[0].seq,%e,"settlement stopped");
                    return Err(invalid(e));
                }
            }
        }
    }
    Ok(Json(json!({"shard":id,"applied":*g.sm.progress.borrow()})))
}

async fn feed(
    State(app): State<App>,
    Path((id, user)): Path<(Shard, u64)>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, Error> {
    let g = app.route(user).clone();
    let token = format!("Bearer {}", app.config.upstream_token);
    if g.shard != id
        || headers
            .get("authorization")
            .is_none_or(|v| v.as_bytes() != token.as_bytes())
    {
        return Err((StatusCode::FORBIDDEN, "unauthorized".into()));
    }
    g.barrier().await.map_err(unavailable)?;
    Ok(ws.on_upgrade(move |socket| watch(g, user, socket)))
}

async fn watch(g: Arc<Group>, user: u64, mut socket: WebSocket) {
    let (mut rx, ready) = {
        let mut inner = g.sm.inner.write();
        let rx = inner
            .feeds
            .entry(user)
            .or_insert_with(|| tokio::sync::broadcast::channel(256).0)
            .subscribe();
        let version = inner.state.users.get(&user).map_or(0, |u| u.version);
        (
            rx,
            json!({"shard":g.shard,"user_id":user,"version":version,"log_index":inner.applied.map_or(0, |p|p.index),"ready":true}),
        )
    };
    let mut tick = interval(Duration::from_secs(1));
    let mut msg = Message::Text(ready.to_string().into());
    let mut idle = 0;
    loop {
        if !matches!(
            timeout(Duration::from_secs(2), socket.send(msg)).await,
            Ok(Ok(()))
        ) {
            break;
        }
        msg = tokio::select! {
            result = rx.recv() => {
                let Ok(packet) = result else {break};
                let (index, notice) = &*packet;
                if notice.user_id!=user {break;}
                let mut change=json!(notice);
                change.as_object_mut().unwrap().retain(|key,value|!value.is_null() && key!="version" && key!="user_id");
                Message::Text(json!({"shard":g.shard,"user_id":user,"version":notice.version,"log_index":index,"change":change}).to_string().into())
            }
            _ = tick.tick() => {
                idle += 1;
                if idle > 5 || g.barrier().await.is_err() {break;}
                Message::Ping(Bytes::new())
            }
            result = socket.recv() => {
                if !matches!(result,Some(Ok(Message::Pong(_)))) {break;}
                idle = 0;
                Message::Pong(Bytes::new())
            }
        }
    }
    drop(rx);
    let mut inner = g.sm.inner.write();
    if inner
        .feeds
        .get(&user)
        .is_some_and(|f| f.receiver_count() == 0)
    {
        inner.feeds.remove(&user);
    }
}

fn authorize(app: &App, headers: &HeaderMap) -> Result<(), Error> {
    let token = app.config.control_token.as_ref().filter(|s| !s.is_empty());
    if !token.is_some_and(|t| {
        headers
            .get("x-control-token")
            .is_some_and(|v| v.as_bytes() == t.as_bytes())
    }) {
        return Err((StatusCode::FORBIDDEN, "unauthorized".into()));
    }
    Ok(())
}

async fn review(
    State(app): State<App>,
    Path(id): Path<Shard>,
    headers: HeaderMap,
    Json(request): Json<crate::ledger::control::Review>,
) -> Reply {
    authorize(&app, &headers)?;
    let g = app.group(id)?;
    g.barrier().await.map_err(unavailable)?;
    if !g.sm.inner.read().state.reviews.contains_key(&request.key)
        && (request.applied < *g.sm.progress.borrow()
            || app
                .learner_term(g, request.replica, request.applied)
                .is_none())
    {
        return Err(invalid("learner not caught up"));
    }
    let result = g
        .submit(Input::Review(request))
        .await
        .map_err(unavailable)?
        .map_err(invalid)?;
    let Output::Reviewed(record) = result else {
        unreachable!()
    };
    Ok(Json(json!({"shard":id,"review":record})))
}

async fn mirror(State(app): State<App>, Path(id): Path<Shard>, headers: HeaderMap) -> Reply {
    authorize(&app, &headers)?;
    let g = app.group(id)?;
    if app.config.voters.contains(&app.config.node) {
        return Err(invalid("learner required"));
    }
    let metrics = g.raft.metrics().borrow_watched().clone();
    let (applied, users, receipts, at, reviews) = {
        let inner = g.sm.inner.read();
        let state = &inner.state;
        let receipts: Vec<_> = state
            .receipts
            .iter()
            .map(|(key, r)| (*key, r.clone()))
            .collect();
        (
            inner.applied.map_or(0, |v| v.index),
            state.users.clone(),
            receipts,
            state.reports.clone(),
            state.reviews.clone(),
        )
    };
    let prices = g
        .markets
        .read()
        .iter()
        .map(|(&k, m)| (k, m.price))
        .collect::<std::collections::BTreeMap<_, _>>();
    Ok(Json(
        json!({"shard":id,"replica":app.config.node,"term":metrics.current_term,"applied":applied,"params":counter_margin::VERSION,
        "users":users,"receipts":receipts,"cursors":at,"reviews":reviews,"prices":prices}),
    ))
}
