use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::extract::{
    State, WebSocketUpgrade,
    ws::{Message, WebSocket},
};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use axum::{Json, Router, extract::Query};
use futures::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, broadcast};
use tokio::time::{interval, timeout};
use tokio_tungstenite::tungstenite::{Message as Frame, client::IntoClientRequest};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    bind: SocketAddr,
    peers: Vec<SocketAddr>,
    shards: u16,
    upstream_token: String,
    sessions: BTreeMap<String, u64>,
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Slot = Arc<AsyncMutex<Option<Hub>>>;
type Rx = broadcast::Receiver<Arc<str>>;
const LIMIT: Duration = Duration::from_secs(2);

struct App {
    http: reqwest::Client,
    config: Config,
    online: Mutex<BTreeMap<u64, Slot>>,
}

struct Hub {
    source: broadcast::WeakSender<Arc<str>>,
    ready: Arc<Mutex<Message>>,
}

struct Lease {
    app: Arc<App>,
    user: u64,
    slot: Slot,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut users = self.app.online.lock();
        if Arc::strong_count(&self.slot) == 2 {
            users.remove(&self.user);
        }
    }
}

fn validate(value: &Value, user: u64, shard: u16) -> Result<u64> {
    ensure!(
        value["user_id"] == user && value["shard"] == shard,
        "wrong stream"
    );
    value["version"].as_u64().context("missing version")
}

fn greeting(data: &Value) -> Message {
    Message::Text(
        json!({"ready":true,"user_id":data["user_id"],"shard":data["shard"],
        "version":data["version"],"log_index":data["log_index"]})
        .to_string()
        .into(),
    )
}

async fn connect(
    config: &Config,
    addr: SocketAddr,
    user: u64,
    shard: u16,
) -> Result<(Socket, Value)> {
    let mut req = format!("ws://{addr}/feed/{shard}/{user}").into_client_request()?;
    req.headers_mut().insert(
        "authorization",
        format!("Bearer {}", config.upstream_token).parse()?,
    );
    let (mut source, _) = connect_async(req).await?;
    let first = source.next().await.context("no greeting")??;
    let packet: Value = serde_json::from_str(first.to_text()?)?;
    validate(&packet, user, shard)?;
    ensure!(packet["ready"] == true, "not ready");
    Ok((source, packet))
}

async fn pump(
    mut source: Socket,
    tx: broadcast::Sender<Arc<str>>,
    ready: Arc<Mutex<Message>>,
    user: u64,
    shard: u16,
    mut version: u64,
) -> Result<()> {
    loop {
        tokio::select! {
            _ = tx.closed() => break,
            frame = timeout(Duration::from_secs(5),source.next()) => match frame?.context("disconnected")?? {
                Frame::Text(body) => {
                    let value:Value=serde_json::from_str(&body)?;
                    let next=validate(&value,user,shard)?;
                    ensure!(next==version+1 && value["change"].is_object(),"reconcile");
                    version=next;
                    let mut position=ready.lock();
                    *position=greeting(&value);
                    if tx.send(Arc::from(body.as_str())).is_err() {break;}
                }
                Frame::Ping(_) => timeout(LIMIT,source.flush()).await??,
                Frame::Pong(_) => {}
                _ => break,
            }
        }
    }
    Ok(())
}

impl Lease {
    async fn subscribe(&self) -> Result<(Message, Rx)> {
        let mut slot = self.slot.lock().await;
        if let Some(hub) = slot.as_ref()
            && let Some(tx) = hub.source.upgrade()
            && tx.receiver_count() > 0
        {
            let position = hub.ready.lock();
            return Ok((position.clone(), tx.subscribe()));
        }
        let config = &self.app.config;
        let shard = (self.user % config.shards as u64) as u16;
        for &addr in &config.peers {
            if let Ok(Ok((source, data))) =
                timeout(LIMIT, connect(config, addr, self.user, shard)).await
            {
                let (tx, rx) = broadcast::channel(256);
                let first = greeting(&data);
                let ready = Arc::new(Mutex::new(first.clone()));
                let version = validate(&data, self.user, shard)?;
                *slot = Some(Hub {
                    source: tx.downgrade(),
                    ready: ready.clone(),
                });
                tokio::spawn(pump(source, tx, ready, self.user, shard, version));
                return Ok((first, rx));
            }
        }
        anyhow::bail!("counter unavailable")
    }

    async fn serve(self, mut socket: WebSocket, first: Message, mut rx: Rx) {
        if !matches!(timeout(LIMIT, socket.send(first)).await, Ok(Ok(()))) {
            return;
        }
        let mut tick = interval(Duration::from_secs(10));
        tick.tick().await;
        let mut idle = 0;
        loop {
            let msg = tokio::select! {
                change=rx.recv() => match change {
                    Ok(body)=>Message::Text(body.as_ref().into()),
                    Err(_)=>break,
                },
                incoming=socket.recv() => match incoming {
                    Some(Ok(Message::Pong(_)|Message::Ping(_)))=>{idle=0;continue;}
                    _=>break,
                },
                _=tick.tick()=> {
                    idle+=1;
                    if idle>2 {break;}
                    Message::Ping(Default::default())
                }
            };
            if !matches!(timeout(LIMIT, socket.send(msg)).await, Ok(Ok(()))) {
                break;
            }
        }
    }
}

fn authenticate(app: &App, headers: &HeaderMap) -> Result<u64, StatusCode> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    app.config
        .sessions
        .get(token)
        .copied()
        .ok_or(StatusCode::UNAUTHORIZED)
}

#[derive(Deserialize)]
struct Read {
    client_id: Option<u64>,
    contract_id: Option<u32>,
}

async fn account(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    Query(read): Query<Read>,
) -> Result<Json<Value>, StatusCode> {
    let user = authenticate(&app, &headers)?;
    let shard = user % u64::from(app.config.shards);
    for addr in &app.config.peers {
        let mut url = format!("http://{addr}/account/{user}?consistent=true&shard={shard}");
        if let Some(id) = read.contract_id {
            url.push_str(&format!("&contract_id={id}"));
        }
        if let Some(id) = read.client_id {
            if !(1..1 << 63).contains(&id) {
                return Err(StatusCode::BAD_REQUEST);
            }
            url.push_str(&format!("&client_id={id}"));
        }
        let Ok(r) = app.http.get(url).timeout(LIMIT).send().await else {
            continue;
        };
        if r.status() == StatusCode::UNPROCESSABLE_ENTITY {
            return Err(StatusCode::UNPROCESSABLE_ENTITY);
        }
        if !r.status().is_success() {
            continue;
        }
        let Ok(mut view) = r.json::<Value>().await else {
            continue;
        };
        if view["shard"] != shard {
            continue;
        }
        let mut data = view["account"].take();
        let Some(fields) = data.as_object_mut() else {
            continue;
        };
        fields.retain(|k, _| {
            matches!(
                k.as_str(),
                "positions"
                    | "risk"
                    | "orders"
                    | "version"
                    | "locks"
                    | "available"
                    | "frozen"
                    | "realized"
                    | "funding"
                    | "fees"
            )
        });
        let Some(orders) = data["orders"].as_object_mut() else {
            continue;
        };
        for order in orders.values_mut() {
            let fields = order.as_object_mut().ok_or(StatusCode::BAD_GATEWAY)?;
            fields.retain(|k, _| {
                matches!(
                    k.as_str(),
                    "client_id"
                        | "updated_ns"
                        | "contract_id"
                        | "side"
                        | "kind"
                        | "price"
                        | "qty"
                        | "reduce_only"
                        | "filled"
                        | "frozen"
                        | "fills"
                )
            });
        }
        if read.client_id.is_some() {
            data["receipt"] = view["receipt"].take();
        }
        data["shard"] = json!(shard);
        data["log_index"] = view["applied"].take();
        return Ok(Json(data));
    }
    Err(StatusCode::SERVICE_UNAVAILABLE)
}

async fn upgrade(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    let user = authenticate(&app, &headers)?;
    let slot = app.online.lock().entry(user).or_default().clone();
    let lease = Lease { app, user, slot };
    let (first, rx) = lease
        .subscribe()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(ws
        .max_message_size(1024)
        .on_upgrade(move |socket| lease.serve(socket, first, rx)))
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let path = std::env::args()
        .nth(1)
        .context("provide a JSON configuration file")?;
    let config: Config = serde_json::from_slice(&std::fs::read(path)?)?;
    ensure!(
        config.shards > 0
            && !config.peers.is_empty()
            && !config.upstream_token.is_empty()
            && config
                .sessions
                .iter()
                .all(|(k, &v)| !k.is_empty() && (1..(1 << 62)).contains(&v)),
        "invalid configuration"
    );
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    let state = Arc::new(App {
        config,
        http: reqwest::Client::new(),
        online: Mutex::default(),
    });
    axum::serve(
        listener,
        Router::new()
            .route("/private", get(upgrade))
            .route("/account", get(account))
            .with_state(state),
    )
    .await?;
    Ok(())
}
