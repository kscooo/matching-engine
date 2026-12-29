mod ring;

use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Json, Router,
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use market_core::{Book, Frame, Kind, Series, Snapshot};
use price_api::{Price, now_ns};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    sync::{RwLock, watch},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message as Upstream, protocol::WebSocketConfig},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    bind: SocketAddr,
    prices: Vec<String>,
    price_ttl_ms: u64,
    capacity: usize,
    web_ms: u64,
    instruments: Vec<Instrument>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Instrument {
    contract_id: u32,
    market: String,
}

#[derive(Default)]
struct Current {
    book: Book,
    trades_ready: Option<Bytes>,
    prices_ready: Option<Bytes>,
    ticker: Option<Bytes>,
    trades: Option<Bytes>,
    prices: Option<Bytes>,
}

impl Current {
    fn cache(&mut self, frame: Frame, bytes: Bytes) {
        match frame {
            Frame::Ready {
                view: Series::Trades,
                ready,
            } => {
                self.trades_ready = Some(bytes);
                if !ready {
                    self.ticker = None;
                    self.trades = None;
                }
            }
            Frame::Ready {
                view: Series::Prices,
                ready,
            } => {
                self.prices_ready = Some(bytes);
                if !ready {
                    self.prices = None;
                }
            }
            Frame::Ticker { .. } => self.ticker = Some(bytes),
            Frame::Bars { bars } => match bars.first().map(|b| b.kind) {
                Some(Kind::Trade) => self.trades = Some(bytes),
                Some(Kind::Index | Kind::Mark) => self.prices = Some(bytes),
                None => {}
            },
            _ => {}
        }
    }
}

type Shared = Arc<RwLock<Option<Current>>>;
type Markets = Arc<BTreeMap<u32, InstrumentFeed>>;

struct InstrumentFeed {
    book: Shared,
    pro: ring::Channel,
    web: ring::Channel,
    bbo: ring::Channel,
    price: watch::Receiver<Option<Price>>,
    ttl: Duration,
}

fn quotation(p: Option<Price>, ttl: Duration) -> Bytes {
    let price = p.filter(|v| v.fresh(now_ns(), ttl)).map(|v| {
        json!({
            "timestamp_ns":v.timestamp_ns.to_string(),
            "index_price":v.index_price.filter(|i|*i>0).map(|i|i.to_string()),
            "mark_price":v.risk_mark(now_ns(),ttl).map(|i|i.to_string())
        })
    });
    json!({"type":"price","price":price}).to_string().into()
}

struct Distributor {
    pro: ring::Sender,
    web: ring::Sender,
    bbo: ring::Sender,
    book: Shared,
    prices: watch::Receiver<Option<Price>>,
    ttl: Duration,
}

impl Distributor {
    async fn session(&mut self, inst: &Instrument, period: Duration) -> Result<()> {
        let url = format!(
            "{}/feed/{}",
            inst.market.trim_end_matches('/'),
            inst.contract_id
        );
        let cfg = WebSocketConfig::default()
            .max_frame_size(Some(256 << 20))
            .max_message_size(Some(256 << 20));
        let (mut upstream, _) = timeout(
            Duration::from_secs(3),
            connect_async_with_config(url, Some(cfg), true),
        )
        .await??;
        let mut flush = tokio::time::interval(period);
        flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut first = None;
        let mut trades = Vec::new();
        let mut price = None;
        let mut last = tokio::time::Instant::now();
        let mut has_prices = true;
        loop {
            tokio::select! {
                msg=upstream.next()=>{
                    let msg=msg.context("closed feed")??;
                    let Upstream::Binary(bytes)=msg else {bail!("unexpected feed message")};
                    last=tokio::time::Instant::now();
                    match serde_json::from_slice::<Frame>(&bytes)? {
                        Frame::Snapshot(snapshot)=>{
                            let mut guard=self.book.write().await;
                            ensure!(guard.is_none(),"feed reset");
                            *guard=Some(Current{book: Book::from_snapshot(snapshot)?, ..Default::default()});
                        }
                        Frame::Delta(delta)=>{
                            let mut guard=self.book.write().await;
                            let book=&mut guard.as_mut().context("missing depth")?.book;
                            let before=book.snapshot(1);
                            book.apply(&delta)?;
                            let top=book.snapshot(1);
                            if before.bids!=top.bids || before.asks!=top.asks {
                                self.bbo.publish(Some(serde_json::to_vec(&Frame::Snapshot(top))?.into()));
                            }
                            self.pro.publish(Some(bytes));
                            first.get_or_insert(delta.first_seq);
                        }
                        Frame::Trades{trades:batch}=>{
                            self.pro.publish(Some(bytes));
                            trades.extend(batch);
                            if trades.len()>=4096 {
                                let frame=Frame::Trades{trades:std::mem::take(&mut trades)};
                                self.web.publish(Some(serde_json::to_vec(&frame)?.into()));
                            }
                        }
                        Frame::Heartbeat=>{}
                        frame=>{
                            let mut guard=self.book.write().await;
                            guard.as_mut().context("missing depth")?.cache(frame,bytes.clone());
                            self.pro.publish(Some(bytes.clone()));
                            self.web.publish(Some(bytes));
                        }
                    }
                }
                change=self.prices.changed(), if has_prices=>{
                    has_prices=change.is_ok();
                    let update=*self.prices.borrow_and_update();
                    let bytes=quotation(update,self.ttl);
                    self.pro.publish(Some(bytes.clone()));
                    if update.and_then(|p|p.risk_mark(now_ns(),self.ttl)).is_none(){
                        price=None;
                        self.web.publish(Some(bytes));
                    }else{
                        price=Some(bytes);
                    }
                }
                _=flush.tick()=>{
                    ensure!(last.elapsed()<Duration::from_secs(2),"silent upstream");
                    if let Some(bytes)=price.take() {self.web.publish(Some(bytes));}
                    if !trades.is_empty(){
                        let frame=Frame::Trades{trades:std::mem::take(&mut trades)};
                        self.web.publish(Some(serde_json::to_vec(&frame)?.into()));
                    }
                    if let Some(seq)=first.take(){
                        let guard=self.book.read().await;
                        let top=guard.as_ref().context("missing depth")?.book.snapshot(20);
                        let mut web=json!(Frame::Snapshot(top));
                        web["first_seq"]=json!(seq.to_string());
                        self.web.publish(Some(serde_json::to_vec(&web)?.into()));
                    }
                }
            }
        }
    }

    async fn run(mut self, inst: Instrument, period: Duration) {
        loop {
            let result = self.session(&inst, period).await;
            let mut guard = self.book.write().await;
            *guard = None;
            self.pro.publish(None);
            self.web.publish(None);
            self.bbo.publish(None);
            drop(guard);
            if let Err(error) = result {
                tracing::warn!(id=inst.contract_id,%error,"resubscribing");
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}

async fn depth(
    State(markets): State<Markets>,
    Path(id): Path<u32>,
) -> Result<Json<Snapshot>, StatusCode> {
    let feed = markets.get(&id).ok_or(StatusCode::NOT_FOUND)?;
    let guard = feed.book.read().await;
    Ok(Json(
        guard
            .as_ref()
            .ok_or(StatusCode::SERVICE_UNAVAILABLE)?
            .book
            .snapshot(usize::MAX),
    ))
}

async fn send_batch(socket: &mut WebSocket, reader: &mut ring::Reader, first: Bytes) -> Option<()> {
    let queued = reader.pending().min(63);
    socket.feed(Message::Binary(first)).await.ok()?;
    for _ in 0..queued {
        socket
            .feed(Message::Binary(reader.read().await?))
            .await
            .ok()?;
    }
    socket.flush().await.ok()
}

async fn pump(mut socket: WebSocket, mut reader: ring::Reader, initial: Vec<Bytes>) {
    for msg in initial {
        if !matches!(
            timeout(Duration::from_secs(1), socket.send(Message::Binary(msg))).await,
            Ok(Ok(()))
        ) {
            return;
        }
    }
    loop {
        tokio::select! {
            frame=reader.read()=>{
                let Some(bytes)=frame else {return};
                let send = send_batch(&mut socket, &mut reader, bytes);
                if !matches!(timeout(Duration::from_secs(1),send).await, Ok(Some(()))) {return}
            }
            msg=socket.recv()=>match msg {
                Some(Ok(Message::Ping(_)|Message::Pong(_)))=>{}
                _=>return,
            }
        }
    }
}

async fn socket(
    State(markets): State<Markets>,
    Path((id, tier)): Path<(u32, String)>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let Some(feed) = markets.get(&id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let guard = feed.book.read().await;
    let Some(current) = guard.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let (channel, depth) = match tier.as_str() {
        "pro" => (&feed.pro, None),
        "web" => (&feed.web, Some(20)),
        "bbo" => (&feed.bbo, Some(1)),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let reader = channel.subscribe();
    let mut initial = vec![];
    if let Some(n) = depth {
        initial.push(
            json!(Frame::Snapshot(current.book.snapshot(n)))
                .to_string()
                .into(),
        );
    }
    if tier != "bbo" {
        initial.push(quotation(*feed.price.borrow(), feed.ttl));
        initial.extend(
            [
                &current.trades_ready,
                &current.prices_ready,
                &current.ticker,
                &current.trades,
                &current.prices,
            ]
            .into_iter()
            .flatten()
            .cloned(),
        );
    }
    upgrade.on_upgrade(move |socket| pump(socket, reader, initial))
}

pub async fn serve(cfg: Config) -> Result<()> {
    ensure!(
        !cfg.instruments.is_empty()
            && cfg.price_ttl_ms > 0
            && cfg.capacity.is_power_of_two()
            && (50..=100).contains(&cfg.web_ms),
        "invalid gateway configuration"
    );
    let listener = tokio::net::TcpListener::bind(cfg.bind).await?;
    let mut markets = BTreeMap::new();
    let ttl = Duration::from_millis(cfg.price_ttl_ms);
    for inst in cfg.instruments {
        let id = inst.contract_id;
        ensure!(!markets.contains_key(&id), "duplicate market publisher");
        let (ptx, pro) = ring::ring(cfg.capacity);
        let (wtx, web) = ring::ring(cfg.capacity);
        let (btx, bbo) = ring::ring(cfg.capacity);
        let book = Shared::default();
        let price = price_api::follow(&cfg.prices, id, ttl);
        let distributor = Distributor {
            pro: ptx,
            web: wtx,
            bbo: btx,
            book: book.clone(),
            prices: price.clone(),
            ttl,
        };
        tokio::spawn(distributor.run(inst, Duration::from_millis(cfg.web_ms)));
        markets.insert(
            id,
            InstrumentFeed {
                book,
                pro,
                web,
                bbo,
                price,
                ttl,
            },
        );
    }
    let router = Router::new()
        .route("/ws/{id}/{tier}", get(socket))
        .route("/depth/{id}", get(depth))
        .with_state(Arc::new(markets));
    axum::serve(listener, router).await?;
    Ok(())
}
