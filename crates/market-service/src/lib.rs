mod feed;
mod query;

use anyhow::{Result, ensure};
use axum::body::Bytes;
use futures::{StreamExt, stream::BoxStream};
use market_core::{
    Aggregate, Book, Frame,
    history::{History, PgPool},
};
use parking_lot::RwLock;
use price_api::{
    Instrument, LocalQuote,
    local_market_server::{LocalMarket, LocalMarketServer},
    now_ns,
};
use serde::Deserialize;
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::sync::{broadcast, watch};
use tokio_stream::wrappers::WatchStream;
use tonic::{Request, Response, Status, transport::Server};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    http: SocketAddr,
    grpc: SocketAddr,
    history: History,
    prices: Vec<String>,
    price_ttl_ms: u64,
    instruments: Vec<InstrumentConfig>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct InstrumentConfig {
    contract_id: u32,
    learners: Vec<String>,
    admins: Vec<String>,
    push: bool,
}

#[derive(Default)]
struct View {
    book: Option<Book>,
    trades: Aggregate,
    prices: Aggregate,
    trades_ready: bool,
    prices_ready: bool,
    plan: Option<match_api::proto::ContractInfo>,
}

struct Market {
    id: u32,
    push: bool,
    view: RwLock<View>,
    quote: watch::Sender<LocalQuote>,
    channel: broadcast::Sender<Option<Bytes>>,
    history: History,
    pool: PgPool,
}

impl Market {
    fn send(&self, frame: Frame) {
        if self.push && self.channel.receiver_count() > 0 {
            let _ = self
                .channel
                .send(serde_json::to_vec(&frame).ok().map(Bytes::from));
        }
    }

    fn invalidate(&self) {
        let mut v = self.view.write();
        v.trades_ready = false;
        if v.book.take().is_some() {
            self.quote.send_replace(LocalQuote {
                contract_id: self.id,
                ..Default::default()
            });
            let _ = self.channel.send(None);
        }
    }

    async fn summary(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut seen = (0, (0, 0), false, false, 0);
        loop {
            interval.tick().await;
            let v = self.view.read();
            let now = now_ns();
            let current = (
                v.trades.cursor.seq,
                v.prices.cursor.version(),
                v.trades_ready,
                v.prices_ready,
                now / market_core::MINUTE,
            );
            if current == seen {
                continue;
            }
            if current.2 && (current.0 != seen.0 || !seen.2 || current.4 != seen.4) {
                self.send(Frame::Ticker {
                    ticker: v.trades.bars.ticker(now),
                });
                self.send(Frame::Bars {
                    bars: v.trades.bars.current(),
                });
            }
            if current.3 && (current.1 != seen.1 || !seen.3) {
                self.send(Frame::Bars {
                    bars: v.prices.bars.current(),
                });
            }
            seen = current;
        }
    }
}

type Markets = Arc<BTreeMap<u32, Arc<Market>>>;
struct Local(Markets);

#[tonic::async_trait]
impl LocalMarket for Local {
    type WatchStream = BoxStream<'static, Result<LocalQuote, Status>>;

    async fn watch(&self, req: Request<Instrument>) -> Result<Response<Self::WatchStream>, Status> {
        let m = self
            .0
            .get(&req.into_inner().contract_id)
            .ok_or_else(|| Status::not_found("unknown contract"))?;
        let stream = WatchStream::new(m.quote.subscribe()).map(Ok).boxed();
        Ok(Response::new(stream))
    }
}

pub async fn serve(cfg: Config) -> Result<()> {
    ensure!(
        !cfg.instruments.is_empty() && cfg.price_ttl_ms > 0,
        "missing instruments or TTL"
    );
    let pool = cfg.history.pool()?;
    let listener = tokio::net::TcpListener::bind(cfg.http).await?;
    let mut markets = BTreeMap::new();
    for inst in cfg.instruments {
        let id = inst.contract_id;
        ensure!(
            !markets.contains_key(&id) && !inst.learners.is_empty() && !inst.admins.is_empty(),
            "invalid instrument"
        );
        let market = Arc::new(Market {
            id,
            push: inst.push,
            view: Default::default(),
            quote: watch::channel(LocalQuote {
                contract_id: id,
                ..Default::default()
            })
            .0,
            channel: broadcast::channel(2048).0,
            history: cfg.history.clone(),
            pool: pool.clone(),
        });
        tokio::spawn(feed::follow(market.clone(), inst));
        if !cfg.prices.is_empty() {
            let prices =
                price_api::follow(&cfg.prices, id, Duration::from_millis(cfg.price_ttl_ms));
            tokio::spawn(feed::prices(market.clone(), prices));
        }
        if market.push {
            tokio::spawn(market.clone().summary());
        }
        markets.insert(id, market);
    }
    let markets = Arc::new(markets);
    tokio::select! {
        result=axum::serve(listener,query::router(markets.clone()))=>result?,
        result=Server::builder().add_service(LocalMarketServer::new(Local(markets))).serve(cfg.grpc)=>result?,
    }
    Ok(())
}
