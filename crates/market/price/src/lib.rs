mod leader;
mod model;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Result, ensure};
use futures::stream::{BoxStream, StreamExt};
use leader::{Election, Term};
use model::{InstrumentConfig, Model, Source, Spot};
use price_api::{
    Instrument, LocalQuote, Price, PriceStatus,
    local_market_client::LocalMarketClient,
    now_ns,
    prices_server::{Prices, PricesServer},
};
use serde::Deserialize;
use tokio::{
    sync::watch,
    time::{Instant, sleep, timeout},
};
use tokio_stream::wrappers::WatchStream;
use tonic::{
    Request, Response, Status,
    transport::{Endpoint, Server},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    bind: SocketAddr,
    etcd: String,
    prefix: String,
    brokers: String,
    topic: String,
    partitions: u32,
    history_per_second: u32,
    sample_ms: u64,
    instruments: Vec<InstrumentConfig>,
}

type Latest = watch::Receiver<Option<Price>>;
struct Publisher(BTreeMap<u32, Latest>, Duration);

#[tonic::async_trait]
impl Prices for Publisher {
    type WatchStream = BoxStream<'static, Result<Price, Status>>;

    async fn watch(&self, req: Request<Instrument>) -> Result<Response<Self::WatchStream>, Status> {
        let id = req.into_inner().contract_id;
        let latest = self
            .0
            .get(&id)
            .ok_or_else(|| Status::not_found("unknown contract"))?
            .clone();
        let ttl = self.1;
        let fresh = move |p: Option<Price>| {
            p.filter(|p| p.fresh(now_ns(), ttl))
                .ok_or_else(|| Status::unavailable("publisher unavailable"))
        };
        fresh(*latest.borrow())?;
        let stream = WatchStream::new(latest).map(fresh).boxed();
        Ok(Response::new(stream))
    }
}

async fn read_spot(s: Source, client: reqwest::Client, tx: watch::Sender<Spot>, period: Duration) {
    let mut last = Spot::default();
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! { _=tx.closed()=>return, _=interval.tick()=>{} }
        let fetch = async {
            client
                .get(&s.url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        };
        let incoming = fetch
            .await
            .ok()
            .and_then(|payload| s.parse(payload, now_ns()));
        match incoming {
            Some(q) if q.timestamp_ns > last.timestamp_ns => last = q,
            Some(q) if q.timestamp_ns == last.timestamp_ns && q.price == last.price => {}
            Some(_) => {
                tracing::debug!(source = s.name, "discard old spot");
            }
            None => {
                last.price = None;
            }
        }
        tx.send_replace(last);
    }
}

async fn read_local(endpoint: Endpoint, id: u32, tx: watch::Sender<Option<LocalQuote>>) {
    let limit = Duration::from_millis(1000);
    let mut client = LocalMarketClient::new(endpoint.connect_timeout(limit).connect_lazy());
    let mut highest = 0;
    loop {
        if let Ok(Ok(reply)) = timeout(limit, client.watch(Instrument { contract_id: id })).await {
            let mut stream = reply.into_inner();
            while let Ok(Ok(Some(q))) = timeout(limit, stream.message()).await {
                if q.contract_id != id || q.ready && q.update_seq < highest {
                    break;
                }
                if q.ready {
                    highest = q.update_seq;
                }
                if tx.send(Some(q)).is_err() {
                    return;
                }
            }
        }
        if tx.send(None).is_err() {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
}

fn start(
    cfg: &Config,
    inst: &InstrumentConfig,
    producer: rdkafka::producer::FutureProducer,
) -> Result<Latest> {
    inst.validate()?;
    let id = inst.contract_id;
    let endpoint = Endpoint::from_shared(inst.local.clone())?;
    let election = Election::new(cfg, id)?;
    let period = Duration::from_millis(cfg.sample_ms);
    let (local_tx, local) = watch::channel(None);
    tokio::spawn(read_local(endpoint, id, local_tx));
    let mut feeds = Vec::new();
    for source in inst.sources.clone() {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(
                u64::from(source.max_age_ms).min(2000),
            ))
            .build()?;
        let (tx, rx) = watch::channel(Spot::default());
        tokio::spawn(read_spot(source, client, tx, period));
        feeds.push(rx);
    }
    let (latest, rx) = watch::channel(None);
    let (lease, active) = watch::channel(None);
    tokio::spawn(election.clone().relay(active, cfg.clone(), id, producer));
    let mut model = Model::new(inst.clone());
    tokio::spawn(async move {
        let mut term: Option<Term> = None;
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut previous = Instant::now();
        let mut next_campaign = previous;
        let mut degraded = false;
        loop {
            tokio::select! { _=latest.closed()=>return, _=interval.tick()=>{} }
            if previous.elapsed() > period * 3 {
                model.reset();
            }
            previous = Instant::now();
            let values: Vec<_> = feeds.iter().map(|rx| *rx.borrow()).collect();
            let price = model.sample(now_ns(), *local.borrow(), &values);
            if term.is_none() && Instant::now() >= next_campaign {
                next_campaign = Instant::now() + Duration::from_millis(300);
                match election.campaign().await {
                    Ok(owner) => term = owner,
                    Err(error) => tracing::warn!(id,%error,"election unavailable"),
                }
            }
            let Some(owner) = term.as_mut() else { continue };
            match election.publish(owner, price).await {
                Ok(p) => {
                    if p.status() == PriceStatus::Degraded && !degraded {
                        tracing::warn!(
                            id,
                            valid_sources = p.valid_sources,
                            epoch = p.epoch,
                            "price degraded"
                        );
                    }
                    degraded = p.status() == PriceStatus::Degraded;
                    lease.send_replace(term);
                    latest.send_replace(Some(p));
                }
                Err(error) => {
                    tracing::warn!(id,%error,"price publisher stopped");
                    term = None;
                    latest.send_replace(None);
                    lease.send_replace(None);
                }
            }
        }
    });
    Ok(rx)
}

pub async fn serve(cfg: Config) -> Result<()> {
    ensure!(
        !cfg.instruments.is_empty()
            && !cfg.prefix.is_empty()
            && !cfg.topic.is_empty()
            && (1..=i32::MAX as u32).contains(&cfg.partitions)
            && cfg.history_per_second > 0
            && (10..=500).contains(&cfg.sample_ms),
        "invalid price configuration"
    );
    let mut feeds = BTreeMap::new();
    let producer = leader::producer(&cfg)?;
    for inst in &cfg.instruments {
        ensure!(
            !feeds.contains_key(&inst.contract_id),
            "duplicate instrument"
        );
        feeds.insert(inst.contract_id, start(&cfg, inst, producer.clone())?);
    }
    let service = Publisher(feeds, Duration::from_millis((3 * cfg.sample_ms).max(500)));
    Server::builder()
        .add_service(PricesServer::new(service))
        .serve(cfg.bind)
        .await?;
    Ok(())
}
