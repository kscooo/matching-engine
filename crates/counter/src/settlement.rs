use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Result, bail, ensure};
use bytes::Bytes;
use match_core::MatchEvent;
use rdkafka::{
    ClientConfig, consumer::StreamConsumer, error::RDKafkaErrorCode, message::BorrowedMessage,
};
use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;

use crate::ledger::Shard;

type Cursors = BTreeMap<u32, u64>;

pub fn consumer(options: BTreeMap<String, String>) -> Result<StreamConsumer> {
    Ok(ClientConfig::from_iter(options)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("allow.auto.create.topics", "false")
        .create()?)
}

pub async fn next_record(consumer: &StreamConsumer) -> Result<BorrowedMessage<'_>> {
    let mut first_error = None;
    loop {
        match consumer.recv().await {
            Err(e) if e.rdkafka_error_code() == Some(RDKafkaErrorCode::UnknownTopicOrPartition) => {
                let since = first_error.get_or_insert_with(std::time::Instant::now);
                if since.elapsed() >= Duration::from_secs(30) {
                    return Err(e.into());
                }
                tracing::warn!(%e,"waiting for Kafka partition metadata");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            result => return Ok(result?),
        }
    }
}

pub fn check(at: &mut Cursors, events: &[MatchEvent]) -> Result<()> {
    advance(at, events).map(|_| ())
}

fn advance(at: &mut Cursors, events: &[MatchEvent]) -> Result<bool> {
    let mut missing = false;
    for e in events {
        let last = at.entry(e.contract_id).or_default();
        if e.seq == 0 || e.seq > last.saturating_add(1) {
            tracing::error!(
                contract = e.contract_id,
                after = *last,
                received = e.seq,
                "matching report gap"
            );
            bail!(
                "report gap for contract {} after {}, received {}",
                e.contract_id,
                last,
                e.seq
            );
        }
        if e.seq > *last {
            missing = true;
            *last = e.seq;
        }
    }
    Ok(missing)
}

#[derive(Deserialize)]
struct Status {
    shards: Shard,
    reports: Cursors,
}

pub struct Settlement {
    client: Client,
    peers: Vec<SocketAddr>,
    shards: Shard,
}

impl Settlement {
    pub fn new(peers: Vec<SocketAddr>, shards: Shard) -> Result<Self> {
        ensure!(shards > 0 && !peers.is_empty(), "empty topology");
        Ok(Self {
            client: Client::builder().timeout(Duration::from_secs(30)).build()?,
            peers,
            shards,
        })
    }

    async fn request(&self, id: Shard, batch: Option<&Bytes>) -> Result<Response> {
        for delay in [0, 50, 250, 750, 1500] {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            for addr in &self.peers {
                let req = match batch {
                    Some(body) => self
                        .client
                        .post(format!("http://{addr}/reports/{id}"))
                        .body(body.clone()),
                    None => self
                        .client
                        .get(format!("http://{addr}/status/{id}?consistent=true"))
                        .timeout(Duration::from_secs(2)),
                };
                let Ok(r) = req.send().await else { continue };
                if r.status().is_success() {
                    return Ok(r);
                }
                if batch.is_some() && r.status() != StatusCode::SERVICE_UNAVAILABLE {
                    bail!("shard {id}: {}", r.text().await?);
                }
            }
        }
        bail!("shard {id} unavailable, leave offset uncommitted")
    }

    pub async fn deliver_to(&self, shard: Shard, body: Bytes) -> Result<()> {
        ensure!(shard < self.shards, "unknown shard");
        let events = match_api::EventBatch::decode(&body)?.events;
        if self.needed(shard, &events).await? {
            self.request(shard, Some(&body)).await?;
        }
        Ok(())
    }

    async fn needed(&self, id: Shard, events: &[MatchEvent]) -> Result<bool> {
        let mut status: Status = self.request(id, None).await?.json().await?;
        ensure!(status.shards == self.shards, "wrong topology");
        advance(&mut status.reports, events)
    }

    pub async fn deliver(&self, body: Bytes) -> Result<()> {
        let events = match_api::EventBatch::decode(&body)?.events;
        ensure!(
            !events
                .iter()
                .any(|e| matches!(e.kind, match_core::EventKind::Funding { .. })),
            "funding requires a dedicated counter topic and target shard"
        );
        let mut needed = Vec::new();
        for id in 0..self.shards {
            if self.needed(id, &events).await? {
                needed.push(id);
            }
        }
        futures::future::try_join_all(needed.into_iter().map(|id| self.request(id, Some(&body))))
            .await?;
        Ok(())
    }
}
