use std::collections::BTreeMap;
use std::net::SocketAddr;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use counter_server::settlement::Settlement;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    peers: Vec<SocketAddr>,
    shards: u16,
    client: BTreeMap<String, String>,
    topic: String,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().init();
    let config: Settings = counter_server::settings()?;
    let settlement = Settlement::new(config.peers, config.shards)?;
    let consumer: StreamConsumer = ClientConfig::from_iter(config.client)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;
    consumer.subscribe(&[&config.topic])?;
    loop {
        let record = consumer.recv().await?;
        ensure!(record.partition() == 0, "unexpected partition");
        let body = record.payload().context("empty report")?;
        settlement.deliver(Bytes::copy_from_slice(body)).await?;
        consumer.commit_message(&record, CommitMode::Sync)?;
    }
}
