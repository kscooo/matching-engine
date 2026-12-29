use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use counter_server::adl::{Message, Queue};
use counter_server::ledger::risk::Ack;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message as _, Offset, TopicPartitionList};
use reqwest::Client;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    peers: Vec<SocketAddr>,
    token: String,
    queue: Queue,
    shards: u16,
}

async fn deliver(
    cfg: &Settings,
    client: &Client,
    producer: &rdkafka::producer::FutureProducer,
    msg: &Message,
) -> Result<()> {
    use adl_service::post;
    for addr in &cfg.peers {
        let base = format!("http://{addr}/risk");
        match msg {
            Message::Task(t) => {
                if let Ok(ack) = post::<Ack>(client, &cfg.token, &format!("{base}/task"), t).await {
                    ensure!(&ack.task == t, "task payload mismatch");
                    return cfg.queue.send(producer, &Message::Ack(ack)).await;
                }
            }
            Message::Ack(a) => {
                if let Ok(true) = post(client, &cfg.token, &format!("{base}/ack"), a).await {
                    return Ok(());
                }
            }
        }
    }
    anyhow::bail!("no terminal response for {}", msg.key())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().init();
    let cfg: Settings = counter_server::settings()?;
    ensure!(
        !cfg.peers.is_empty() && !cfg.token.is_empty() && cfg.shards > 0,
        "missing relay configuration"
    );
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let producer = cfg.queue.producer()?;
    futures::future::try_join_all(
        (0..cfg.shards).map(|shard| consume(&cfg, &client, &producer, shard)),
    )
    .await?;
    Ok(())
}

async fn consume(
    cfg: &Settings,
    client: &Client,
    producer: &rdkafka::producer::FutureProducer,
    shard: u16,
) -> Result<()> {
    let consumer: StreamConsumer = ClientConfig::from_iter(cfg.queue.client.clone())
        .set("group.id", &cfg.queue.topic)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;
    let mut assignments = TopicPartitionList::new();
    assignments.add_partition_offset(&cfg.queue.topic, i32::from(shard), Offset::Stored)?;
    consumer.assign(&assignments)?;
    loop {
        let record = consumer.recv().await?;
        let msg: Message =
            rmp_serde::from_slice(record.payload().context("missing task or receipt")?)?;
        ensure!(
            record.partition() == i32::from(msg.destination())
                && record.key() == Some(msg.key().as_bytes()),
            "invalid ADL route"
        );
        while let Err(error) = deliver(cfg, client, producer, &msg).await {
            tracing::warn!(%error,"retrying ADL delivery");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        consumer.commit_message(&record, CommitMode::Async)?;
    }
}
