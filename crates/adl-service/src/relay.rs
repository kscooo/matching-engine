use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures::{StreamExt, stream::FuturesUnordered};
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer,
};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::producer::FutureProducer;
use rdkafka::{ClientConfig, ClientContext, Message as _, TopicPartitionList};
use reqwest::Client;
use tokio::sync::watch;

use crate::{
    post,
    queue::{Ack, Message},
    server::Config,
};

struct Ownership {
    empty: watch::Sender<bool>,
}

impl ClientContext for Ownership {}

impl ConsumerContext for Ownership {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, event: &Rebalance<'_>) {
        tracing::info!(?event, "ADL group rebalance");
        self.empty
            .send_replace(matches!(event, Rebalance::Assign(parts) if parts.count() == 0));
        if let Rebalance::Revoke(parts) = event {
            let _ = consumer.resume(parts);
        }
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        if let Err(error) = result {
            tracing::warn!(%error, ?offsets, "ADL offset commit failed");
        }
    }
}

async fn deliver(
    cfg: &Config,
    client: &Client,
    producer: &FutureProducer,
    msg: &Message,
) -> Result<()> {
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

fn check_assignment(cfg: &Config, consumer: &StreamConsumer<Ownership>) -> Result<()> {
    let topic = &cfg.queue.topic;
    let groups = match consumer.fetch_group_list(Some(topic), Duration::from_secs(1)) {
        Ok(groups) => groups,
        Err(error) => {
            tracing::warn!(%error, "cannot verify empty ADL assignment");
            return Ok(());
        }
    };
    for group in groups.groups() {
        if group.name() != topic || group.state() != "Stable" {
            continue;
        }
        consumer.context().empty.send_replace(false);
        let members = group.members();
        if members.len() <= usize::from(cfg.shards)
            || members
                .windows(2)
                .all(|m| m[0].assignment() == m[1].assignment())
        {
            tracing::warn!("rejoining ADL group after unexpected empty assignment");
            consumer.unsubscribe();
            consumer.subscribe(&[topic])?;
        }
    }
    Ok(())
}

async fn consume(cfg: &Config, consumer: &StreamConsumer<Ownership>) -> Result<()> {
    let client = &Client::builder().timeout(Duration::from_secs(5)).build()?;
    let producer = &cfg.queue.producer()?;
    let mut jobs = FuturesUnordered::new();
    let mut check = tokio::time::interval(Duration::from_secs(2));
    loop {
        let record = tokio::select! {
            biased;
            Some(result) = jobs.next() => {
                result?;
                continue;
            }
            _ = check.tick() => {
                let empty = *consumer.context().empty.borrow();
                if empty {
                    tokio::task::block_in_place(|| check_assignment(cfg, consumer))?;
                }
                continue;
            }
            record = consumer.recv() => match record {
                Err(KafkaError::MessageConsumption(error)) => {
                    tracing::warn!(%error, "ADL consumer waiting for Kafka");
                    continue;
                }
                record => record?,
            }
        };
        let msg: Message = rmp_serde::from_slice(record.payload().context("missing ADL message")?)?;
        ensure!(
            record.partition() == i32::from(msg.destination())
                && msg.destination() < cfg.shards
                && record.key() == Some(msg.key().as_bytes()),
            "invalid ADL route"
        );
        let mut partition = TopicPartitionList::new();
        partition.add_partition(record.topic(), record.partition());
        consumer.pause(&partition)?;
        let mut revoked = consumer.context().empty.subscribe();
        jobs.push(async move {
            tokio::select! {
                biased;
                _ = revoked.changed() => return anyhow::Ok(()),
                _ = async {
                    while let Err(error) = deliver(cfg, client, producer, &msg).await {
                        tracing::warn!(%error, "retrying ADL delivery");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                } => {}
            }
            if !consumer.assignment_lost() {
                consumer.commit_message(&record, CommitMode::Async)?;
                consumer.resume(&partition)?;
            }
            Ok(())
        });
    }
}

pub async fn run(cfg: &Config) -> Result<()> {
    let topic = &cfg.queue.topic;
    let mut options = cfg.queue.client.clone();
    options
        .entry("topic.metadata.refresh.interval.ms".into())
        .or_insert_with(|| "1000".into());
    let consumer: StreamConsumer<Ownership> = ClientConfig::from_iter(options)
        .set("group.id", topic)
        .set("group.protocol", "classic")
        .set("partition.assignment.strategy", "range")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("allow.auto.create.topics", "false")
        .set("auto.offset.reset", "earliest")
        .create_with_context(Ownership {
            empty: watch::channel(false).0,
        })?;
    loop {
        let meta = tokio::task::block_in_place(|| {
            consumer.fetch_metadata(Some(topic), Duration::from_secs(2))
        });
        if let Ok(meta) = meta
            && let Some(t) = meta
                .topics()
                .iter()
                .find(|t| t.name() == topic && t.error().is_none())
            && !t.partitions().is_empty()
            && t.partitions()
                .iter()
                .all(|p| p.leader() >= 0 && p.error().is_none())
        {
            ensure!(
                t.partitions().len() == usize::from(cfg.shards),
                "ADL partition count mismatch"
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    consumer.subscribe(&[topic])?;
    consume(cfg, &consumer).await
}
