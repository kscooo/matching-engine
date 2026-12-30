use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use counter_server::settlement;
use counter_server::settlement::Settlement;
use rdkafka::Message;
use rdkafka::consumer::{CommitMode, Consumer};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    peers: Vec<SocketAddr>,
    shards: u16,
    shard: Option<u16>,
    client: BTreeMap<String, String>,
    topic: String,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().init();
    let mut config: Settings = counter_server::settings()?;
    config
        .client
        .entry("topic.metadata.refresh.interval.ms".into())
        .or_insert_with(|| "1000".into());
    ensure!(
        config.shard.is_none_or(|id| id < config.shards),
        "invalid target shard"
    );
    let settlement = Settlement::new(config.peers, config.shards)?;
    let group = config
        .client
        .get("group.id")
        .context("missing group.id")?
        .clone();
    let consumer = settlement::consumer(config.client)?;
    consumer.subscribe(&[&config.topic])?;
    let monitor = async {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            if consumer.assignment()?.count() != 0 {
                continue;
            }
            let groups = match consumer.fetch_group_list(Some(&group), Duration::from_secs(1)) {
                Ok(groups) => groups,
                Err(error) => {
                    tracing::warn!(%error, "cannot verify empty assignment");
                    continue;
                }
            };
            if groups
                .groups()
                .iter()
                .any(|g| g.name() == group && g.state() == "Stable" && g.members().len() == 1)
                && consumer.assignment()?.count() == 0
            {
                tracing::warn!("rejoining single-member group with no assigned partition");
                consumer.unsubscribe();
                consumer.subscribe(&[&config.topic])?;
            }
        }
    };
    tokio::pin!(monitor);
    loop {
        let record = tokio::select! {
            record = settlement::next_record(&consumer) => record?,
            result = &mut monitor => return result,
        };
        ensure!(record.partition() == 0, "unexpected partition");
        let body = record.payload().context("empty report")?;
        let body = Bytes::copy_from_slice(body);
        if let Some(id) = config.shard {
            settlement.deliver_to(id, body).await?;
        } else {
            settlement.deliver(body).await?;
        }
        consumer.commit_message(&record, CommitMode::Sync)?;
    }
}
