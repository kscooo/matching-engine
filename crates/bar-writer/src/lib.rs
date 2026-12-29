use anyhow::Result;
use market_core::history::{self, History, Record};
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    consumer::{CommitMode, Consumer, StreamConsumer},
};
use serde::Deserialize;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    history: History,
    grace_ms: u64,
}

async fn session(cfg: &Config) -> Result<()> {
    let history = &cfg.history;
    let pool = history.pool()?;
    history::prepare(&pool).await?;
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &history.brokers)
        .set("group.id", &history.group)
        .set("enable.auto.offset.store", "false")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "6000")
        .create()?;
    consumer.subscribe(&[&history.events, &history.prices])?;
    let mut interval = tokio::time::interval(Duration::from_millis(500));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            msg=consumer.recv()=>{
                let record=Record::decode(history,&msg?)?;
                history::ingest(&pool,&record).await?;
            }
            _=interval.tick()=>{
                let mut commit=TopicPartitionList::new();
                let assignment=consumer.assignment()?;
                let parts:Vec<_>=assignment.elements().iter().map(|p|(p.topic().to_owned(),p.partition())).collect();
                for (topic,part) in parts {
                    if let Some(next)=history::checkpoint(&pool,&topic,part,cfg.grace_ms).await? {
                        commit.add_partition_offset(&topic,part,Offset::Offset(next))?;
                    }
                }
                if commit.count()>0 && !consumer.assignment_lost() {
                    consumer.commit(&commit,CommitMode::Sync)?;
                }
            }
        }
    }
}

pub async fn serve(cfg: Config) -> Result<()> {
    cfg.history.pool()?;
    loop {
        if let Err(error) = session(&cfg).await {
            tracing::error!(%error,"history stopped; resuming at safe offsets");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}
