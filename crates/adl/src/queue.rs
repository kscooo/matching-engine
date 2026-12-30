use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Result;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Task {
    pub task_id: String,
    pub batch: u64,
    pub source: u16,
    pub system: u64,
    pub target: u16,
    pub user_id: u64,
    pub version: u64,
    pub contract_id: u32,
    pub lots: i64,
    pub price: i64,
    pub params: u32,
    #[serde(default)]
    pub funded_at_ns: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Ack {
    pub task: Task,
    pub actual: u64,
    pub pnl: i64,
    pub log_index: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Queue {
    pub client: BTreeMap<String, String>,
    pub topic: String,
}

#[derive(Serialize, Deserialize)]
pub enum Message {
    Task(Task),
    Ack(Ack),
}

impl Message {
    pub fn destination(&self) -> u16 {
        match self {
            Self::Task(t) => t.target,
            Self::Ack(a) => a.task.source,
        }
    }

    pub fn key(&self) -> &str {
        match self {
            Self::Task(t) => &t.task_id,
            Self::Ack(a) => &a.task.task_id,
        }
    }
}

impl Queue {
    pub fn producer(&self) -> Result<FutureProducer> {
        Ok(ClientConfig::from_iter(self.client.clone())
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("message.timeout.ms", "2000")
            .create()?)
    }

    pub async fn send(&self, producer: &FutureProducer, message: &Message) -> Result<()> {
        let payload = rmp_serde::to_vec(message)?;
        let record = FutureRecord::to(&self.topic)
            .partition(i32::from(message.destination()))
            .key(message.key())
            .payload(&payload);
        producer
            .send(record, Duration::from_millis(100))
            .await
            .map_err(|(e, _)| e)?;
        Ok(())
    }
}
