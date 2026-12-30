use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use rdkafka::{ClientConfig, producer::FutureProducer};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ledger::{End, Shard, Terminal};

pub const PAGE: usize = 100;
pub const MORE: &str = "x-archive-more";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kafka {
    pub client: BTreeMap<String, String>,
    pub topic: String,
}

impl Kafka {
    pub(crate) fn producer(&self) -> Result<FutureProducer> {
        ensure!(
            !self.topic.is_empty()
                && self
                    .client
                    .get("bootstrap.servers")
                    .is_some_and(|v| !v.is_empty()),
            "missing terminal topic or brokers"
        );
        Ok(ClientConfig::from_iter(self.client.clone())
            .set("allow.auto.create.topics", "false")
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("linger.ms", "0")
            .set("message.timeout.ms", "5000")
            .create()?)
    }
}

#[derive(Serialize, Deserialize)]
pub struct Watermark {
    pub cluster: String,
    pub shard: Shard,
    pub shards: Shard,
    pub after: u64,
    pub through: u64,
    pub digest: [u8; 32],
}

pub fn digest(items: &[Terminal]) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    for item in items {
        hash.update(Sha256::digest(serde_json::to_vec(item)?));
    }
    Ok(hash.finalize().into())
}

impl Terminal {
    pub fn validate(&self, shards: Shard) -> Result<()> {
        let o = &self.order;
        ensure!(
            self.shard < shards
                && self.user_id > 0
                && self.user_id % u64::from(shards) == u64::from(self.shard)
                && o.order_id >> 48 == u64::from(self.shard)
                && o.order_id & ((1 << 48) - 1) != 0
                && (1..1 << 48).contains(&self.push_id),
            "invalid terminal identity"
        );
        ensure!(
            o.pending.is_none()
                && o.retiring.is_none()
                && o.frozen == 0
                && o.contract_id > 0
                && o.qty > 0,
            "unfinished order"
        );
        let mut last = 0;
        let mut filled = 0u64;
        for f in &o.fills {
            ensure!(
                f.seq > last && f.qty > 0 && f.price > 0,
                "invalid execution"
            );
            filled = filled.checked_add(f.qty).context("fill overflow")?;
            last = f.seq;
        }
        ensure!(filled == o.filled, "wrong cumulative size");
        let valid = match self.end {
            End::Filled => filled == o.qty && self.seq == Some(last),
            End::Canceled(_) => filled < o.qty && self.seq.is_some_and(|seq| seq > last),
            End::Rejected(_) => filled == 0 && self.seq.is_some_and(|seq| seq > 0),
            End::NotSent(_) => filled == 0 && self.seq.is_none(),
        };
        ensure!(valid, "inconsistent terminal");
        Ok(())
    }
}
