use crate::decimal;
use anyhow::{Context, Result, ensure};
use match_api::{Wire, proto};
use match_core::{Depth, Side, UpdateKind};
use price_api::LocalQuote;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Level {
    #[serde(with = "decimal")]
    pub price: i64,
    #[serde(with = "decimal")]
    pub qty: u128,
    pub orders: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Snapshot {
    #[serde(with = "decimal")]
    pub seq: u64,
    #[serde(with = "decimal")]
    pub timestamp_ns: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Delta {
    #[serde(with = "decimal")]
    pub first_seq: u64,
    #[serde(with = "decimal")]
    pub last_seq: u64,
    #[serde(with = "decimal")]
    pub timestamp_ns: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

#[derive(Default)]
pub struct Book {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub last: Option<(i64, u64)>,
    bids: BTreeMap<i64, Level>,
    asks: BTreeMap<i64, Level>,
}

impl Book {
    pub fn load(depth: proto::Depth) -> Result<Self> {
        let depth: Depth = Wire::decode(depth).context("invalid depth")?;
        let level = |l: match_core::Level| Level {
            price: l.price,
            qty: l.qty,
            orders: l.order_count,
        };
        Self::from_snapshot(Snapshot {
            seq: depth.seq,
            timestamp_ns: depth.timestamp_ns,
            bids: depth.bids.into_iter().map(level).collect(),
            asks: depth.asks.into_iter().map(level).collect(),
        })
    }

    pub fn from_snapshot(depth: Snapshot) -> Result<Self> {
        let mut book = Self {
            seq: depth.seq,
            timestamp_ns: depth.timestamp_ns,
            ..Default::default()
        };
        for (side, levels) in [(&mut book.bids, depth.bids), (&mut book.asks, depth.asks)] {
            for l in levels {
                ensure!(
                    l.price > 0 && l.qty > 0 && l.orders > 0 && side.insert(l.price, l).is_none(),
                    "invalid snapshot level"
                );
            }
        }
        book.check()?;
        Ok(book)
    }

    fn check(&self) -> Result<()> {
        if let (Some(b), Some(a)) = self.bbo() {
            ensure!(b < a, "crossed book");
        }
        Ok(())
    }

    pub fn bbo(&self) -> (Option<i64>, Option<i64>) {
        (
            self.bids.keys().next_back().copied(),
            self.asks.keys().next().copied(),
        )
    }

    pub fn snapshot(&self, limit: usize) -> Snapshot {
        Snapshot {
            seq: self.seq,
            timestamp_ns: self.timestamp_ns,
            bids: self.bids.values().rev().take(limit).cloned().collect(),
            asks: self.asks.values().take(limit).cloned().collect(),
        }
    }

    pub fn local(&self, id: u32) -> LocalQuote {
        let (bid, ask) = self.bbo();
        LocalQuote {
            contract_id: id,
            update_seq: self.seq,
            timestamp_ns: self.timestamp_ns,
            bid,
            ask,
            last: self.last.map(|(p, _)| p),
            last_trade_ns: self.last.map(|(_, t)| t),
            ready: true,
        }
    }

    pub fn update(&mut self, batch: proto::UpdateBatch) -> Result<Option<Delta>> {
        ensure!(
            batch.first_seq > 0 && !batch.updates.is_empty(),
            "empty batch"
        );
        let first_seq = self.seq.checked_add(1).context("depth exhausted")?;
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        let mut end = self.seq;
        let mut last = self.last;
        for (i, update) in batch.updates.into_iter().enumerate() {
            let seq = batch
                .first_seq
                .checked_add(i as u64)
                .context("invalid range")?;
            if seq < first_seq {
                continue;
            }
            ensure!(
                seq == end + 1 && batch.timestamp_ns >= self.timestamp_ns,
                "depth gap or clock regression"
            );
            end = seq;
            match UpdateKind::decode(update.kind).context("unknown update")? {
                UpdateKind::Trade { price, qty, .. } => {
                    ensure!(price > 0 && qty > 0, "invalid trade");
                    last = Some((price, batch.timestamp_ns));
                }
                UpdateKind::LevelChange {
                    side,
                    price,
                    qty,
                    order_count,
                } => {
                    let side = match side {
                        Side::Bid => &mut bids,
                        Side::Ask => &mut asks,
                    };
                    side.insert(
                        price,
                        Level {
                            price,
                            qty,
                            orders: order_count,
                        },
                    );
                }
            }
        }
        if end == self.seq {
            return Ok(None);
        }
        let delta = Delta {
            first_seq,
            last_seq: end,
            timestamp_ns: batch.timestamp_ns,
            bids: bids.into_values().rev().collect(),
            asks: asks.into_values().collect(),
        };
        self.apply(&delta)?;
        self.last = last;
        Ok(Some(delta))
    }

    pub fn apply(&mut self, d: &Delta) -> Result<()> {
        ensure!(
            self.seq.checked_add(1) == Some(d.first_seq)
                && d.last_seq >= d.first_seq
                && d.timestamp_ns >= self.timestamp_ns,
            "bad depth sequence"
        );
        for (side, levels) in [(&mut self.bids, &d.bids), (&mut self.asks, &d.asks)] {
            for l in levels {
                ensure!(l.price > 0 && (l.orders == 0 || l.qty > 0), "invalid level");
                if l.orders == 0 {
                    side.remove(&l.price);
                } else {
                    side.insert(l.price, l.clone());
                }
            }
        }
        self.seq = d.last_seq;
        self.timestamp_ns = d.timestamp_ns;
        self.check()
    }
}
