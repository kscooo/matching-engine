use crate::decimal;
use anyhow::{Result, ensure};
use match_core::{EventKind, MatchEvent, Side};
use num_bigint::BigUint;
use price_api::{Price, PriceStatus};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};

pub const MINUTE: u64 = 60_000_000_000;
pub const PERIODS: [u32; 15] = [
    1, 3, 5, 10, 15, 30, 60, 120, 180, 240, 360, 480, 720, 1440, 10080,
];
const MICRO_USDT_PER_LOT_UNIT: u32 = 1000;
pub const RETAIN: usize = 1500;
pub const TRADES: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Trade,
    Index,
    Mark,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::Index => "index",
            Self::Mark => "mark",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Trade {
    #[serde(rename = "trade_id", with = "decimal")]
    pub seq: u64,
    #[serde(with = "decimal")]
    pub timestamp_ns: u64,
    pub taker_side: Side,
    #[serde(with = "decimal")]
    pub price: i64,
    #[serde(with = "decimal")]
    pub qty: u64,
}

impl Trade {
    pub fn from_event(e: &MatchEvent) -> Result<Option<Self>> {
        if let EventKind::TradeExecuted {
            taker_side,
            price,
            qty,
            ..
        } = e.kind
        {
            ensure!(price > 0 && qty > 0, "invalid execution");
            return Ok(Some(Self {
                seq: e.seq,
                timestamp_ns: e.timestamp_ns,
                taker_side,
                price,
                qty,
            }));
        }
        Ok(None)
    }

    pub fn bar(&self) -> Bar {
        Bar::new(Kind::Trade, self.timestamp_ns, self.price, self.qty)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Bar {
    pub kind: Kind,
    pub period: u32,
    pub minute: u64,
    #[serde(with = "decimal")]
    pub open: i64,
    #[serde(with = "decimal")]
    pub high: i64,
    #[serde(with = "decimal")]
    pub low: i64,
    #[serde(with = "decimal")]
    pub close: i64,
    #[serde(with = "decimal", default, skip_serializing_if = "zero")]
    pub volume: BigUint,
    #[serde(with = "decimal", default, skip_serializing_if = "zero")]
    pub turnover: BigUint,
    #[serde(with = "decimal")]
    pub count: u64,
}

fn zero(v: &BigUint) -> bool {
    v.bits() == 0
}

impl Bar {
    fn new(kind: Kind, t: u64, value: i64, volume: u64) -> Self {
        Self {
            kind,
            period: 1,
            minute: t / MINUTE,
            open: value,
            high: value,
            low: value,
            close: value,
            volume: volume.into(),
            turnover: BigUint::from(volume as u128 * value as u128) * MICRO_USDT_PER_LOT_UNIT,
            count: 1,
        }
    }

    pub fn prices(price: Price) -> Vec<Self> {
        if price.status() != PriceStatus::Live || price.valid_sources < 2 {
            return vec![];
        }
        let (Some(i @ 1..), Some(m @ 1..)) = (price.index_price, price.mark_price) else {
            return vec![];
        };
        vec![
            Self::new(Kind::Index, price.timestamp_ns, i, 0),
            Self::new(Kind::Mark, price.timestamp_ns, m, 0),
        ]
    }

    pub fn merge(&mut self, other: &Self) {
        self.high = self.high.max(other.high);
        self.low = self.low.min(other.low);
        self.close = other.close;
        self.volume += &other.volume;
        self.turnover += &other.turnover;
        self.count += other.count;
    }

    pub fn rollup(&self, period: u32) -> Self {
        Self {
            period,
            minute: self.minute - self.minute % u64::from(period),
            ..self.clone()
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ticker {
    pub start_minute: u64,
    #[serde(with = "decimal")]
    pub change_bps: i128,
    #[serde(with = "decimal")]
    pub high: i64,
    #[serde(with = "decimal")]
    pub low: i64,
    #[serde(with = "decimal")]
    pub last: i64,
    #[serde(with = "decimal")]
    pub volume: BigUint,
    #[serde(with = "decimal")]
    pub turnover: BigUint,
}

#[derive(Default)]
pub struct Window {
    rings: BTreeMap<(Kind, u32), VecDeque<Bar>>,
}

impl Window {
    pub fn append(&mut self, bar: &Bar) {
        for period in PERIODS {
            let bars = self
                .rings
                .entry((bar.kind, period))
                .or_insert_with(|| VecDeque::with_capacity(RETAIN));
            let bucket = bar.minute / u64::from(period) * u64::from(period);
            if let Some(last) = bars.back_mut()
                && last.minute == bucket
            {
                last.merge(bar);
            } else {
                if bars.len() == RETAIN {
                    bars.pop_front();
                }
                bars.push_back(bar.rollup(period));
            }
        }
    }

    pub fn tail(&self, kind: Kind, period: u32, limit: usize) -> Vec<Bar> {
        let Some(bars) = self.rings.get(&(kind, period)) else {
            return vec![];
        };
        bars.iter()
            .skip(bars.len().saturating_sub(limit))
            .cloned()
            .collect()
    }

    pub fn current(&self) -> Vec<Bar> {
        self.rings
            .values()
            .filter_map(|v| v.back().cloned())
            .collect()
    }

    pub fn ticker(&self, now: u64) -> Option<Ticker> {
        let end_minute = now / MINUTE + 1;
        let start_minute = end_minute.saturating_sub(1440);
        let bars = self.rings.get(&(Kind::Trade, 1))?;
        let mut iter = bars
            .iter()
            .filter(|b| (start_minute..end_minute).contains(&b.minute));
        let mut stats = iter.next()?.clone();
        for bar in iter {
            stats.merge(bar);
        }
        let change = i128::from(stats.close - stats.open) * 10_000 / i128::from(stats.open);
        Some(Ticker {
            start_minute,
            change_bps: change,
            high: stats.high,
            low: stats.low,
            last: stats.close,
            volume: stats.volume,
            turnover: stats.turnover,
        })
    }
}

#[derive(Default)]
pub struct Aggregate {
    pub bars: Window,
    pub trades: VecDeque<Trade>,
    pub cursor: Cursor,
}

#[derive(Debug, Default, Copy, Clone, Serialize, Deserialize)]
pub struct Cursor {
    pub epoch: u64,
    pub seq: u64,
    pub time: u64,
}

impl Cursor {
    pub fn version(self) -> (u64, u64) {
        (self.epoch, self.seq)
    }

    pub fn advance(
        &mut self,
        epoch: u64,
        seq: u64,
        time: u64,
        previous: Option<(u64, u64)>,
    ) -> Result<bool> {
        if (epoch, seq) <= self.version() {
            return Ok(false);
        }
        ensure!(time >= self.time && seq > 0, "time regression");
        if self.epoch == epoch {
            ensure!(self.seq.checked_add(1) == Some(seq), "history sequence gap");
        } else {
            ensure!(seq == 1, "missing term prefix");
        }
        if let Some(prev) = previous {
            ensure!(prev == self.version(), "history predecessor mismatch");
        }
        *self = Self { epoch, seq, time };
        Ok(true)
    }
}

impl Aggregate {
    pub fn trade(&mut self, trade: Trade) {
        self.bars.append(&trade.bar());
        self.remember(trade);
    }
    pub fn remember(&mut self, trade: Trade) {
        if self.trades.len() == TRADES {
            self.trades.pop_front();
        }
        self.trades.push_back(trade);
    }
    pub fn price(&mut self, p: Price) {
        for bar in Bar::prices(p) {
            self.bars.append(&bar);
        }
    }
}
