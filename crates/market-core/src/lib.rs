mod bars;
mod book;
pub mod history;
pub use bars::*;
pub use book::*;

use serde::{Deserialize, Serialize};

pub mod decimal {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    use std::{fmt::Display, str::FromStr};
    pub fn serialize<T: Display, S: Serializer>(value: &T, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(value)
    }
    pub fn deserialize<'de, T: FromStr, D: Deserializer<'de>>(d: D) -> Result<T, D::Error>
    where
        T::Err: Display,
    {
        String::deserialize(d)?.parse().map_err(D::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Series {
    Trades,
    Prices,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Frame {
    Snapshot(Snapshot),
    Delta(Delta),
    Trades { trades: Vec<Trade> },
    Ready { view: Series, ready: bool },
    Bars { bars: Vec<Bar> },
    Ticker { ticker: Option<Ticker> },
    Heartbeat,
}
