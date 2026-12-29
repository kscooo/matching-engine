mod bars;
mod book;
pub mod history;
pub use bars::*;
pub use book::*;

use serde::{Deserialize, Serialize};

pub fn settings<T: serde::de::DeserializeOwned>() -> anyhow::Result<T> {
    use anyhow::Context;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let path = std::env::args_os()
        .nth(1)
        .context("provide a TOML configuration file")?;
    Ok(toml::from_str(&std::fs::read_to_string(path)?)?)
}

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
