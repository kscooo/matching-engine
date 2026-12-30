use std::cmp::Reverse;
use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use risk_engine::{Index, Mark, Marks, amount};
use serde::{Deserialize, Serialize};

pub mod queue;
mod relay;
pub mod server;

pub async fn post<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    token: &str,
    url: &str,
    body: &impl Serialize,
) -> reqwest::Result<T> {
    client
        .post(url)
        .header("x-risk-token", token)
        .json(body)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Candidate {
    pub shard: u16,
    pub user_id: u64,
    pub version: u64,
    pub contract_id: u32,
    pub side: i8,
    pub qty: u64,
    pub score: u64,
    pub mark: Mark,
}

impl Candidate {
    pub fn key(&self) -> (Reverse<u64>, u16, u64) {
        (Reverse(self.score), self.shard, self.user_id)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pull {
    pub shard: u16,
    pub contract_id: u32,
    pub side: i8,
    pub price: i64,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Page {
    pub shard: u16,
    pub applied: u64,
    pub replica: u64,
    pub generation: u64,
    pub mark: Mark,
    pub rows: Vec<Candidate>,
    pub more: bool,
}

pub fn candidates(
    index: &Index,
    marks: &Marks,
    shard: u16,
    id: u32,
    side: i8,
    price: i64,
) -> Result<Vec<Candidate>> {
    let mut result = vec![];
    ensure!(
        matches!(side, -1 | 1) && marks.contains_key(&id),
        "invalid side or price unavailable"
    );
    let mark = marks[&id];
    for key in index.owners.get(&id).into_iter().flatten() {
        let v = &index.views[key];
        if v.round.is_some() {
            continue;
        }
        let Some(l) = v
            .legs
            .iter()
            .find(|l| l.contract_id == id && l.lots.signum() == i64::from(side))
        else {
            continue;
        };
        let qty = l.reducible;
        let pnl = l.pnl(mark.value)?;
        if qty == 0 || pnl <= 0 || l.cost <= 0 || (price != 0 && l.pnl(price)? <= 0) {
            continue;
        }
        let Ok(equity) = v.equity(marks) else {
            continue;
        };
        if equity <= 0 {
            continue;
        }
        let value = amount(mark.value, l.lots.unsigned_abs())?;
        let roi = i128::from(pnl) * 1_000_000_000 / i128::from(l.cost);
        let score = (roi * i128::from(value) / equity).min(i128::from(u64::MAX)) as u64;
        result.push(Candidate {
            shard,
            user_id: v.user_id,
            version: v.version,
            contract_id: id,
            side,
            qty,
            score,
            mark,
        });
    }
    Ok(result)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Summary {
    pub shard: u16,
    pub contract_id: u32,
    pub side: i8,
    pub mark: Mark,
    pub scores: Vec<(u64, u64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Select {
    pub task_id: String,
    pub contract_id: u32,
    pub side: i8,
    pub qty: u64,
    pub price: i64,
    pub exclude: Vec<(u16, u64, u64)>,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Selection {
    pub candidate: Option<Candidate>,
    pub missing: Vec<u16>,
}

pub type Lamps = BTreeMap<u64, u8>;

pub fn adl(summaries: &BTreeMap<u16, Summary>, shard: u16) -> Lamps {
    let mut all = summaries
        .values()
        .flat_map(|s| {
            s.scores
                .iter()
                .map(|&(user_id, score)| (Reverse(score), s.shard, user_id))
        })
        .collect::<Vec<_>>();
    all.sort_unstable();
    let count = all.len();
    all.into_iter()
        .enumerate()
        .filter(|(_, (_, s, _))| *s == shard)
        .map(|(i, (_, _, user_id))| (user_id, 5 - (i * 5 / count) as u8))
        .collect()
}
