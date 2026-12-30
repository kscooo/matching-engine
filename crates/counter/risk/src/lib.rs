use std::collections::BTreeMap;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

mod index;
pub use index::*;

pub use counter_margin::{MAX_PRICE, SCALE, Table, amount, charge};

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Mark {
    pub epoch: u64,
    pub seq: u64,
    pub timestamp_ns: u64,
    pub value: i64,
}

pub type Marks = BTreeMap<u32, Mark>;

#[derive(Debug)]
pub struct Leg {
    pub contract_id: u32,
    pub lots: i64,
    pub cost: i64,
    pub margin: i64,
    pub reducible: u64,
}

impl Leg {
    pub fn pnl(&self, price: i64) -> Result<i64> {
        counter_margin::pnl(self.cost, self.lots, price)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Round {
    pub round: u64,
    pub step: u32,
    #[serde(default)]
    pub stalled: Vec<u32>,
    #[serde(default)]
    pub ioc: Option<u64>,
}

pub type Key = (u64, u32);

#[derive(Default, Debug)]
pub struct View {
    pub user_id: u64,
    pub scope: u32,
    pub version: u64,
    pub cash: i64,
    pub order_risk: i64,
    pub pending: bool,
    pub legs: Vec<Leg>,
    pub round: Option<Round>,
    pub warned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Health {
    pub equity: i64,
    pub maintenance: i64,
    pub exit_fee: i64,
    pub order_risk: i64,
}

impl Health {
    pub fn cushion(&self, warning: bool) -> i128 {
        let required =
            i128::from(self.maintenance) + i128::from(self.order_risk) + i128::from(self.exit_fee);
        i128::from(self.equity)
            - if warning {
                (required * 4 + 2) / 3
            } else {
                required
            }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Close {
    pub contract_id: u32,
    pub lots: i64,
    pub price: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Decision {
    Warn(bool),
    Freeze,
    Release,
    Reduce(Close),
    Takeover(Vec<Close>),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Proposal {
    pub user_id: u64,
    pub scope: u32,
    pub version: u64,
    pub params: u32,
    pub round: u64,
    pub step: u32,
    pub marks: Marks,
    pub health: Health,
    pub action: Decision,
}

impl View {
    pub fn key(&self) -> Key {
        (self.user_id, self.scope)
    }

    pub fn equity(&self, marks: &Marks) -> Result<i128> {
        self.legs.iter().try_fold(i128::from(self.cash), |sum, l| {
            let mark = marks.get(&l.contract_id).context("missing mark")?;
            Ok(sum + i128::from(l.margin) + i128::from(l.pnl(mark.value)?))
        })
    }

    pub fn health(&self, table: &Table, marks: &Marks) -> Result<Health> {
        let mut maintenance = 0i128;
        let mut exit_fee = 0i128;
        for l in &self.legs {
            let mark = marks.get(&l.contract_id).context("missing mark")?.value;
            let r = table.get(&l.contract_id).context("missing terms")?;
            let n = amount(mark, l.lots.unsigned_abs())?;
            maintenance += i128::from(r.maintenance(n)?);
            exit_fee += i128::from(charge(n, r.taker_bps));
        }
        Ok(Health {
            equity: self.equity(marks)?.try_into()?,
            maintenance: maintenance.try_into()?,
            exit_fee: exit_fee.try_into()?,
            order_risk: self.order_risk,
        })
    }

    pub fn boundary(&self, table: &Table, warning: bool) -> Result<Option<i64>> {
        let [l] = self.legs.as_slice() else {
            anyhow::bail!("not a single position")
        };
        let long = l.lots > 0;
        let mut marks = Marks::from([(l.contract_id, Mark::default())]);
        let mut unsafe_at = |value| -> Result<bool> {
            marks.get_mut(&l.contract_id).unwrap().value = value;
            Ok(self.health(table, &marks)?.cushion(warning) <= 0)
        };
        let (mut lo, mut hi) = (1, MAX_PRICE);
        if !unsafe_at(if long { lo } else { hi })? {
            return Ok(None);
        }
        while lo < hi {
            let mid = lo + (hi - lo + i64::from(long)) / 2;
            if unsafe_at(mid)? == long {
                lo = mid + i64::from(!long);
            } else {
                hi = mid - i64::from(long);
            }
        }
        Ok(Some(lo))
    }

    pub fn solve(&self, table: &Table, params: u32, prices: &Marks) -> Result<Option<Proposal>> {
        let health = self.health(table, prices)?;
        let action = if let Some(round) = &self.round {
            if self.pending || round.ioc.is_some() {
                return Ok(None);
            }
            if self.legs.is_empty() || health.cushion(false) > 0 {
                Decision::Release
            } else {
                self.next(table, prices, round, health)?
            }
        } else if self.legs.is_empty() {
            return Ok(None);
        } else if health.cushion(false) <= 0 {
            Decision::Freeze
        } else if (health.cushion(true) <= 0) != self.warned {
            Decision::Warn(!self.warned)
        } else {
            return Ok(None);
        };
        Ok(Some(Proposal {
            user_id: self.user_id,
            scope: self.scope,
            version: self.version,
            params,
            round: self.round.as_ref().map_or(0, |r| r.round),
            step: self.round.as_ref().map_or(0, |r| r.step),
            marks: self
                .legs
                .iter()
                .map(|l| (l.contract_id, prices[&l.contract_id]))
                .collect(),
            health,
            action,
        }))
    }

    fn next(&self, table: &Table, marks: &Marks, round: &Round, h: Health) -> Result<Decision> {
        let total = self.legs.iter().try_fold(0i128, |sum, l| {
            Ok::<_, anyhow::Error>(
                sum + i128::from(amount(marks[&l.contract_id].value, l.lots.unsigned_abs())?),
            )
        })?;
        let mut best = None;
        let mut transfer = vec![];
        for l in &self.legs {
            let r = &table[&l.contract_id];
            let mark = marks[&l.contract_id].value;
            let qty = l.lots.unsigned_abs();
            let sign = l.lots.signum();
            let raw = i128::from(mark) * (total - i128::from(sign) * i128::from(h.equity));
            let tick = i128::from(r.tick);
            let price = if sign > 0 {
                -(-raw).div_euclid(total * tick) * tick
            } else {
                raw.div_euclid(total * tick) * tick
            };
            let price = i64::try_from(price.clamp(tick, i128::from(MAX_PRICE) / tick * tick))?;
            transfer.push(Close {
                contract_id: l.contract_id,
                lots: l.lots,
                price,
            });
            if round.stalled.contains(&l.contract_id) || h.equity <= 0 {
                continue;
            }
            if let Some(cut) = r.lower(mark, qty)? {
                let divisor = (10_000 - sign * i64::from(r.taker_bps)) * r.tick;
                let protect = if sign > 0 {
                    (price * 10_000 + divisor - 1) / divisor * r.tick
                } else {
                    price * 10_000 / divisor * r.tick
                };
                if !(1..=MAX_PRICE).contains(&protect) {
                    continue;
                }
                let priority = (r.liquidity, std::cmp::Reverse(l.contract_id));
                if best.as_ref().is_none_or(|(key, _)| priority > *key) {
                    best = Some((
                        priority,
                        Close {
                            contract_id: l.contract_id,
                            lots: sign * cut as i64,
                            price: protect,
                        },
                    ));
                }
            }
        }
        Ok(match best {
            Some((_, order)) => Decision::Reduce(order),
            None => Decision::Takeover(transfer),
        })
    }
}
