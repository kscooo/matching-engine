use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

pub const SCALE: i64 = 1000;
pub const MAX_PRICE: i64 = 1_000_000;
pub const MAX_LOTS: u64 = 1_000_000;
pub const VERSION: u32 = 1;
pub const MAKER_BPS: u32 = 2;
pub const TAKER_BPS: u32 = 5;
pub const DEFAULT_LEVERAGE: u32 = 10;

fn default_leverage() -> u32 {
    DEFAULT_LEVERAGE
}

fn is_default_leverage(value: &u32) -> bool {
    *value == DEFAULT_LEVERAGE
}

pub type Table = BTreeMap<u32, Rules>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskTier {
    pub cap: i64,
    pub bps: u32,
    pub max_leverage: u32,
}

pub fn compile_tiers(input: &[RiskTier]) -> Result<Vec<Tier>> {
    ensure!((1..=128).contains(&input.len()), "invalid tier count");
    let mut tiers = Vec::with_capacity(input.len());
    let (mut cap, mut bps, mut deduction) = (0i64, 0u32, 0i128);
    for item in input {
        ensure!(item.bps > 0 && item.bps >= bps, "invalid maintenance rate");
        deduction += i128::from(cap) * i128::from(item.bps - bps);
        ensure!(deduction % 10000 == 0, "fractional tier deduction");
        cap = item.cap;
        bps = item.bps;
        tiers.push(Tier {
            cap,
            bps,
            max_leverage: item.max_leverage,
            deduction: (deduction / 10000).try_into()?,
        });
    }
    let rules = Rules {
        tiers,
        ..Rules::default()
    };
    rules.validate()?;
    Ok(rules.tiers)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tier {
    pub cap: i64,
    pub bps: u32,
    pub deduction: i64,
    #[serde(
        default = "default_leverage",
        skip_serializing_if = "is_default_leverage"
    )]
    pub max_leverage: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rules {
    pub tiers: Vec<Tier>,
    pub fixed_mm: Option<i64>,
    pub tick: i64,
    pub step: u64,
    pub liquidity: u64,
    pub taker_bps: u32,
    pub maker_bps: u32,
}

impl Default for Rules {
    fn default() -> Self {
        Self {
            tiers: vec![
                Tier {
                    max_leverage: DEFAULT_LEVERAGE,
                    cap: 300_000_000_000,
                    bps: 500,
                    deduction: 0,
                },
                Tier {
                    max_leverage: DEFAULT_LEVERAGE,
                    cap: MAX_PRICE * SCALE * MAX_LOTS as i64,
                    bps: 1000,
                    deduction: 15_000_000_000,
                },
            ],
            fixed_mm: None,
            tick: 1,
            step: 1,
            liquidity: MAX_LOTS,
            taker_bps: TAKER_BPS,
            maker_bps: MAKER_BPS,
        }
    }
}

pub fn amount(price: i64, qty: u64) -> Result<i64> {
    ensure!(
        (1..=MAX_PRICE).contains(&price) && qty <= MAX_LOTS,
        "contract bounds"
    );
    Ok(price * qty as i64 * SCALE)
}

pub fn charge(n: i64, bps: u32) -> i64 {
    ((i128::from(n) * i128::from(bps) + 9999) / 10000) as i64
}

pub fn initial(n: i64, leverage: u32) -> i64 {
    (n as u64).div_ceil(u64::from(leverage)) as i64
}

pub fn pnl(cost: i64, lots: i64, mark: i64) -> Result<i64> {
    ensure!(cost >= 0, "negative cost");
    Ok((amount(mark, lots.unsigned_abs())? - cost) * lots.signum())
}

impl Rules {
    pub fn validate(&self) -> Result<()> {
        let max = amount(MAX_PRICE, MAX_LOTS)?;
        ensure!(
            (1..=MAX_PRICE).contains(&self.tick) && (1..=MAX_LOTS).contains(&self.step),
            "invalid precision"
        );
        ensure!(
            self.maker_bps <= self.taker_bps && self.taker_bps <= 1000,
            "invalid fees"
        );
        ensure!(
            self.fixed_mm.is_none_or(|v| (0..=max).contains(&v)),
            "invalid maintenance"
        );
        let mut prior = Tier {
            max_leverage: u32::MAX,
            cap: 0,
            bps: 0,
            deduction: 0,
        };
        for &tier in &self.tiers {
            ensure!(
                tier.cap > prior.cap
                    && (1..=prior.max_leverage).contains(&tier.max_leverage)
                    && tier.bps >= prior.bps
                    && tier.bps <= 5000
                    && tier.deduction >= prior.deduction,
                "invalid tier"
            );
            ensure!(
                i128::from(tier.deduction - prior.deduction) * 10000
                    == i128::from(prior.cap) * i128::from(tier.bps - prior.bps),
                "tier discontinuity"
            );
            prior = tier;
        }
        ensure!(prior.cap >= max, "tier coverage");
        Ok(())
    }

    pub fn tier(&self, n: i64) -> Result<(usize, Tier)> {
        ensure!(n >= 0, "negative notional");
        self.tiers
            .iter()
            .copied()
            .enumerate()
            .find(|(_, tier)| tier.cap >= n)
            .context("tier coverage")
    }

    pub fn maintenance(&self, n: i64) -> Result<i64> {
        if n == 0 {
            return Ok(0);
        }
        let (_, tier) = self.tier(n)?;
        Ok(self
            .fixed_mm
            .unwrap_or_else(|| charge(n, tier.bps) - tier.deduction))
    }

    pub fn lower(&self, mark: i64, qty: u64) -> Result<Option<u64>> {
        let (level, _) = self.tier(amount(mark, qty)?)?;
        if level == 0 || self.fixed_mm.is_some() {
            return Ok(None);
        }
        ensure!(self.step > 0, "zero step");
        let left = (self.tiers[level - 1].cap / amount(mark, 1)?) as u64;
        let cut = (qty - left / self.step * self.step).min(self.liquidity / self.step * self.step);
        Ok((cut > 0 && cut < qty).then_some(cut))
    }
}
