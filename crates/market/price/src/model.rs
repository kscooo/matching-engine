use anyhow::{Context, Result, ensure};
use price_api::{LocalQuote, Price, PriceStatus};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub name: String,
    pub url: String,
    pub weight: u32,
    pub numerator: u32,
    pub denominator: u32,
    pub max_age_ms: u32,
    #[serde(default)]
    pub format: Format,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    #[default]
    Integer,
    BinanceTrades,
    OkxTrades,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentConfig {
    pub contract_id: u32,
    pub local: String,
    pub min_sources: usize,
    pub outlier_bps: u32,
    pub basis_limit_bps: u32,
    pub window: usize,
    pub sources: Vec<Source>,
}

#[derive(Clone, Copy, Default)]
pub struct Spot {
    pub timestamp_ns: u64,
    pub price: Option<i64>,
}

fn rounded(a: i128, b: i128) -> Option<i64> {
    let abs = a.checked_abs()?.checked_add(b / 2)?.checked_div(b)?;
    i64::try_from(abs * a.signum()).ok()
}

impl Source {
    pub fn parse(&self, payload: Value, now: u64) -> Option<Spot> {
        let (value, ts) = match self.format {
            Format::Integer => (
                payload["price"].as_i64()?.to_string(),
                payload["timestamp_ns"].as_u64()?,
            ),
            Format::BinanceTrades => {
                let [trade] = payload.as_array()?.as_slice() else {
                    return None;
                };
                (
                    trade["price"].as_str()?.to_owned(),
                    trade["time"].as_u64()?.checked_mul(1_000_000)?,
                )
            }
            Format::OkxTrades => {
                if payload["code"] != "0" {
                    return None;
                }
                let [tick] = payload["data"].as_array()?.as_slice() else {
                    return None;
                };
                (
                    tick["px"].as_str()?.to_owned(),
                    tick["ts"]
                        .as_str()?
                        .parse::<u64>()
                        .ok()?
                        .checked_mul(1_000_000)?,
                )
            }
        };
        if ts == 0 || ts > now {
            return None;
        }
        let (whole, frac) = value.split_once('.').unwrap_or((&value, ""));
        if frac.len() > 18
            || whole.is_empty()
            || !whole
                .bytes()
                .chain(frac.bytes())
                .all(|c| c.is_ascii_digit())
        {
            return None;
        }
        let units = format!("{whole}{frac}").parse::<i128>().ok()?;
        let price = rounded(
            units.checked_mul(self.numerator.into())?,
            i128::from(self.denominator) * 10_i128.pow(frac.len() as u32),
        )?;
        (price > 0).then_some(Spot {
            timestamp_ns: ts,
            price: Some(price),
        })
    }
}

impl InstrumentConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.window > 0
                && self.window <= 86_400
                && (2..=self.sources.len()).contains(&self.min_sources)
                && self.outlier_bps <= 10_000
                && self.basis_limit_bps < 10_000,
            "invalid pricing limits"
        );
        let mut names = BTreeSet::new();
        let mut urls = BTreeSet::new();
        for s in &self.sources {
            ensure!(
                names.insert(&s.name)
                    && urls.insert(&s.url)
                    && !s.name.is_empty()
                    && s.weight
                        .min(s.numerator)
                        .min(s.denominator)
                        .min(s.max_age_ms)
                        > 0,
                "invalid source"
            );
            reqwest::Url::parse(&s.url).context("bad spot URL")?;
        }
        Ok(())
    }
}

pub struct Model {
    cfg: InstrumentConfig,
    basis: VecDeque<i64>,
    sum: i128,
}

impl Model {
    pub fn new(cfg: InstrumentConfig) -> Self {
        Self {
            basis: VecDeque::with_capacity(cfg.window),
            cfg,
            sum: 0,
        }
    }

    pub fn sample(&mut self, now: u64, local: Option<LocalQuote>, quotes: &[Spot]) -> Price {
        let mut fresh = Vec::new();
        for (s, q) in self.cfg.sources.iter().zip(quotes) {
            if let Some(p) = q.price
                && now
                    .checked_sub(q.timestamp_ns)
                    .is_some_and(|d| d < u64::from(s.max_age_ms) * 1_000_000)
            {
                fresh.push((i128::from(p), s));
            } else {
                tracing::debug!(source = s.name, "missing or stale");
            }
        }
        fresh.sort_unstable_by_key(|&(p, _)| p);
        let n = fresh.len();
        if n > 0 {
            let twice_median = fresh[(n - 1) / 2].0 + fresh[n / 2].0;
            fresh.retain(|&(p, s)| {
                let valid = (2 * p - twice_median).abs() * 10_000
                    <= twice_median * i128::from(self.cfg.outlier_bps);
                tracing::debug!(source=s.name,price=%p,valid,"spot selection");
                valid
            });
        }
        let mut price = Price {
            contract_id: self.cfg.contract_id,
            timestamp_ns: now,
            valid_sources: fresh.len() as u32,
            status: PriceStatus::Degraded.into(),
            ..Default::default()
        };
        if fresh.len() >= self.cfg.min_sources {
            let total = fresh
                .iter()
                .try_fold(0i128, |a, (p, s)| a.checked_add(p * i128::from(s.weight)));
            let weight = fresh.iter().map(|(_, s)| i128::from(s.weight)).sum();
            price.index_price = total.and_then(|x| rounded(x, weight));
        }
        let basis = price.index_price.and_then(|idx| {
            let q = local.filter(|q| q.ready && q.contract_id == self.cfg.contract_id)?;
            let index = i128::from(idx);
            let limit = index * i128::from(self.cfg.basis_limit_bps) / 10_000;
            match (q.bid, q.ask) {
                (Some(b), Some(a)) if b > 0 && a > b => {
                    let spread = (i128::from(b) - index).max(0) - (index - i128::from(a)).max(0);
                    price.premium_ppm =
                        Some((spread * 1_000_000 / index).clamp(-1_000_000, 1_000_000) as i32);
                    let mid = i128::from(rounded(i128::from(a) + i128::from(b), 2)?);
                    let reference = match (q.last, q.last_trade_ns) {
                        (Some(last), Some(t))
                            if last > 0
                                && now.checked_sub(t).is_some_and(|d| d < 5_000_000_000) =>
                        {
                            let mut centers = [index, mid, i128::from(last)];
                            centers.sort_unstable();
                            centers[1]
                        }
                        _ => mid,
                    };
                    Some((reference - index).clamp(-limit, limit) as i64)
                }
                (None, None) | (Some(1..), None) | (None, Some(1..)) => {
                    price.premium_ppm = Some(0);
                    Some(0)
                }
                _ => None,
            }
        });
        if let Some(basis) = basis {
            if self.basis.len() == self.cfg.window {
                self.sum -= i128::from(self.basis.pop_front().unwrap());
            }
            self.basis.push_back(basis);
            self.sum += i128::from(basis);
            if self.basis.len() == self.cfg.window {
                price.mark_price = rounded(self.sum, self.cfg.window as i128)
                    .and_then(|avg| price.index_price?.checked_add(avg))
                    .filter(|p| *p > 0);
                if price.mark_price.is_some() {
                    price.status = PriceStatus::Live.into();
                }
            }
        } else {
            self.reset();
        }
        price
    }

    pub fn reset(&mut self) {
        self.basis.clear();
        self.sum = 0;
    }
}
