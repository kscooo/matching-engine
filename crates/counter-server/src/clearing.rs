use std::{collections::BTreeMap, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use match_api::proto::{ContractRequest, contract_admin_client::ContractAdminClient};
use price_api::{Price, PriceStatus, now_ns};
use prost::Message as _;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    message::Headers,
};
use serde::Deserialize;
use tonic::transport::Channel;

use crate::consensus::Group;
use crate::ledger::{
    Input,
    clearing::{Cut, Progress, SECOND, Schedule, Statement},
    risk::Phase,
};

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub brokers: String,
    pub topic: String,
    pub partitions: u32,
    pub delist_window_secs: u32,
    pub funding: BTreeMap<u32, Schedule>,
}

impl Config {
    pub fn validate(&self, c: &crate::Config) -> Result<()> {
        ensure!(
            !self.brokers.is_empty()
                && !self.topic.is_empty()
                && (1..=i32::MAX as u32).contains(&self.partitions)
                && (1..=86400).contains(&self.delist_window_secs),
            "invalid clearing history"
        );
        for (id, s) in &self.funding {
            ensure!(
                c.contracts.contains_key(id)
                    && (1..=86400).contains(&s.interval_secs)
                    && s.first_ns >= u64::from(s.interval_secs) * SECOND
                    && (1..=100_000).contains(&s.cap_ppm)
                    && s.interest_ppm.unsigned_abs() <= s.cap_ppm as u32,
                "invalid funding schedule"
            );
        }
        Ok(())
    }

    fn fixing(&self, id: u32, cut: Cut, ttl: u64) -> Result<Statement> {
        let secs = if cut.delist {
            self.delist_window_secs
        } else {
            self.funding[&id].interval_secs
        };
        let start = cut.time_ns.saturating_sub(u64::from(secs) * SECOND);
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("group.id", "counter-fixing")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("allow.auto.create.topics", "false")
            .set("auto.offset.reset", "error")
            .create()?;
        let partition = (id % self.partitions) as i32;
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(
            &self.topic,
            partition,
            Offset::Offset((start.saturating_sub(ttl) / 1_000_000) as i64),
        )?;
        let positions = c.offsets_for_times(list, Duration::from_secs(3))?;
        ensure!(
            matches!(positions.elements()[0].offset(),Offset::Offset(v) if v>=0),
            "price history not ready"
        );
        c.assign(&positions)?;
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let mut last: Option<Price> = None;
        let mut sample: Option<Price> = None;
        let mut sum = 0i128;
        let mut count = 0i128;
        while std::time::Instant::now() < deadline {
            let Some(record) = c.poll(Duration::from_millis(250)) else {
                continue;
            };
            let record = record?;
            let p = Price::decode(record.payload().context("empty price")?)?;
            if p.contract_id != id {
                continue;
            }
            ensure!(
                p.epoch > 0 && p.seq > 0 && p.timestamp_ns > 0,
                "invalid price version"
            );
            let prev = record
                .headers()
                .and_then(|h| h.iter().find(|v| v.key == "previous"))
                .and_then(|h| h.value)
                .context("missing price predecessor")?;
            if let Some(old) = last {
                if p.version() <= old.version() {
                    ensure!(
                        p.version() != old.version() || p == old,
                        "conflicting price"
                    );
                    continue;
                }
                ensure!(
                    prev == [old.epoch.to_be_bytes(), old.seq.to_be_bytes()].concat()
                        && (if p.epoch == old.epoch {
                            old.seq.checked_add(1) == Some(p.seq)
                        } else {
                            p.seq == 1
                        })
                        && p.timestamp_ns >= old.timestamp_ns,
                    "price sequence gap"
                );
            } else if p.timestamp_ns >= start {
                ensure!(
                    p.seq == 1 && prev == [0; 16],
                    "missing beginning of price history"
                );
            }
            if p.timestamp_ns >= cut.time_ns {
                let last = sample.context("missing settlement window")?;
                ensure!(
                    count > 0 && cut.time_ns - last.timestamp_ns < ttl,
                    "stale settlement sample"
                );
                let (price, rate_ppm) = if cut.delist {
                    (i64::try_from((sum + count / 2) / count)?, None)
                } else {
                    let cfg = self.funding[&id];
                    let premium = i32::try_from(sum / count)?;
                    let rate = (premium + (cfg.interest_ppm - premium).clamp(-500, 500))
                        .clamp(-cfg.cap_ppm, cfg.cap_ppm);
                    (last.mark_price.context("missing mark")?, Some(rate))
                };
                return Ok(Statement {
                    cut,
                    price,
                    rate_ppm,
                    epoch: last.epoch,
                    price_seq: last.seq,
                });
            }
            if p.timestamp_ns >= start
                && matches!(p.status(), PriceStatus::Degraded | PriceStatus::Live)
                && p.valid_sources >= 2
                && p.index_price.is_some_and(|v| v > 0)
                && (cut.delist
                    || p.status() == PriceStatus::Live && p.mark_price.is_some_and(|v| v > 0))
            {
                let previous = sample.map_or(start, |q| q.timestamp_ns);
                ensure!(
                    p.timestamp_ns - previous < ttl,
                    "incomplete settlement window"
                );
                if cut.delist {
                    sum += i128::from(p.index_price.unwrap());
                } else {
                    let premium = p.premium_ppm.context("missing funding premium")?;
                    ensure!(premium.unsigned_abs() <= 1_000_000, "invalid premium");
                    sum += i128::from(premium);
                }
                count += 1;
                sample = Some(p);
            }
            last = Some(p);
        }
        bail!("waiting for price history")
    }
}

fn progress(g: &Group, id: u32) -> Progress {
    g.sm.inner
        .read()
        .state
        .clearing
        .get(&id)
        .copied()
        .unwrap_or_default()
}

pub(super) fn can_resume(g: &Group, id: u32, time: u64) -> bool {
    let p = progress(g, id);
    if let Some(cut) = p.pending {
        return cut.time_ns != time;
    }
    let markets = g.markets.read();
    let Some(m) = markets.get(&id) else {
        return false;
    };
    p.next(m).is_none_or(|(at, _)| at != time)
        || m.listing.is_some_and(|l| l.confirms(time, now_ns(), g.ttl))
}

fn prepared(groups: &[Arc<Group>], id: u32, cut: Cut) -> bool {
    let mut lots = 0i128;
    for g in groups {
        let inner = g.sm.inner.read();
        let state = &inner.state;
        if state.clearing.get(&id).and_then(|p| p.pending) != Some(cut)
            || inner.batches.iter().any(|k| {
                let b = &state.risk.batches[k];
                b.contract_id == id && matches!(b.phase, Phase::InFlight(_))
            })
        {
            return false;
        }
        lots += state
            .users
            .values()
            .filter_map(|a| a.positions.get(&id))
            .map(|p| i128::from(p.lots))
            .sum::<i128>();
    }
    if lots != 0 {
        tracing::warn!(id,%lots,"waiting for balanced positions");
    }
    lots == 0
}

async fn step(
    cfg: &Arc<Config>,
    groups: &[Arc<Group>],
    g: &Group,
    id: u32,
    admin: &Channel,
) -> Result<()> {
    let current = progress(g, id);
    let Some(cut) = current.pending else {
        let seq = g.sm.inner.read().state.seq(id);
        let needs_fence = {
            let markets = g.markets.read();
            let Some(m) = markets.get(&id) else {
                return Ok(());
            };
            let Some((at, delist)) = current.next(m) else {
                return Ok(());
            };
            let Some(l) = m.listing else { return Ok(()) };
            if l.checked_ns < at
                || now_ns().saturating_sub(l.checked_ns) >= g.ttl
                || l.delisted && l.delisting.is_none()
            {
                return Ok(());
            }
            if delist {
                if !l
                    .delisting
                    .is_some_and(|(time, end)| time == at && seq >= end)
                {
                    return Ok(());
                }
            } else if seq != l.last_seq {
                return Ok(());
            }
            l.timestamp_ns < at
        };
        if needs_fence {
            if g.shard == 0 {
                let mut client = ContractAdminClient::new(admin.clone());
                tokio::time::timeout(
                    Duration::from_secs(5),
                    client.fence_contract(ContractRequest { contract_id: id }),
                )
                .await??;
            }
            return Ok(());
        }
        g.submit(Input::Seal(id))
            .await?
            .map_err(anyhow::Error::msg)?;
        return Ok(());
    };
    let (statement, carry) = if g.shard == 0 {
        if !prepared(groups, id, cut) {
            return Ok(());
        }
        let cfg = cfg.clone();
        let ttl = g.ttl;
        (
            tokio::task::spawn_blocking(move || cfg.fixing(id, cut, ttl)).await??,
            0,
        )
    } else {
        let previous = progress(&groups[usize::from(g.shard) - 1], id);
        let Some(s) = previous.last.filter(|s| s.cut == cut) else {
            return Ok(());
        };
        (s, previous.remainder)
    };
    g.submit(Input::Clear(id, statement, carry))
        .await?
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

pub fn start(cfg: Config, groups: Vec<Arc<Group>>, admin: Vec<Channel>) {
    let admin = Arc::new(admin);
    let ids: Vec<_> = groups[0].markets.read().keys().copied().collect();
    let cfg = Arc::new(cfg);
    let groups = Arc::new(groups);
    for id in ids {
        for g in groups.iter() {
            let g = g.clone();
            let cfg = cfg.clone();
            let groups = groups.clone();
            let admin = admin.clone();
            tokio::spawn(async move {
                for target in admin.iter().cycle() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    if g.raft.as_leader().is_ok()
                        && let Err(e) = step(&cfg, &groups, &g, id, target).await
                    {
                        tracing::warn!(id,shard=g.shard,%e,"settlement pending");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            });
        }
    }
}
