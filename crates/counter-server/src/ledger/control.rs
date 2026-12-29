use super::*;
use counter_margin::{Rules, pnl};

pub const SYSTEM: u64 = 1 << 62;
pub const INTERNAL: u64 = 1 << 63;

pub fn system_user(shard: Shard, shards: Shard, sub: u64) -> Result<u64> {
    ensure!(shard < shards && sub < (1 << 46), "system account range");
    let count = u64::from(shards);
    Ok((SYSTEM.div_ceil(count) + sub) * count + u64::from(shard))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Lock {
    pub round: u64,
    pub step: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Review {
    pub key: u64,
    pub user_id: u64,
    pub replica: u64,
    pub term: u64,
    pub applied: u64,
    pub version: u64,
    pub params: u32,
    pub scope: u32,
    pub round: u64,
    pub step: u32,
    pub marks: BTreeMap<u32, (u64, u64)>,
    pub freeze: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Reviewed {
    pub request: Review,
    pub log_index: u64,
    pub equity: i64,
    pub maintenance: i64,
    pub exit_fee: i64,
    pub order_hold: i64,
    pub used: BTreeMap<u32, Price>,
    pub tiers: BTreeMap<u32, usize>,
    pub pending: Vec<u64>,
}

impl Account {
    pub fn locked(&self, contract: u32) -> bool {
        self.locks.contains_key(&0) || self.locks.contains_key(&contract)
    }

    pub fn reducible(&self, contract: u32) -> u64 {
        let held: u64 = self
            .orders
            .values()
            .filter(|o| o.contract_id == contract && o.reduce_only)
            .map(Order::exposure)
            .sum();
        self.positions
            .get(&contract)
            .map_or(0, |p| p.lots.unsigned_abs().saturating_sub(held))
    }
}

impl Draft<'_> {
    pub(super) fn credit_fee(&mut self, amount: i64) -> Result<()> {
        let user = system_user(self.shard, self.shards, 0)?;
        let mut fees = self.user(user);
        fees.available = add(fees.available, amount)?;
        fees.version += 1;
        fees.last_log = self.index;
        self.changes.values.users.insert(user, fees);
        Ok(())
    }

    pub(super) fn cancel_locked(&mut self, user: u64, a: &mut Account) -> Result<()> {
        if a.locks.is_empty() {
            return Ok(());
        }
        let orders: Vec<_> = a
            .orders
            .values()
            .filter(|o| {
                !o.forced
                    && a.locked(o.contract_id)
                    && o.pending.as_ref().is_none_or(Pending::amend)
            })
            .map(|o| o.order_id)
            .collect();
        for order_id in orders {
            let order = a.orders.get_mut(&order_id).unwrap();
            order.retiring = order.pending.take();
            self.changes.values.serial += 1;
            ensure!(
                self.changes.values.serial < (1 << 48),
                "internal ids exhausted"
            );
            let client_id = INTERNAL | self.changes.values.serial;
            let command = MatchCommand::CancelOrder {
                order_id,
                user_id: user,
            };
            let hash = Sha256::digest(rmp_serde::to_vec(&command)?).into();
            let receipt = Receipt::queued(hash, Some(order_id), self.index);
            self.changes
                .values
                .receipts
                .insert((user, client_id), receipt);
            order.pending = Some(Pending {
                client_id,
                command,
                terms: None,
            });
        }
        Ok(())
    }

    pub(super) fn review(&mut self, r: Review) -> Result<Output> {
        if let Some(old) = self.latest(|s| s.reviews.get(&r.key)) {
            ensure!(old.request == r, "review conflict");
            return Ok(Output::Reviewed(old.clone()));
        }
        let user = r.user_id;
        ensure!(
            r.key != 0
                && r.round != 0
                && user > 0
                && user < SYSTEM
                && user % u64::from(self.shards) == u64::from(self.shard),
            "invalid review"
        );
        let mut a = self.user(user);
        ensure!(
            r.params == RISK_VERSION
                && self.term == r.term
                && a.version == r.version
                && r.applied >= a.last_log
                && r.applied < self.index,
            "stale review"
        );
        let contains = |id| r.scope == 0 || r.scope == id;
        let mut equity = if r.scope == 0 {
            add(a.available, a.frozen)?
        } else {
            0
        };
        let (mut maintenance, mut exit_fee, mut order_hold) = (0, 0, 0);
        let rules = Rules::default();
        let mut used = BTreeMap::new();
        let mut tiers = BTreeMap::new();
        for (&id, p) in &a.positions {
            if p.lots == 0 || !contains(id) {
                continue;
            }
            let price = self.live_price(id)?;
            let mark = price.mark_price.context("no mark")?;
            let (epoch, seq) = r.marks.get(&id).copied().context("missing price version")?;
            ensure!(
                price.epoch == epoch && seq > 0 && price.seq >= seq,
                "stale mark"
            );
            let n = notional(mark, p.lots.unsigned_abs())?;
            equity = add(add(equity, p.margin)?, pnl(p.cost, p.lots, mark)?)?;
            maintenance = add(maintenance, rules.maintenance(n)?)?;
            exit_fee = add(exit_fee, charge(n, rules.taker_bps))?;
            tiers.insert(id, rules.tier(n)?.0);
            used.insert(id, price);
        }
        ensure!(r.marks.len() == used.len(), "unrelated marks");
        let mut pending = vec![];
        for o in a.orders.values().filter(|o| contains(o.contract_id)) {
            pending.push(o.order_id);
            if !o.reduce_only {
                order_hold = add(order_hold, o.frozen)?;
            }
        }
        let required = add(add(maintenance, exit_fee)?, order_hold)?;
        if r.freeze {
            ensure!(
                !used.is_empty() && equity <= required && r.step == 0,
                "freeze not justified"
            );
            ensure!(
                !a.locked(r.scope) && (r.scope != 0 || a.locks.is_empty()),
                "already locked"
            );
            a.locks.insert(
                r.scope,
                Lock {
                    round: r.round,
                    step: r.step,
                },
            );
            self.cancel_locked(user, &mut a)?;
        } else {
            let previous = a.locks.get(&r.scope).context("not locked")?;
            ensure!(
                previous.round == r.round && previous.step.checked_add(1) == Some(r.step),
                "stale round"
            );
            ensure!(
                pending.is_empty() && (used.is_empty() || equity > required),
                "not safe to release"
            );
            a.locks.remove(&r.scope);
        }
        self.changes.values.prices.extend(used.clone());
        self.publish(user, a, None, None, None);
        let notice = self.changes.notices.last_mut().unwrap();
        notice.event = Some(if r.freeze { "freeze" } else { "release" }.into());
        notice.contract_id = (r.scope != 0).then_some(r.scope);
        let reviewed = Reviewed {
            request: r,
            log_index: self.index,
            equity,
            maintenance,
            exit_fee,
            order_hold,
            used,
            tiers,
            pending,
        };
        self.changes
            .values
            .reviews
            .insert(reviewed.request.key, reviewed.clone());
        Ok(Output::Reviewed(reviewed))
    }
}
