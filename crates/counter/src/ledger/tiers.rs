use super::*;
use counter_margin::{RiskTier, Table, compile_tiers};
use std::collections::BTreeSet;

impl Draft<'_> {
    pub(super) fn table(&self) -> Option<&Table> {
        let base = self.base.risk.table(&self.policy?.rules);
        Some(self.changes.values.risk.table(base))
    }

    pub(super) fn tier_revision(&self, id: u32) -> u64 {
        self.latest(|s| s.risk.tiers.get(&id))
            .map_or(0, |v| v.revision)
    }

    pub(super) fn current_tiers(&self, id: u32) -> Result<()> {
        if let Some(listing) = self.markets.get(&id).and_then(|m| m.listing) {
            ensure!(
                listing.risk_revision <= self.tier_revision(id),
                "risk update pending"
            );
        }
        Ok(())
    }

    pub(super) fn retier(&mut self, id: u32, revision: u64, input: &[RiskTier]) -> Result<()> {
        ensure!(revision > self.tier_revision(id), "stale risk revision");
        let old = self
            .table()
            .and_then(|r| r.get(&id))
            .context("risk not configured")?;
        let prior = DEFAULT_LEVERAGE.min(old.tiers[0].max_leverage);
        let tiers = compile_tiers(input)?;
        let default = DEFAULT_LEVERAGE.min(tiers[0].max_leverage);
        let changed = &mut self.changes.values.risk;
        changed.effective.take();
        changed.tiers.insert(id, risk::Schedule { revision, tiers });
        let users = self
            .base
            .users
            .iter()
            .chain(&self.changes.values.users)
            .filter(|(user, a)| {
                **user < control::SYSTEM
                    && (a.positions.get(&id).is_some_and(|p| p.lots != 0)
                        || a.orders.values().any(|o| o.contract_id == id)
                        || a.risk.leverage.contains_key(&id))
            })
            .map(|(&user, _)| user)
            .collect::<BTreeSet<_>>();
        for user in users {
            let mut a = self.user(user);
            if prior != default
                && (a.positions.get(&id).is_some_and(|p| p.lots != 0)
                    || a.orders.values().any(|o| o.contract_id == id))
            {
                a.risk.leverage.entry(id).or_insert(prior);
            }
            let mut orders: Vec<_> = a
                .openings(None)
                .filter(|o| o.contract_id == id)
                .map(|o| o.order_id)
                .collect();
            if !orders.is_empty() && !matches!(self.check_resting(&a, id), Ok(true)) {
                orders.retain(|key| !a.orders[key].pending.as_ref().is_some_and(Pending::cancel));
                let retain = orders.partition_point(|last| {
                    let mut kept = a.clone();
                    kept.orders.retain(|key, o| {
                        o.contract_id != id
                            || o.reduce_only
                            || (key <= last && !o.pending.as_ref().is_some_and(Pending::cancel))
                    });
                    matches!(self.check_resting(&kept, id), Ok(true))
                });
                self.cancel_orders(user, &mut a, orders.split_off(retain), UNSAFE_BEFORE_SEND)?;
            }
            let leverage = a.leverage(id, self.table());
            let notice = self.risk_notice(user, a, "risk_tiers", id);
            notice.risk_revision = Some(revision);
            notice.leverage = Some(leverage);
        }
        Ok(())
    }

    fn check_resting(&mut self, a: &Account, id: u32) -> Result<bool> {
        let price = self.live_price(id)?;
        if !self.within_limit(a, id, price, None)? {
            return Ok(false);
        }
        let Some(marks) = self.opening_marks(a, a.scope(id), None)? else {
            return Ok(false);
        };
        self.changes.values.prices.extend(marks);
        Ok(true)
    }
}
