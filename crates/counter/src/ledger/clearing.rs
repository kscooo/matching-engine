use super::control::SYSTEM;
use super::risk::Phase;
use super::*;

pub const SECOND: u64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub first_ns: u64,
    pub interval_secs: u32,
    pub interest_ppm: i32,
    pub cap_ppm: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub time_ns: u64,
    pub seq: u64,
    pub delist: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Statement {
    pub cut: Cut,
    pub price: i64,
    pub rate_ppm: Option<i32>,
    pub epoch: u64,
    pub price_seq: u64,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Progress {
    pub pending: Option<Cut>,
    pub last: Option<Statement>,
    pub remainder: i64,
}

impl Listing {
    pub(crate) fn confirms(&self, at: u64, now: u64, ttl: u64) -> bool {
        self.checked_ns >= at
            && self.timestamp_ns >= at
            && now.saturating_sub(self.checked_ns) < ttl
            && (!self.delisted || self.delisting.is_some())
    }
}

impl Progress {
    pub fn next(&self, market: &Market) -> Option<(u64, bool)> {
        if !market.clearing || self.last.is_some_and(|s| s.cut.delist) {
            return None;
        }
        if let Some(c) = self.pending {
            return Some((c.time_ns, c.delist));
        }
        let funding = market.funding.map(|s| {
            self.last.map_or(s.first_ns, |prev| {
                prev.cut
                    .time_ns
                    .saturating_add(u64::from(s.interval_secs) * SECOND)
            })
        });
        let close = market
            .listing
            .and_then(|l| l.delisting.map(|d| d.0).or(l.close_at_ns));
        match (funding, close) {
            (Some(t), _) if close.is_none_or(|end| t < end) => Some((t, false)),
            (_, Some(t)) => Some((t, true)),
            _ => None,
        }
    }
}

impl Draft<'_> {
    pub(super) fn progress(&self, id: u32) -> Progress {
        self.latest(|s| s.clearing.get(&id))
            .copied()
            .unwrap_or_default()
    }

    pub(super) fn due(&self, id: u32) -> bool {
        self.markets.get(&id).is_some_and(|m| {
            let p = self.progress(id);
            p.pending.is_some()
                || p.last.is_some_and(|s| s.cut.delist)
                || p.next(m).is_some_and(|(t, _)| self.now >= t)
        })
    }

    pub(super) fn before_report(&mut self, event: MatchEvent) -> Result<Option<Output>> {
        let id = event.contract_id;
        let Some(m) = self.markets.get(&id).filter(|m| m.clearing) else {
            return Ok(None);
        };
        let p = self.progress(id);
        if let Some(cut) = p.pending.or_else(|| p.last.map(|s| s.cut)) {
            if cut.delist {
                ensure!(
                    matches!(event.kind, OrderRejected { .. }),
                    "execution after delisting"
                );
                return Ok(None);
            }
            ensure!(
                event.timestamp_ns >= cut.time_ns,
                "report predates funding boundary"
            );
        }
        if let Some((at, delist)) = p.next(m)
            && event.timestamp_ns >= at
        {
            if !delist {
                return self.seal(id, Some(event)).map(Some);
            }
            if m.listing.is_none_or(|l| l.checked_ns < at) {
                return Ok(Some(Output::Wait(id, at)));
            }
        }
        Ok(None)
    }

    pub(super) fn seal(&mut self, id: u32, after: Option<MatchEvent>) -> Result<Output> {
        let mut p = self.progress(id);
        let m = self.markets.get(&id).context("unknown contract")?;
        let (time_ns, delist) = p.next(m).context("no scheduled settlement")?;
        let wait = Output::Wait(id, time_ns);
        if p.pending.is_some() {
            return Ok(wait);
        }
        let Some(l) = m
            .listing
            .filter(|l| l.confirms(time_ns, self.now, self.ttl))
        else {
            return Ok(wait);
        };
        let mut seq = self.cursor(id).map_or(0, |e| e.seq);
        if delist {
            let (at, final_seq) = l.delisting.context("not yet delisted")?;
            ensure!(
                at == time_ns && seq >= final_seq,
                "waiting for final reports"
            );
            seq = final_seq;
        } else if let Some(e) = after {
            ensure!(
                seq.checked_add(1) == Some(e.seq) && e.timestamp_ns >= time_ns,
                "invalid funding boundary"
            );
        } else {
            ensure!(seq == l.last_seq, "waiting for pre-funding reports");
        }
        ensure!(
            delist || self.cursor(id).is_none_or(|e| e.timestamp_ns < time_ns),
            "funding period already crossed"
        );
        p.pending = Some(Cut {
            time_ns,
            seq,
            delist,
        });
        self.changes.values.clearing.insert(id, p);
        Ok(wait)
    }

    fn retire(&mut self, user: u64, id: u32) -> Result<()> {
        let orders: Vec<_> = self
            .user(user)
            .orders
            .values()
            .filter(|o| o.contract_id == id)
            .map(|o| o.order_id)
            .collect();
        for oid in orders {
            let mut a = self.user(user);
            let o = a.orders.remove(&oid).context("missing order")?;
            let pending = o.pending.as_ref().context("unconfirmed resting order")?;
            ensure!(
                matches!(pending.command, PlaceLimit { .. } | PlaceMarket { .. }) && o.filled == 0,
                "missing final cancellation"
            );
            let key = (user, pending.client_id);
            let mut receipt = self.receipt(key).context("no delivery record")?;
            receipt.uncertain = false;
            receipt.delivery = Delivery::Held(DELISTED_BEFORE_SEND);
            self.changes.values.receipts.insert(key, receipt);
            self.finish(user, a, o, None, Some(End::NotSent(DELISTED_BEFORE_SEND)))?;
        }
        Ok(())
    }

    pub(super) fn clear(&mut self, id: u32, s: Statement, mut carry: i64) -> Result<Output> {
        let p = self.progress(id);
        if p.last == Some(s) {
            return Ok(Output::Done);
        }
        let cut = s.cut;
        let seq = self.cursor(id).map_or(0, |e| e.seq);
        ensure!(
            p.pending == Some(cut) && (seq == cut.seq || cut.delist && seq > cut.seq),
            "wrong settlement boundary"
        );
        let m = &self.markets[&id];
        ensure!(
            s.epoch > 0 && s.price_seq > 0 && (1..=counter_margin::MAX_PRICE).contains(&s.price),
            "invalid fixing"
        );
        ensure!(
            match s.rate_ppm {
                Some(rate) =>
                    !cut.delist
                        && m.funding
                            .is_some_and(|cfg| rate.unsigned_abs() <= cfg.cap_ppm as u32),
                None => cut.delist,
            },
            "wrong settlement type"
        );
        let affected = |a: &Account| {
            a.positions.get(&id).is_some_and(|v| v.lots != 0)
                || cut.delist
                    && (a.orders.values().any(|o| o.contract_id == id)
                        || a.risk.isolated.contains(&id)
                        || a.locks.contains_key(&id))
        };
        let users: std::collections::BTreeSet<_> = self
            .base
            .users
            .iter()
            .chain(&self.changes.values.users)
            .filter_map(|(&u, a)| affected(a).then_some(u))
            .collect();
        let mut insurance = 0i128;
        for user in users {
            if cut.delist {
                self.retire(user, id)?;
            }
            let mut a = self.user(user);
            let lots = a.positions.get(&id).map_or(0, |v| v.lots);
            let system = user >= SYSTEM;
            if let Some(rate) = s.rate_ppm {
                if lots == 0 {
                    continue;
                }
                let unit = i128::from(s.price) * i128::from(rate);
                let exact = i128::from(carry) - unit * i128::from(lots);
                let amount = i64::try_from((exact + 500).div_euclid(1000))?;
                carry = i64::try_from(exact - i128::from(amount) * 1000)?;
                a.funding = add(a.funding, amount)?;
                if system {
                    insurance += i128::from(amount);
                } else if a.scope(id) != 0 {
                    let position = a.positions.get_mut(&id).unwrap();
                    position.margin = add(position.margin, amount)?;
                } else {
                    a.available = add(a.available, amount)?;
                }
                let notice = self.risk_notice(user, a, "funding", id);
                notice.funding_delta = Some(amount);
                notice.rate_ppm = Some(rate);
                notice.time_ns = Some(cut.time_ns);
                notice.price = Some(s.price);
            } else {
                let isolated = a.risk.isolated.remove(&id);
                a.locks.remove(&id);
                let last_cross = !isolated
                    && !a
                        .positions
                        .iter()
                        .any(|(&c, v)| c != id && v.lots != 0 && a.scope(c) == 0)
                    && !a.orders.values().any(|o| a.scope(o.contract_id) == 0);
                if last_cross {
                    a.locks.remove(&0);
                }
                if lots == 0 {
                    self.risk_notice(user, a, "delist", id).time_ns = Some(cut.time_ns);
                    continue;
                }
                let before = a.available;
                let pnl = a.close_at(id, lots.unsigned_abs(), s.price)?;
                let mut cover = None;
                if system {
                    insurance += i128::from(pnl);
                    a.available = before;
                } else if self.policy.is_some() && (isolated || last_cross) {
                    let floor = if isolated { before } else { 0 };
                    if a.available < floor {
                        let gap = floor
                            .checked_sub(a.available)
                            .context("insurance gap overflow")?;
                        insurance -= i128::from(gap);
                        cover = Some(gap);
                        a.available = floor;
                    }
                }
                let n = self.risk_notice(user, a, "delist", id);
                n.insurance = cover;
                n.time_ns = Some(cut.time_ns);
                n.side = Some(if lots > 0 { Side::Ask } else { Side::Bid });
                n.qty = Some(lots.unsigned_abs());
                n.price = Some(s.price);
                n.pnl = Some(pnl);
                n.adl = Some(0);
            }
        }
        ensure!(
            self.shard + 1 < self.shards || carry == 0,
            "unbalanced funding"
        );
        if insurance != 0 {
            self.settle_fund(self.fund()?, insurance.try_into()?)?;
        }
        if cut.delist {
            let batches: Vec<_> = self.base.risk.batches.keys().copied().collect();
            for key in batches {
                let mut b = self.latest(|s| s.risk.batches.get(&key)).unwrap().clone();
                if b.contract_id == id && b.phase != Phase::Done {
                    ensure!(
                        matches!(b.phase, Phase::Ready | Phase::Adl),
                        "unsettled system order"
                    );
                    b.phase = Phase::Done;
                    self.changes.values.risk.batches.insert(key, b);
                }
            }
        }
        self.changes.values.clearing.insert(
            id,
            Progress {
                pending: None,
                last: Some(s),
                remainder: carry,
            },
        );
        Ok(Output::Done)
    }
}
