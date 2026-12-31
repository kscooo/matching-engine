use std::collections::BTreeSet;

use adl_service::{Candidate, Lamps};
use risk_engine::{
    Close, Decision, Leg, Mark, Marks, Proposal, Round, Table, View, amount, charge,
};

use super::control::{INTERNAL, SYSTEM, system_user};
use super::*;
pub use crate::adl::{Ack, Task};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub version: u32,
    pub rules: Table,
    pub fund: i64,
    pub red_line: i64,
    pub band_bps: u32,
    pub adl: BTreeMap<u32, String>,
    pub token: String,
    pub queue: crate::adl::Queue,
    pub lease_ms: u64,
}

impl Policy {
    pub fn validate(&self, config: &crate::Config) -> Result<()> {
        ensure!(
            !self.queue.topic.is_empty()
                && self.version > 0
                && !self.token.is_empty()
                && self.rules.keys().eq(config.contracts.keys())
                && self.rules.keys().eq(self.adl.keys()),
            "risk configuration"
        );
        ensure!(
            (100..=10000).contains(&self.lease_ms)
                && (1..=10000).contains(&self.band_bps)
                && self.red_line >= 0
                && self.fund >= 0
                && self.fund <= i64::MAX / 4,
            "risk limits"
        );
        ensure!(
            config.peers.len() > config.voters.len(),
            "missing risk learner"
        );
        for (&id, r) in &self.rules {
            ensure!(id != 0 && config.contracts[&id] >= r.tick, "risk market");
            r.validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Lease {
    pub replica: u64,
    pub generation: u64,
    pub term: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Condition {
    pub contract_id: u32,
    pub above: bool,
    pub trigger: i64,
    pub limit: i64,
    pub qty: u64,
}

impl Condition {
    pub fn triggered(&self, mark: i64) -> bool {
        if self.above {
            mark >= self.trigger
        } else {
            mark <= self.trigger
        }
    }
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Controls {
    pub isolated: BTreeSet<u32>,
    pub conditions: BTreeMap<u64, Condition>,
    pub warnings: BTreeSet<u32>,
    pub adl: BTreeMap<u32, u8>,
    #[serde(default)]
    pub leverage: BTreeMap<u32, u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Phase {
    Ready,
    Book { order: u64, per_lot: i64 },
    Adl,
    InFlight(Task),
    Done,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Batch {
    pub id: u64,
    pub round: u64,
    pub debtor: u64,
    pub system: u64,
    pub contract_id: u32,
    pub price: i64,
    pub band: u32,
    pub phase: Phase,
    pub exclude: Vec<(Shard, u64, u64)>,
    pub mark: Option<i64>,
}

impl Batch {
    pub fn task_id(&self, shard: Shard) -> String {
        format!("{shard}-{}-{}", self.id, self.exclude.len() + 1)
    }
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Results {
    pub lease: Option<Lease>,
    pub decisions: BTreeMap<u64, Proposal>,
    pub batches: BTreeMap<u64, Batch>,
    pub received: BTreeMap<String, Ack>,
    pub confirmed: BTreeMap<String, Ack>,
    #[serde(default)]
    pub deficit: Option<i64>,
    #[serde(default)]
    pub tiers: BTreeMap<u32, Schedule>,
    #[serde(skip)]
    pub(crate) effective: std::sync::OnceLock<std::sync::Arc<Table>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    pub revision: u64,
    pub tiers: Vec<counter_margin::Tier>,
}

impl Results {
    pub fn table<'a>(&'a self, base: &'a Table) -> &'a Table {
        self.override_table(base).map_or(base, |v| v.as_ref())
    }

    pub fn override_table(&self, base: &Table) -> Option<&std::sync::Arc<Table>> {
        if self.tiers.is_empty() {
            return None;
        }
        Some(self.effective.get_or_init(|| {
            let mut table = base.clone();
            for (id, change) in &self.tiers {
                let rules = table.get_mut(id).unwrap();
                rules.tiers.clone_from(&change.tiers);
                rules.fixed_mm = None;
            }
            std::sync::Arc::new(table)
        }))
    }

    pub fn apply(&mut self, d: Self) {
        if !d.tiers.is_empty() {
            self.effective.take();
            self.tiers.extend(d.tiers);
        }
        self.lease = d.lease.or(self.lease);
        self.decisions.extend(d.decisions);
        self.batches.extend(d.batches);
        self.received.extend(d.received);
        self.confirmed.extend(d.confirmed);
        self.deficit = d.deficit.or(self.deficit);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    Activate {
        replica: u64,
        applied: u64,
        term: u64,
    },
    Propose(Lease, Proposal),
    Indicators(Lease, u32, Lamps),
    Book(u64),
    Assign(u64, Candidate),
    Execute(Task),
    Confirm(Ack),
    Trigger(u64, u64, Price),
}

fn scope(isolated: &BTreeSet<u32>, id: u32) -> u32 {
    if isolated.contains(&id) { id } else { 0 }
}

impl Controls {
    pub(super) fn prune(
        &mut self,
        positions: &BTreeMap<u32, Position>,
        contract: Option<u32>,
    ) -> Option<u8> {
        if self.conditions.is_empty() && self.warnings.is_empty() && self.adl.is_empty() {
            return None;
        }
        let live = |id: &u32| positions.get(id).is_some_and(|p| p.lots != 0);
        self.conditions.retain(|_, c| live(&c.contract_id));
        let clear = contract.is_some_and(|id| self.adl.contains_key(&id) && !live(&id));
        self.adl.retain(|id, _| live(id));
        let isolated = &self.isolated;
        self.warnings.retain(|warning| {
            positions
                .iter()
                .any(|(id, p)| p.lots != 0 && scope(isolated, *id) == *warning)
        });
        clear.then_some(0)
    }
}

impl Account {
    pub fn scope(&self, id: u32) -> u32 {
        scope(&self.risk.isolated, id)
    }

    pub fn views(&self, user_id: u64) -> Vec<View> {
        if user_id >= SYSTEM {
            return vec![];
        }
        let mut views = BTreeMap::new();
        let view = |scope| View {
            user_id,
            scope,
            version: self.version,
            cash: if scope == 0 { self.available } else { 0 },
            round: self.locks.get(&scope).cloned(),
            warned: self.risk.warnings.contains(&scope),
            ..View::default()
        };
        for &scope in self.locks.keys() {
            views.insert(scope, view(scope));
        }
        for (&id, p) in self.positions.iter().filter(|(_, p)| p.lots != 0) {
            let scope = self.scope(id);
            let v = views.entry(scope).or_insert_with(|| view(scope));
            v.legs.push(Leg {
                contract_id: id,
                lots: p.lots,
                cost: p.cost,
                margin: p.margin,
                reducible: self.reducible(id),
            });
        }
        for o in self.orders.values() {
            if let Some(v) = views.get_mut(&self.scope(o.contract_id)) {
                v.pending = true;
                if v.scope == 0 {
                    v.cash += o.frozen;
                    if !o.reduce_only {
                        v.order_risk += o.frozen;
                    }
                }
            }
        }
        views.into_values().collect()
    }

    pub(super) fn margin(&mut self, id: u32, delta: i64) -> Result<()> {
        ensure!(
            self.scope(id) != 0 && delta != 0 && delta != i64::MIN,
            "not isolated"
        );
        ensure!(delta > 0 || !self.locked(id), "scope frozen");
        ensure!(delta <= 0 || !self.locked(0), "pool frozen");
        let p = self.positions.get_mut(&id).context("no position")?;
        ensure!(p.lots != 0, "no position");
        p.margin = add(p.margin, delta)?;
        self.available = add(self.available, -delta)?;
        ensure!(self.available >= 0 && p.margin > 0, "insufficient margin");
        Ok(())
    }

    pub(super) fn mode(&mut self, id: u32, isolated: bool) -> Result<()> {
        ensure!(
            !self.locked(0) && !self.locked(id) && id != 0,
            "scope frozen"
        );
        ensure!(
            self.positions.get(&id).is_none_or(|p| p.lots == 0)
                && self.orders.values().all(|o| o.contract_id != id),
            "position active"
        );
        if isolated {
            self.risk.isolated.insert(id);
        } else {
            self.risk.isolated.remove(&id);
        }
        Ok(())
    }
}

pub fn live(markets: &Markets, now: u64, ttl: u64) -> Marks {
    markets
        .iter()
        .filter_map(|(&id, m)| {
            let p = m.price?;
            let value = p.risk_mark(now, std::time::Duration::from_nanos(ttl))?;
            (p.contract_id == id
                && value <= risk_engine::MAX_PRICE
                && m.listing.is_none_or(|l| value <= l.ceiling))
            .then_some((
                id,
                Mark {
                    value,
                    timestamp_ns: p.timestamp_ns,
                    epoch: p.epoch,
                    seq: p.seq,
                },
            ))
        })
        .collect()
}

fn closing_side(lots: i64) -> Side {
    if lots > 0 { Side::Ask } else { Side::Bid }
}

impl Draft<'_> {
    pub(super) fn owns(&self, user: u64, shard: Shard) -> bool {
        (1..SYSTEM).contains(&user) && user % u64::from(self.shards) == u64::from(shard)
    }

    fn next_id(&mut self) -> Result<u64> {
        self.changes.values.serial += 1;
        ensure!(self.changes.values.serial < 1 << 46, "risk serial overflow");
        Ok(self.changes.values.serial)
    }

    pub(super) fn queued(
        &mut self,
        user_id: u64,
        order_id: u64,
        command: MatchCommand,
    ) -> Result<Pending> {
        let pending = Pending {
            client_id: INTERNAL | self.next_id()?,
            command,
            terms: None,
        };
        self.record_internal(user_id, order_id, &pending)?;
        Ok(pending)
    }

    fn record_internal(&mut self, user_id: u64, order_id: u64, pending: &Pending) -> Result<()> {
        let hash = Sha256::digest(rmp_serde::to_vec(&pending.command)?).into();
        self.changes.values.receipts.insert(
            (user_id, pending.client_id),
            Receipt::queued(hash, Some(order_id), self.index),
        );
        Ok(())
    }

    fn ioc(&mut self, user_id: u64, a: &mut Account, close: &Close) -> Result<Option<u64>> {
        let id = close.contract_id;
        let p = a.positions.get(&id).context("missing position")?;
        let qty = close.lots.unsigned_abs();
        ensure!(
            p.lots.signum() == close.lots.signum() && qty > 0 && qty <= a.reducible(id),
            "not reducible"
        );
        let terms = self.market_terms(id)?;
        let r = &self.policy.unwrap().rules[&id];
        let ceiling = terms.listing.ceiling / r.tick * r.tick;
        let limit = if close.lots < 0 {
            close.price.min(ceiling)
        } else {
            close.price
        };
        self.precision(id, limit, qty, ceiling)?;
        let order_id = (u64::from(self.shard) << 48) | self.next_id()?;
        let action = Action::Place {
            contract_id: id,
            side: closing_side(close.lots),
            price: limit,
            qty,
            kind: Kind::Limit(TimeInForce::Ioc),
            reduce_only: true,
        };
        let client_id = INTERNAL | self.next_id()?;
        let mut order = self.build_order(user_id, order_id, client_id, action, terms)?;
        if user_id < SYSTEM && !a.locked(id) {
            let leverage = a.leverage(id, self.table());
            let hold = order.reserve(a, limit, qty, leverage)?;
            a.set_hold(&mut order, hold)?;
            if a.validate(&order, leverage).is_err() {
                a.set_hold(&mut order, 0)?;
                return Ok(None);
            }
        }
        self.changes.values.prices.insert(id, order.terms.price);
        self.record_internal(
            user_id,
            order_id,
            order.pending.as_ref().context("missing IOC")?,
        )?;
        a.orders.insert(order_id, order);
        Ok(Some(order_id))
    }

    pub(super) fn risk_notice(
        &mut self,
        user_id: u64,
        account: Account,
        event: &str,
        id: u32,
    ) -> &mut Notice {
        let position = account.positions.get(&id).cloned();
        let n = self.publish(user_id, account, None, None, None);
        n.event = Some(event.into());
        n.contract_id = (id != 0).then_some(id);
        n.position = position;
        n
    }

    fn transfer_notice(&mut self, user: u64, a: Account, event: &str, c: &Close, pnl: i64) {
        let n = self.risk_notice(user, a, event, c.contract_id);
        n.side = Some(closing_side(c.lots));
        n.price = Some(c.price);
        n.qty = Some(c.lots.unsigned_abs());
        n.pnl = Some(pnl);
        if n.position.as_ref().is_some_and(|p| p.lots == 0) {
            n.adl = Some(0);
        }
    }

    fn verify_mark(&mut self, id: u32, m: &mut Mark) -> Result<()> {
        let p = self.market_terms(id)?.price;
        ensure!(
            p.mark_price == Some(m.value)
                && p.epoch == m.epoch
                && p.seq >= m.seq
                && p.timestamp_ns >= m.timestamp_ns
                && self.now - m.timestamp_ns <= self.ttl,
            "stale mark"
        );
        m.seq = p.seq;
        m.timestamp_ns = p.timestamp_ns;
        self.changes.values.prices.insert(id, p);
        Ok(())
    }

    fn propose(&mut self, mut p: Proposal) -> Result<()> {
        let rule = self.policy.context("risk disabled")?;
        let user_id = p.user_id;
        ensure!(self.owns(user_id, self.shard), "wrong shard");
        let mut a = self.user(user_id);
        let v = a
            .views(user_id)
            .into_iter()
            .find(|v| v.scope == p.scope)
            .context("stale scope")?;
        ensure!(
            v.version == p.version && p.params == rule.version,
            "stale parameters or account"
        );
        for (&id, mark) in &mut p.marks {
            self.current_tiers(id)?;
            self.verify_mark(id, mark)?;
        }
        let current = v
            .solve(self.table().unwrap(), rule.version, &p.marks)?
            .context("no longer actionable")?;
        ensure!(current == p, "stale price, step or decision");
        self.changes.values.risk.decisions.insert(user_id, current);
        let label = match p.action {
            Decision::Warn(true) => {
                a.risk.warnings.insert(p.scope);
                "margin_warning"
            }
            Decision::Warn(false) => {
                a.risk.warnings.remove(&p.scope);
                "margin_safe"
            }
            Decision::Freeze => {
                let id = self.next_id()?;
                a.locks.insert(
                    p.scope,
                    Round {
                        round: id,
                        ..Default::default()
                    },
                );
                let isolated = &a.risk.isolated;
                a.risk
                    .conditions
                    .retain(|_, c| scope(isolated, c.contract_id) != p.scope);
                a.risk.warnings.remove(&p.scope);
                self.cancel_locked(user_id, &mut a)?;
                "freeze"
            }
            Decision::Release => {
                a.locks.remove(&p.scope);
                "release"
            }
            Decision::Reduce(c) => {
                let id = self
                    .ioc(user_id, &mut a, &c)?
                    .context("unsafe liquidation")?;
                let round = a.locks.get_mut(&p.scope).unwrap();
                round.ioc = Some(id);
                round.step += 1;
                "liquidation_ioc"
            }
            Decision::Takeover(legs) => {
                let before = a.available;
                let mut transfers = vec![];
                for c in legs {
                    let qty = c.lots.unsigned_abs();
                    let pnl = a.close_at(c.contract_id, qty, c.price)?;
                    let id = self.next_id()?;
                    let system = system_user(self.shard, self.shards, id)?;
                    let mut sub = Account::default();
                    sub.positions.insert(
                        c.contract_id,
                        Position {
                            lots: c.lots,
                            cost: amount(c.price, qty)?,
                            margin: 0,
                        },
                    );
                    self.risk_notice(system, sub, "acquired", c.contract_id);
                    self.changes.values.risk.batches.insert(
                        id,
                        Batch {
                            id,
                            round: p.round,
                            debtor: user_id,
                            system,
                            contract_id: c.contract_id,
                            price: c.price,
                            band: rule.band_bps,
                            phase: Phase::Ready,
                            exclude: vec![],
                            mark: None,
                        },
                    );
                    transfers.push((c, pnl));
                }
                ensure!(
                    a.available >= if p.scope == 0 { 0 } else { before },
                    "bankruptcy outside price domain"
                );
                a.locks.remove(&p.scope);
                for (c, pnl) in transfers {
                    self.transfer_notice(user_id, a.clone(), "takeover", &c, pnl);
                    a.version += 1;
                }
                return Ok(());
            }
        };
        self.risk_notice(user_id, a, label, p.scope);
        Ok(())
    }
    pub(super) fn fund(&self) -> Result<Account> {
        let mut a = self.user(system_user(self.shard, self.shards, 1)?);
        if a.version == 0 {
            a.available = self.policy.unwrap().fund;
        }
        Ok(a)
    }

    fn save_fund(&mut self, a: Account) -> Result<()> {
        ensure!(a.available >= 0, "insurance overdraft");
        self.settle_fund(a, 0)
    }

    pub(super) fn settle_fund(&mut self, mut a: Account, change: i64) -> Result<()> {
        ensure!(a.frozen >= 0, "insurance reservation overdraft");
        let debt = self
            .latest(|s| s.risk.deficit.as_ref())
            .copied()
            .unwrap_or_default();
        let net = add(add(a.available, change)?, -debt)?;
        if debt > 0 || net < 0 {
            self.changes.values.risk.deficit = Some(
                net.min(0)
                    .checked_neg()
                    .context("insurance deficit overflow")?,
            );
        }
        a.available = net.max(0);
        a.version += 1;
        a.last_log = self.index;
        self.changes
            .values
            .users
            .insert(system_user(self.shard, self.shards, 1)?, a);
        Ok(())
    }

    fn batch(&self, id: u64) -> Result<Batch> {
        self.latest(|s| s.risk.batches.get(&id))
            .cloned()
            .context("unknown batch")
    }

    fn book(&mut self, id: u64) -> Result<()> {
        let mut b = self.batch(id)?;
        ensure!(b.phase == Phase::Ready, "exposure occupied");
        let mut a = self.user(b.system);
        let p = &a.positions[&b.contract_id];
        let terms = self.market_terms(b.contract_id)?;
        let cfg = self.policy.unwrap();
        let r = &cfg.rules[&b.contract_id];
        let tick = r.tick;
        let side = p.lots.signum();
        let max = terms.listing.ceiling / tick * tick;
        let offset = ((b.price * i64::from(b.band) + 9999) / 10000 + tick - 1) / tick * tick;
        let price = (b.price - side * offset).clamp(tick, max);
        let per_lot = ((b.price - price) * side * risk_engine::SCALE
            + charge(amount(price, 1)?, r.taker_bps))
        .max(0);
        let reserve = per_lot
            .checked_mul(p.lots.abs())
            .context("fund reservation overflow")?;
        let mut f = self.fund()?;
        let mark = terms.price.mark_price.context("mark unavailable")?;
        self.changes
            .values
            .prices
            .insert(b.contract_id, terms.price);
        let event = if f.available - cfg.red_line < reserve || f.available <= cfg.red_line {
            b.phase = Phase::Adl;
            "adl_required"
        } else {
            ensure!(b.mark != Some(mark), "liquidity exhausted");
            f.frozen = add(f.frozen, reserve)?;
            f.available -= reserve;
            let c = Close {
                contract_id: b.contract_id,
                lots: p.lots,
                price,
            };
            let order = self
                .ioc(b.system, &mut a, &c)?
                .context("unsafe liquidation")?;
            b.phase = Phase::Book { order, per_lot };
            "system_ioc"
        };
        b.mark = (b.band == 10000).then_some(mark);
        self.save_fund(f)?;
        self.risk_notice(b.system, a, event, b.contract_id);
        self.changes.values.risk.batches.insert(id, b);
        Ok(())
    }

    pub(super) fn on_risk_order(
        &mut self,
        user_id: u64,
        a: &mut Account,
        o: &Order,
        seq: Option<u64>,
        end: bool,
    ) -> Result<()> {
        if user_id >= SYSTEM {
            let id = (user_id - self.shard as u64) / u64::from(self.shards)
                - SYSTEM.div_ceil(u64::from(self.shards));
            let mut b = self.batch(id)?;
            let Phase::Book { order, per_lot } = b.phase else {
                bail!("no live system order")
            };
            ensure!(order == o.order_id && o.forced, "wrong system order");
            let mut f = self.fund()?;
            if let Some(fill) = o.fills.last().filter(|x| Some(x.seq) == seq) {
                let change = fill.pnl - fill.fee;
                let release = per_lot * fill.qty as i64;
                f.frozen -= release;
                f.available = add(f.available, release + change)?;
                a.available = add(a.available, -change)?;
            }
            if end {
                let release = per_lot * (o.qty - o.filled) as i64;
                f.frozen -= release;
                f.available = add(f.available, release)?;
                b.band = (b.band * 2).min(10000);
                b.phase = if a.positions[&b.contract_id].lots == 0 {
                    Phase::Done
                } else {
                    Phase::Ready
                };
            }
            ensure!(a.available == 0, "system balance mismatch");
            self.save_fund(f)?;
            self.changes.values.risk.batches.insert(id, b);
        } else if end && o.forced {
            let scope = a.scope(o.contract_id);
            if let Some(r) = a.locks.get_mut(&scope)
                && r.ioc == Some(o.order_id)
            {
                r.ioc = None;
                if o.filled == 0 {
                    r.stalled.push(o.contract_id);
                }
            }
        }
        self.cancel_locked(user_id, a)
    }

    fn assign(&mut self, id: u64, mut c: Candidate) -> Result<()> {
        let mut b = self.batch(id)?;
        ensure!(b.phase == Phase::Adl, "already allocated");
        ensure!(
            c.contract_id == b.contract_id
                && self.owns(c.user_id, c.shard)
                && !b.exclude.contains(&(c.shard, c.user_id, c.version)),
            "invalid candidate"
        );
        self.verify_mark(c.contract_id, &mut c.mark)?;
        let a = self.user(b.system);
        let p = &a.positions[&c.contract_id];
        let qty = p.lots.unsigned_abs().min(c.qty);
        let cfg = self.policy.unwrap();
        ensure!(
            p.lots.signum() == -i64::from(c.side)
                && a.orders.is_empty()
                && qty > 0
                && qty.is_multiple_of(cfg.rules[&c.contract_id].step),
            "no exposure"
        );
        b.phase = Phase::InFlight(Task {
            task_id: b.task_id(self.shard),
            batch: id,
            source: self.shard,
            system: b.system,
            target: c.shard,
            user_id: c.user_id,
            version: c.version,
            contract_id: c.contract_id,
            lots: p.lots.signum() * qty as i64,
            price: b.price,
            params: cfg.version,
            funded_at_ns: self.progress(c.contract_id).last.map(|s| s.cut.time_ns),
        });
        self.changes.values.risk.batches.insert(id, b);
        Ok(())
    }

    fn execute(&mut self, t: Task) -> Result<Output> {
        if let Some(ack) = self.latest(|s| s.risk.received.get(&t.task_id)) {
            ensure!(ack.task == t, "task payload conflict");
            return Ok(Output::Adl(ack.clone()));
        }
        let cfg = self.policy.unwrap();
        ensure!(
            t.target == self.shard
                && self.owns(t.user_id, t.target)
                && t.params == cfg.version
                && cfg.rules.contains_key(&t.contract_id)
                && t.system == system_user(t.source, self.shards, t.batch)?
                && !t.task_id.is_empty(),
            "invalid ADL task"
        );
        self.precision(
            t.contract_id,
            t.price,
            t.lots.unsigned_abs(),
            risk_engine::MAX_PRICE,
        )?;
        let mut a = self.user(t.user_id);
        let mut actual = 0;
        let mut pnl = 0;
        let progress = self.progress(t.contract_id);
        if t.funded_at_ns == progress.last.map(|s| s.cut.time_ns)
            && !self.due(t.contract_id)
            && (a.opened.get(&t.contract_id).copied().unwrap_or(a.version)..=a.version)
                .contains(&t.version)
            && let Some(p) = a.positions.get(&t.contract_id)
            && !a.locked(t.contract_id)
            && p.lots.signum() == -t.lots.signum()
        {
            let qty = t.lots.unsigned_abs().min(a.reducible(t.contract_id));
            if qty > 0 && (amount(t.price, p.lots.unsigned_abs())? - p.cost) * p.lots.signum() > 0 {
                let delta = a.close_at(t.contract_id, qty, t.price)?;
                if delta > 0 {
                    (actual, pnl) = (qty, delta);
                }
            }
        }
        if actual > 0 {
            let close = Close {
                contract_id: t.contract_id,
                lots: -t.lots.signum() * actual as i64,
                price: t.price,
            };
            self.transfer_notice(t.user_id, a, "adl_close", &close, pnl);
        }
        let ack = Ack {
            task: t.clone(),
            actual,
            pnl,
            log_index: self.index,
        };
        self.changes
            .values
            .risk
            .received
            .insert(t.task_id, ack.clone());
        Ok(Output::Adl(ack))
    }

    fn confirm(&mut self, ack: Ack) -> Result<()> {
        let t = &ack.task;
        if let Some(prev) = self.latest(|s| s.risk.confirmed.get(&t.task_id)) {
            ensure!(prev == &ack, "conflicting receipt");
            return Ok(());
        }
        let mut b = self.batch(t.batch)?;
        ensure!(
            b.phase == Phase::InFlight(t.clone())
                && ack.actual <= t.lots.unsigned_abs()
                && ack.log_index > 0
                && ack
                    .actual
                    .is_multiple_of(self.policy.unwrap().rules[&b.contract_id].step)
                && ((ack.actual == 0 && ack.pnl == 0) || (ack.actual > 0 && ack.pnl > 0)),
            "invalid receipt"
        );
        let mut a = self.user(t.system);
        if ack.actual > 0 {
            ensure!(
                a.close_at(t.contract_id, ack.actual, t.price)? == 0,
                "system basis"
            );
            self.risk_notice(t.system, a.clone(), "adl_confirmed", t.contract_id);
        }
        b.exclude.push((t.target, t.user_id, t.version));
        b.phase = if a.positions[&t.contract_id].lots == 0 {
            Phase::Done
        } else {
            Phase::Adl
        };
        self.changes.values.risk.batches.insert(b.id, b);
        self.changes
            .values
            .risk
            .confirmed
            .insert(t.task_id.clone(), ack);
        Ok(())
    }

    pub(super) fn risk(&mut self, c: Command) -> Result<Output> {
        self.policy.context("risk disabled")?;
        let lease = self
            .latest(|s| s.risk.lease.as_ref())
            .copied()
            .unwrap_or_default();
        let check = |l: Lease| -> Result<()> {
            ensure!(
                lease == l && self.term == l.term && l.replica != 0,
                "inactive scanner"
            );
            Ok(())
        };
        match c {
            Command::Activate {
                replica,
                applied,
                term,
            } => {
                ensure!(
                    term == self.term && applied == self.index - 1 && replica != 0,
                    "learner not caught up"
                );
                self.changes.values.risk.lease = Some(Lease {
                    replica,
                    generation: lease.generation + 1,
                    term,
                });
                if self.user(system_user(self.shard, self.shards, 1)?).version == 0 {
                    self.save_fund(self.fund()?)?;
                }
            }
            Command::Propose(l, p) => {
                check(l)?;
                self.propose(p)?;
            }
            Command::Indicators(l, id, levels) => {
                check(l)?;
                for (user_id, value) in levels {
                    let mut a = self.user(user_id);
                    if !self.owns(user_id, self.shard)
                        || value > 5
                        || a.positions.get(&id).is_none_or(|p| p.lots == 0)
                        || a.risk.adl.get(&id).copied().unwrap_or(0) == value
                    {
                        continue;
                    }
                    if value == 0 {
                        a.risk.adl.remove(&id);
                    } else {
                        a.risk.adl.insert(id, value);
                    }
                    self.risk_notice(user_id, a, "adl_level", id).adl = Some(value);
                }
            }
            Command::Book(id) => self.book(id)?,
            Command::Assign(id, c) => self.assign(id, c)?,
            Command::Execute(task) => return self.execute(task),
            Command::Confirm(ack) => self.confirm(ack)?,
            Command::Trigger(user_id, key, sample) => {
                let mut a = self.user(user_id);
                let condition = a
                    .risk
                    .conditions
                    .remove(&key)
                    .context("missing condition")?;
                let id = condition.contract_id;
                ensure!(!a.locked(id), "frozen");
                let current = self.market_terms(id)?.price;
                ensure!(
                    sample.contract_id == id
                        && sample.epoch == current.epoch
                        && sample.seq <= current.seq
                        && sample
                            .risk_mark(self.now, std::time::Duration::from_nanos(self.ttl))
                            .is_some_and(|value| condition.triggered(value)),
                    "not triggered"
                );
                let qty = condition.qty.min(a.reducible(id));
                let mut receipt = self
                    .receipt((user_id, key))
                    .context("missing condition receipt")?;
                let event = if qty > 0 {
                    let lots = a.positions[&id].lots.signum() * qty as i64;
                    let close = Close {
                        contract_id: id,
                        lots,
                        price: condition.limit,
                    };
                    receipt.order_id = self.ioc(user_id, &mut a, &close)?;
                    if let Some(order) = receipt.order_id {
                        a.orders.get_mut(&order).unwrap().client_id = Some(key);
                        receipt.stop_end = Some(StopEnd::Triggered { qty });
                        "condition"
                    } else {
                        receipt.stop_end = Some(StopEnd::Unprotected);
                        "condition_unprotected"
                    }
                } else {
                    receipt.stop_end = Some(StopEnd::NoReducible);
                    "condition_unavailable"
                };
                let order_id = receipt.order_id;
                self.changes.values.prices.insert(id, current);
                self.changes.values.receipts.insert((user_id, key), receipt);
                let notice = self.risk_notice(user_id, a, event, id);
                notice.client_id = Some(key);
                notice.time_ns = Some(sample.timestamp_ns);
                notice.order_id = order_id;
                notice.qty = Some(if order_id.is_some() { qty } else { 0 });
            }
        }
        Ok(Output::Done)
    }
}
