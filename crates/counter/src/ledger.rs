use std::collections::BTreeMap;
use std::fmt;

use anyhow::{Context, Result, bail, ensure};
use match_api::Executed;
use match_core::EventKind::*;
use match_core::MatchCommand::*;
use match_core::{CancelReason, MatchCommand, MatchEvent, RejectReason, Side, TimeInForce};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::prices::Price;
pub mod clearing;
pub mod risk;

pub type Shard = u16;
pub type Key = (u64, u64);
use counter_margin::{
    MAKER_BPS, MAX_LOTS, TAKER_BPS, VERSION as RISK_VERSION, amount as notional, charge, initial,
};
pub mod control;
const MAX_ORDERS: usize = 500;
const FROZEN_BEFORE_SEND: i32 = -1;
const CANCELED_BEFORE_SEND: i32 = -2;
const DELISTED_BEFORE_SEND: i32 = -3;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Kind {
    Limit(TimeInForce),
    Market(u32),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    Mode {
        contract_id: u32,
        isolated: bool,
    },
    Margin {
        contract_id: u32,
        delta: i64,
    },
    Stop(risk::Condition),
    CancelStop {
        key: u64,
    },
    Deposit {
        amount: i64,
    },
    Place {
        contract_id: u32,
        side: Side,
        price: i64,
        qty: u64,
        kind: Kind,
        reduce_only: bool,
    },
    Amend {
        order_id: u64,
        price: i64,
        qty: u64,
    },
    Cancel {
        order_id: u64,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub user_id: u64,
    pub client_id: u64,
    pub action: Action,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Listing {
    pub revision: u64,
    pub open_at_ns: u64,
    pub close_at_ns: Option<u64>,
    #[serde(skip)]
    pub delisted: bool,
    #[serde(skip)]
    pub delisting: Option<(u64, u64)>,
    #[serde(skip)]
    pub last_seq: u64,
    #[serde(skip)]
    pub timestamp_ns: u64,
    pub ceiling: i64,
    #[serde(skip)]
    pub checked_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Terms {
    pub version: u32,
    pub price: Price,
    pub listing: Listing,
    pub accepted_ns: u64,
    #[serde(default)]
    pub rates: Option<(u32, u32)>,
}

#[derive(Default, Clone)]
pub struct Market {
    pub clearing: bool,
    pub funding: Option<clearing::Schedule>,
    pub listing: Option<Listing>,
    pub price: Option<Price>,
}

pub type Markets = BTreeMap<u32, Market>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Delivery {
    Local,
    Queued,
    Sending,
    Unknown,
    Retry(i32),
    Executed(Executed),
    Held(i32),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub hash: [u8; 32],
    pub order_id: Option<u64>,
    pub log_index: u64,
    pub delivery: Delivery,
    pub attempt: u64,
    pub sent_ns: u64,
    pub uncertain: bool,
    pub settled_seq: Option<u64>,
}

impl Receipt {
    fn queued(hash: [u8; 32], order_id: Option<u64>, log_index: u64) -> Self {
        Self {
            hash,
            order_id,
            log_index,
            delivery: Delivery::Queued,
            attempt: 0,
            sent_ns: 0,
            uncertain: false,
            settled_seq: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pending {
    pub client_id: u64,
    pub command: MatchCommand,
    pub terms: Option<Terms>,
}

impl Pending {
    fn cancel(&self) -> bool {
        matches!(self.command, CancelOrder { .. })
    }

    pub fn amend(&self) -> bool {
        matches!(self.command, AmendOrder { .. })
    }
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Position {
    pub lots: i64,
    pub cost: i64,
    pub margin: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Fill {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub maker: bool,
    pub price: i64,
    pub qty: u64,
    pub fee: i64,
    pub pnl: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Order {
    pub forced: bool,
    pub order_id: u64,
    pub client_id: Option<u64>,
    pub contract_id: u32,
    pub side: Side,
    pub price: i64,
    pub qty: u64,
    pub kind: Kind,
    pub reduce_only: bool,
    pub filled: u64,
    pub frozen: i64,
    pub terms: Terms,
    pub pending: Option<Pending>,
    pub retiring: Option<Pending>,
    pub fills: Vec<Fill>,
    pub updated_ns: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum End {
    Filled,
    Canceled(CancelReason),
    Rejected(RejectReason),
    NotSent(i32),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Terminal {
    pub shard: Shard,
    pub push_id: u64,
    pub user_id: u64,
    pub seq: Option<u64>,
    pub order: Order,
    pub end: End,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Account {
    pub locks: BTreeMap<u32, control::Lock>,
    pub last_log: u64,
    pub version: u64,
    pub available: i64,
    pub frozen: i64,
    pub fees: i64,
    pub realized: i64,
    pub positions: BTreeMap<u32, Position>,
    pub orders: BTreeMap<u64, Order>,
    #[serde(default)]
    pub risk: risk::Controls,
    #[serde(default)]
    pub funding: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Notice {
    pub user_id: u64,
    pub version: u64,
    pub available: i64,
    pub frozen: i64,
    pub fees: i64,
    pub order_id: Option<u64>,
    pub client_id: Option<u64>,
    pub updated_ns: u64,
    pub contract_id: Option<u32>,
    pub position: Option<Position>,
    pub event_seq: Option<u64>,
    pub event: Option<String>,
    pub end: Option<End>,
    pub fill: Option<Fill>,
    pub filled: Option<u64>,
    pub kind: Option<Kind>,
    pub reduce_only: Option<bool>,
    pub side: Option<Side>,
    pub price: Option<i64>,
    pub qty: Option<u64>,
    #[serde(default)]
    pub adl: Option<u8>,
    #[serde(default)]
    pub pnl: Option<i64>,
    #[serde(default)]
    pub funding_delta: Option<i64>,
    #[serde(default)]
    pub insurance: Option<i64>,
    #[serde(default)]
    pub rate_ppm: Option<i32>,
    #[serde(default)]
    pub time_ns: Option<u64>,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct State {
    pub reviews: BTreeMap<u64, control::Reviewed>,
    pub users: BTreeMap<u64, Account>,
    pub receipts: BTreeMap<Key, Receipt>,
    pub reports: BTreeMap<u32, MatchEvent>,
    pub prices: BTreeMap<u32, Price>,
    pub hot: BTreeMap<u64, Terminal>,
    pub serial: u64,
    pub archived: u64,
    pub pushed: u64,
    #[serde(default)]
    pub risk: risk::Results,
    #[serde(default)]
    pub clearing: BTreeMap<u32, clearing::Progress>,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub struct Changes {
    pub values: State,
    pub notices: Vec<Notice>,
}

impl fmt::Display for Changes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} accounts, {} receipts",
            self.values.users.len(),
            self.values.receipts.len()
        )
    }
}

impl State {
    pub fn apply(&mut self, delta: State) {
        self.reviews.extend(delta.reviews);
        self.risk.apply(delta.risk);
        self.clearing.extend(delta.clearing);
        self.users.extend(delta.users);
        self.receipts.extend(delta.receipts);
        self.reports.extend(delta.reports);
        self.prices.extend(delta.prices);
        self.hot.extend(delta.hot);
        self.serial = delta.serial;
        self.pushed = delta.pushed;
        if delta.archived > self.archived {
            self.archived = delta.archived;
            self.hot = self.hot.split_off(&(delta.archived + 1));
        }
    }

    pub fn seq(&self, contract: u32) -> u64 {
        self.reports.get(&contract).map_or(0, |e| e.seq)
    }

    pub(crate) fn cursors(&self) -> BTreeMap<u32, u64> {
        self.reports.iter().map(|(&id, e)| (id, e.seq)).collect()
    }
}

pub struct Draft<'a> {
    pub policy: Option<&'a risk::Policy>,

    pub term: u64,
    pub base: &'a State,
    pub active_batches: &'a std::collections::BTreeSet<u64>,
    pub changes: Changes,
    pub markets: &'a Markets,
    pub shard: Shard,
    pub shards: Shard,
    pub index: u64,
    pub now: u64,
    pub ttl: u64,
}

#[derive(Debug)]
pub enum Input {
    Risk(risk::Command),
    Seal(u32),
    Clear(u32, clearing::Statement),
    Review(control::Review),
    Client(Request),
    Reports(Vec<MatchEvent>),
    Claim {
        key: Key,
        attempt: u64,
    },
    Reply {
        key: Key,
        attempt: u64,
        outcome: Delivery,
    },
    Archive {
        after: u64,
        through: u64,
    },
}

#[derive(Debug)]
pub enum Output {
    Adl(risk::Ack),
    Reviewed(control::Reviewed),
    Receipt(Receipt),
    Send(Pending, u32),
    Wait(u32, u64),
    Done,
}

fn add(a: i64, b: i64) -> Result<i64> {
    a.checked_add(b).context("amount overflow")
}

fn fee(n: i64, maker: bool, rates: Option<(u32, u32)>) -> i64 {
    let (m, t) = rates.unwrap_or((MAKER_BPS, TAKER_BPS));
    charge(n, if maker { m } else { t })
}

impl Position {
    fn exit_gap(&self, price: i64, qty: u64, rates: Option<(u32, u32)>) -> Result<i64> {
        let n = i128::from(self.lots.abs());
        ensure!(n > 0, "no position");
        let sign = i128::from(self.lots.signum());
        let lot = notional(price, 1)?;
        let proceeds = i128::from(self.margin).div_euclid(n)
            + (-sign * i128::from(self.cost)).div_euclid(n)
            + sign * i128::from(lot)
            - i128::from(fee(lot, false, rates));
        Ok(i64::try_from((-proceeds).max(0) * i128::from(qty))?)
    }
}

impl Order {
    fn entry(&self) -> Result<Position> {
        let other = self.amendment().map_or(self.price, |(price, _)| price);
        let (lots, price) = match self.side {
            Side::Bid => (1, self.price.max(other)),
            Side::Ask => (-1, self.price.min(other)),
        };
        let cost = notional(price, 1)?;
        Ok(Position {
            lots,
            cost,
            margin: initial(cost),
        })
    }

    fn check_exit(&self, p: &Position) -> Result<()> {
        for (price, qty) in std::iter::once((self.price, self.qty)).chain(self.amendment()) {
            let gap = p.exit_gap(price, qty.saturating_sub(self.filled), self.terms.rates)?;
            ensure!(gap <= self.frozen, "unprotected close");
        }
        Ok(())
    }

    fn reserve(&self, a: &Account, price: i64, qty: u64) -> Result<i64> {
        let cap = if self.side == Side::Bid {
            price
        } else {
            self.terms.listing.ceiling
        };
        let lot = notional(cap, 1)?;
        let remaining = qty.saturating_sub(self.filled);
        let fees = fee(lot, false, self.terms.rates);
        if !self.reduce_only {
            return Ok((fees + initial(lot)) * remaining as i64);
        }
        if a.scope(self.contract_id) != 0 {
            return Ok(0);
        }
        let p = a.positions.get(&self.contract_id).context("reduce only")?;
        let gap = p.exit_gap(price, remaining, self.terms.rates)?;
        let cash = add(a.available, self.frozen)?.max(0);
        Ok(gap.max((fees * remaining as i64).min(cash)))
    }

    fn amendment(&self) -> Option<(i64, u64)> {
        match self.retiring.as_ref().or(self.pending.as_ref())?.command {
            AmendOrder { price, qty, .. } => Some((price, qty)),
            _ => None,
        }
    }

    fn exposure(&self) -> u64 {
        self.amendment()
            .map_or(self.qty, |(_, qty)| qty.max(self.qty))
            - self.filled
    }

    fn required(&self, a: &Account) -> Result<i64> {
        if self.forced && self.frozen == 0 {
            return Ok(0);
        }
        let old = self.reserve(a, self.price, self.qty)?;
        match self.amendment() {
            Some((price, qty)) => Ok(old.max(self.reserve(a, price, qty)?)),
            None => Ok(old),
        }
    }
}

impl Account {
    fn cross_flat(&self) -> bool {
        !self
            .positions
            .iter()
            .any(|(&id, p)| p.lots != 0 && self.scope(id) == 0)
            && !self.orders.values().any(|o| self.scope(o.contract_id) == 0)
    }

    fn cover(&mut self, floor: i64) -> Result<Option<i64>> {
        if self.available >= floor {
            return Ok(None);
        }
        let gap = floor
            .checked_sub(self.available)
            .context("insurance gap overflow")?;
        self.available = floor;
        Ok(Some(gap))
    }

    fn set_hold(&mut self, order: &mut Order, hold: i64) -> Result<()> {
        let delta = hold - order.frozen;
        self.available = add(self.available, -delta)?;
        self.frozen = add(self.frozen, delta)?;
        order.frozen = hold;
        Ok(())
    }

    fn validate(&self, order: &Order) -> Result<()> {
        let id = order.contract_id;
        let position = self.positions.get(&id).map_or(0, |p| p.lots);
        let mut size = order.exposure();
        for other in self.orders.values().filter(|o| o.contract_id == id) {
            if other.reduce_only == order.reduce_only {
                ensure!(other.side == order.side, "opposite open order");
                size += other.exposure();
            } else if order.reduce_only {
                order.check_exit(&other.entry()?)?;
            } else {
                other.check_exit(&order.entry()?)?;
            }
        }
        let same = (position > 0) == (order.side == Side::Bid);
        if order.reduce_only {
            ensure!(
                position != 0 && !same && size <= position.unsigned_abs(),
                "reduce only"
            );
        } else {
            ensure!(position == 0 || same, "close with reduce_only first");
            ensure!(size + position.unsigned_abs() <= MAX_LOTS, "position limit");
        }
        ensure!(
            self.available >= 0 || order.reduce_only && order.frozen == 0,
            "insufficient funds"
        );
        if order.reduce_only {
            order.check_exit(&self.positions[&id])?;
        }
        Ok(())
    }

    fn close_at(&mut self, id: u32, qty: u64, price: i64) -> Result<i64> {
        let p = self.positions.get_mut(&id).context("missing position")?;
        let old = p.lots.unsigned_abs();
        ensure!(qty > 0 && qty <= old, "reversal");
        let part = |n: i64| (i128::from(n) * i128::from(qty) / i128::from(old)) as i64;
        let basis = part(p.cost);
        let margin = part(p.margin);
        let pnl = (notional(price, qty)? - basis) * p.lots.signum();
        p.lots -= p.lots.signum() * qty as i64;
        p.cost -= basis;
        p.margin -= margin;
        self.realized = add(self.realized, pnl)?;
        self.available = add(self.available, add(margin, pnl)?)?;
        Ok(pnl)
    }

    fn trade(&mut self, order: &mut Order, mut fill: Fill) -> Result<i64> {
        ensure!(
            fill.qty > 0 && fill.qty <= order.qty - order.filled,
            "invalid fill size"
        );
        let crosses = match order.side {
            Side::Bid => fill.price <= order.price,
            Side::Ask => fill.price >= order.price,
        };
        ensure!(
            crosses && fill.price <= order.terms.listing.ceiling,
            "price outside protection"
        );
        let gross = notional(fill.price, fill.qty)?;
        let isolated_close = order.reduce_only && self.scope(order.contract_id) != 0;
        let before = self.available;
        let sign = if order.side == Side::Bid { 1 } else { -1 };
        if order.reduce_only {
            ensure!(
                self.positions
                    .get(&order.contract_id)
                    .is_some_and(|p| p.lots.signum() == -sign),
                "reversal"
            );
            fill.pnl = self.close_at(order.contract_id, fill.qty, fill.price)?;
        } else {
            let p = self.positions.entry(order.contract_id).or_default();
            ensure!(p.lots == 0 || p.lots.signum() == sign, "wrong side");
            p.cost = add(p.cost, gross)?;
            p.margin = add(p.margin, initial(gross))?;
            self.available = add(self.available, -initial(gross))?;
            p.lots += sign * fill.qty as i64;
        }
        fill.fee = fee(gross, fill.maker, order.terms.rates);
        self.available = add(self.available, -fill.fee)?;
        self.fees = add(self.fees, fill.fee)?;
        if isolated_close
            && (order.forced || self.available < before)
            && let Some(p) = self.positions.get_mut(&order.contract_id)
            && p.lots != 0
        {
            p.margin = add(p.margin, self.available - before)?;
            self.available = before;
        }
        order.filled += fill.qty;
        let fee = fill.fee;
        order.fills.push(fill);
        Ok(fee)
    }
}

impl Draft<'_> {
    fn latest<'s, T>(&'s self, get: impl Fn(&'s State) -> Option<&'s T>) -> Option<&'s T> {
        get(&self.changes.values).or_else(|| get(self.base))
    }

    fn user(&self, user: u64) -> Account {
        self.latest(|s| s.users.get(&user))
            .cloned()
            .unwrap_or_default()
    }

    fn receipt(&self, key: Key) -> Option<Receipt> {
        self.latest(|s| s.receipts.get(&key)).cloned()
    }

    fn cursor(&self, id: u32) -> Option<&MatchEvent> {
        self.latest(|s| s.reports.get(&id))
    }

    fn live_price(&self, id: u32) -> Result<Price> {
        ensure!(!self.due(id), "settlement in progress");
        let market = self.markets.get(&id).context("unknown market")?;
        let price = market.price.context("price unavailable")?;
        price
            .risk_mark(self.now, std::time::Duration::from_nanos(self.ttl))
            .context("price unavailable")?;
        if let Some(old) = self.latest(|s| s.prices.get(&id)) {
            ensure!(
                price == *old
                    || (price.epoch, price.seq) > (old.epoch, old.seq)
                        && price.timestamp_ns >= old.timestamp_ns,
                "stale price"
            );
        }
        Ok(price)
    }

    fn market_terms(&self, id: u32) -> Result<Terms> {
        let market = self.markets.get(&id).context("unknown market")?;
        let listing = market.listing.context("not listed")?;
        ensure!(
            !listing.delisted
                && self.now >= listing.open_at_ns
                && self.now < listing.close_at_ns.unwrap_or(u64::MAX)
                && self.now.saturating_sub(listing.checked_ns) <= self.ttl,
            "market closed"
        );
        let price = self.live_price(id)?;
        if self.policy.is_some() {
            ensure!(
                price.contract_id == id
                    && price
                        .mark_price
                        .is_some_and(|m| m <= listing.ceiling && m <= risk_engine::MAX_PRICE),
                "invalid mark"
            );
        }
        let rates = self.policy.map(|cfg| {
            let r = &cfg.rules[&id];
            (r.maker_bps, r.taker_bps)
        });
        Ok(Terms {
            version: self.policy.map_or(RISK_VERSION, |cfg| cfg.version),
            price,
            listing,
            accepted_ns: self.now,
            rates,
        })
    }

    fn terms(&self, id: u32, limit: i64, qty: u64) -> Result<Terms> {
        let terms = self.market_terms(id)?;
        let mark = terms.price.mark_price.context("missing mark")?;
        ensure!(
            limit.abs_diff(mark) as u128 * 5 <= mark as u128,
            "price deviation"
        );
        self.precision(id, limit, qty, terms.listing.ceiling)?;
        Ok(terms)
    }

    fn precision(&self, id: u32, price: i64, qty: u64, ceiling: i64) -> Result<()> {
        ensure!(
            (1..=ceiling).contains(&price) && (1..=MAX_LOTS).contains(&qty),
            "order bounds"
        );
        if let Some(policy) = self.policy {
            let r = &policy.rules[&id];
            ensure!(
                price % r.tick == 0 && qty.is_multiple_of(r.step),
                "order precision"
            );
        }
        Ok(())
    }

    fn build_order(
        &mut self,
        user_id: u64,
        order_id: u64,
        client_id: Option<u64>,
        action: Action,
        terms: Terms,
    ) -> Result<Order> {
        let Action::Place {
            contract_id,
            side,
            price,
            qty,
            kind,
            reduce_only,
        } = action
        else {
            bail!("expected placement")
        };
        let timestamp_ns = self.now;
        let command = match kind {
            Kind::Limit(tif) => PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            },
            Kind::Market(slippage_bps) => {
                ensure!(slippage_bps < 10000, "slippage bounds");
                PlaceMarket {
                    order_id,
                    user_id,
                    side,
                    qty,
                    slippage_bps,
                    price_limit: Some(price),
                    timestamp_ns,
                }
            }
        };
        let pending = match client_id {
            Some(client_id) => Pending {
                client_id,
                command,
                terms: None,
            },
            None => self.queued(user_id, order_id, command)?,
        };
        Ok(Order {
            forced: client_id.is_none(),
            order_id,
            client_id,
            contract_id,
            side,
            price,
            qty,
            kind,
            reduce_only,
            filled: 0,
            frozen: 0,
            terms,
            pending: Some(pending),
            retiring: None,
            fills: vec![],
            updated_ns: self.now,
        })
    }

    fn publish(
        &mut self,
        user: u64,
        mut account: Account,
        order: Option<&Order>,
        event: Option<MatchEvent>,
        end: Option<End>,
    ) -> &mut Notice {
        account.version += 1;
        account.last_log = self.index;
        let contract_id = order.map(|o| o.contract_id);
        let fill = order
            .and_then(|o| o.fills.last())
            .filter(|f| event.is_some_and(|e| e.seq == f.seq))
            .cloned();
        let adl = account.risk.prune(&account.positions, contract_id);
        self.changes.notices.push(Notice {
            adl,
            pnl: None,
            funding_delta: None,
            insurance: None,
            rate_ppm: None,
            time_ns: None,
            user_id: user,
            version: account.version,
            available: account.available,
            frozen: account.frozen,
            fees: account.fees,
            order_id: order.map(|o| o.order_id),
            client_id: order.and_then(|o| o.client_id),
            updated_ns: order.map_or(self.now, |o| o.updated_ns),
            contract_id,
            position: contract_id.and_then(|id| account.positions.get(&id).cloned()),
            event_seq: event.filter(|_| fill.is_none()).map(|e| e.seq),
            event: match event.map(|e| e.kind) {
                Some(OrderAccepted { .. }) => Some("accepted".into()),
                Some(OrderAmended { .. }) => Some("amended".into()),
                Some(OrderRejected { reason, .. }) if end.is_none() => {
                    Some(format!("amend_rejected {reason:?}"))
                }
                None => order
                    .and_then(|o| o.pending.as_ref())
                    .map(|p| match p.command {
                        CancelOrder { .. } => "cancel".into(),
                        AmendOrder { .. } => "amend".into(),
                        _ => "place".into(),
                    }),
                _ => None,
            },
            kind: order.map(|o| o.kind),
            reduce_only: order.map(|o| o.reduce_only),
            side: order.map(|o| o.side),
            price: order.map(|o| o.price),
            qty: order.map(|o| o.qty),
            filled: order.map(|o| o.filled),
            end,
            fill,
        });
        self.changes.values.users.insert(user, account);
        self.changes.notices.last_mut().unwrap()
    }

    fn collateral(&self, account: &Account) -> Result<BTreeMap<u32, Price>> {
        let mut marks = BTreeMap::new();
        let mut pnl = 0;
        for (&id, p) in &account.positions {
            if p.lots == 0 || account.scope(id) != 0 {
                continue;
            }
            let price = self.live_price(id)?;
            pnl = add(
                pnl,
                counter_margin::pnl(p.cost, p.lots, price.mark_price.context("no mark")?)?,
            )?;
            marks.insert(id, price);
        }
        ensure!(
            add(account.available, pnl.min(0))? >= 0,
            "insufficient marked collateral"
        );
        Ok(marks)
    }

    fn record_marks(
        &mut self,
        account: &Account,
        order: &Order,
        price: Price,
        uncertain: bool,
    ) -> Result<()> {
        if !order.reduce_only && !uncertain {
            let marks = self.collateral(account)?;
            self.changes.values.prices.extend(marks);
        }
        self.changes.values.prices.insert(order.contract_id, price);
        Ok(())
    }

    fn withdraw_pending(
        &self,
        user: u64,
        p: &Pending,
        code: i32,
    ) -> Result<Option<(Key, Receipt)>> {
        let key = (user, p.client_id);
        let mut r = self.receipt(key).context("missing receipt")?;
        if r.uncertain || !matches!(r.delivery, Delivery::Queued | Delivery::Retry(_)) {
            return Ok(None);
        }
        r.delivery = Delivery::Held(code);
        Ok(Some((key, r)))
    }

    fn client(&mut self, request: Request) -> Result<Output> {
        let Request {
            user_id,
            client_id,
            action,
        } = request;
        let key = (user_id, client_id);
        ensure!(
            self.owns(user_id, self.shard) && (1..control::INTERNAL).contains(&client_id),
            "bad identity"
        );
        let hash: [u8; 32] = Sha256::digest(rmp_serde::to_vec(&action)?).into();
        if let Some(receipt) = self.receipt(key) {
            ensure!(hash == receipt.hash, "client_id conflict");
            return Ok(Output::Receipt(receipt));
        }
        let mut account = self.user(user_id);
        let mut serial = self.changes.values.serial;
        let mut local_end = None;
        let mut held = None;
        let order = match action {
            Action::Mode {
                contract_id,
                isolated,
            } => {
                ensure!(
                    self.policy
                        .is_some_and(|p| p.rules.contains_key(&contract_id)),
                    "invalid contract"
                );
                ensure!(!self.due(contract_id), "settlement in progress");
                account.mode(contract_id, isolated)?;
                None
            }
            Action::Margin { contract_id, delta } => {
                let cfg = self.policy.context("risk disabled")?;
                ensure!(!self.due(contract_id), "settlement in progress");
                account.margin(contract_id, delta)?;
                if delta < 0 {
                    for o in account
                        .orders
                        .values()
                        .filter(|o| o.contract_id == contract_id && o.reduce_only)
                    {
                        o.check_exit(&account.positions[&contract_id])?;
                    }
                }
                let source = if delta < 0 { contract_id } else { 0 };
                if let Some(v) = account
                    .views(user_id)
                    .into_iter()
                    .find(|v| v.scope == source)
                {
                    let marks = risk::live(self.markets, self.now, self.ttl);
                    ensure!(
                        v.health(&cfg.rules, &marks)?.cushion(false) > 0,
                        "unsafe withdrawal"
                    );
                    let prices = v
                        .legs
                        .iter()
                        .map(|l| Ok((l.contract_id, self.market_terms(l.contract_id)?.price)))
                        .collect::<Result<Vec<_>>>()?;
                    self.changes.values.prices.extend(prices);
                }
                None
            }
            Action::Stop(c) => {
                self.policy.context("risk disabled")?;
                ensure!(
                    account.risk.conditions.len() < MAX_ORDERS
                        && !account.locked(c.contract_id)
                        && (1..=risk_engine::MAX_PRICE).contains(&c.trigger)
                        && account
                            .positions
                            .get(&c.contract_id)
                            .is_some_and(|p| p.lots.unsigned_abs() >= c.qty),
                    "invalid condition"
                );
                let t = self.terms(c.contract_id, c.limit, c.qty)?;
                if account.scope(c.contract_id) != 0 {
                    ensure!(
                        account.positions[&c.contract_id].exit_gap(c.limit, c.qty, t.rates)? == 0,
                        "unprotected close"
                    );
                }
                self.changes.values.prices.insert(c.contract_id, t.price);
                account.risk.conditions.insert(client_id, c);
                None
            }
            Action::CancelStop { key } => {
                account
                    .risk
                    .conditions
                    .remove(&key)
                    .context("missing condition")?;
                None
            }
            Action::Deposit { amount } => {
                ensure!(amount > 0, "deposit must be positive");
                account.available = add(account.available, amount)?;
                ensure!(account.available < i64::MAX / 4, "deposit limit");
                None
            }
            Action::Place {
                contract_id,
                price,
                qty,
                reduce_only,
                ..
            } => {
                ensure!(
                    !account.locked(contract_id) && (reduce_only || !account.locked(0)),
                    "scope frozen"
                );
                ensure!(account.orders.len() < MAX_ORDERS, "too many orders");
                let terms = self.terms(contract_id, price, qty)?;
                serial += 1;
                ensure!(serial < (1 << 48), "order ids exhausted");
                let order_id = (u64::from(self.shard) << 48) | serial;
                Some(self.build_order(user_id, order_id, Some(client_id), action, terms)?)
            }
            Action::Amend { order_id, .. } | Action::Cancel { order_id } => {
                let mut order = account
                    .orders
                    .remove(&order_id)
                    .context("no active order")?;
                let (command, terms) = if let Action::Amend { price, qty, .. } = action {
                    ensure!(
                        !order.forced && !account.locked(order.contract_id) && !account.locked(0),
                        "frozen"
                    );
                    ensure!(
                        order.pending.is_none() && order.retiring.is_none(),
                        "operation in progress"
                    );
                    let terms = self.terms(order.contract_id, price, qty)?;
                    (
                        AmendOrder {
                            order_id,
                            user_id,
                            price,
                            qty,
                        },
                        Some(terms),
                    )
                } else {
                    ensure!(!order.forced, "protected IOC");
                    if let Some(p) = order.pending.take() {
                        ensure!(!p.cancel(), "cancel in progress");
                        held = self.withdraw_pending(user_id, &p, CANCELED_BEFORE_SEND)?;
                        if held.is_some() {
                            if !p.amend() {
                                local_end = Some(End::NotSent(CANCELED_BEFORE_SEND));
                            }
                        } else {
                            ensure!(p.amend(), "placement awaiting report");
                            order.retiring = Some(p);
                        }
                    }
                    (CancelOrder { order_id, user_id }, None)
                };
                order.pending = Some(Pending {
                    client_id,
                    command,
                    terms,
                });
                Some(order)
            }
        };
        let order_id = order.as_ref().map(|o| o.order_id);
        let mut receipt = Receipt::queued(hash, order_id, self.index);
        if order.is_none() || local_end.is_some() {
            receipt.delivery = Delivery::Local;
        }
        if let Some(o) = order {
            self.finish(user_id, account, o, None, local_end)?;
        } else {
            self.publish(user_id, account, None, None, None);
        }
        let delta = &mut self.changes.values;
        delta.serial = serial;
        delta.receipts.extend(held);
        delta.receipts.insert(key, receipt.clone());
        Ok(Output::Receipt(receipt))
    }

    fn claim(&mut self, key: Key, attempt: u64) -> Result<Output> {
        let mut receipt = self.receipt(key).context("unknown request")?;
        ensure!(
            receipt.attempt == attempt && receipt.settled_seq.is_none(),
            "stale attempt"
        );
        let account = self.user(key.0);
        let order = account
            .orders
            .get(&receipt.order_id.context("not an order")?)
            .context("terminal")?;
        let pending = order
            .pending
            .as_ref()
            .filter(|p| p.client_id == key.1)
            .context("superseded")?;
        let id = order.contract_id;
        let listing = self.markets.get(&id).and_then(|m| m.listing);
        match receipt.delivery {
            Delivery::Queued | Delivery::Retry(_) => {}
            Delivery::Sending | Delivery::Unknown => {
                let listing = listing.context("reconcile first")?;
                let at = self.cursor(id).map_or(0, |e| e.seq);
                ensure!(
                    !pending.amend()
                        && listing.checked_ns > receipt.sent_ns.saturating_add(2_000_000_000)
                        && at >= listing.last_seq,
                    "reconcile first"
                );
                receipt.uncertain = true;
            }
            _ => bail!("already sent"),
        }
        ensure!(pending.cancel() || !self.due(id), "settlement in progress");
        if !pending.cancel() && !order.forced {
            let delisted = listing.is_some_and(|l| l.delisted);
            if account.locked(id) && !(self.policy.is_some() && receipt.uncertain) {
                ensure!(!receipt.uncertain, "frozen in flight");
                return self.resolve(key, receipt, Delivery::Held(FROZEN_BEFORE_SEND));
            }
            if delisted && !receipt.uncertain {
                return self.resolve(key, receipt, Delivery::Held(DELISTED_BEFORE_SEND));
            }
            if !delisted {
                if order.reduce_only
                    && !receipt.uncertain
                    && order.check_exit(&account.positions[&id]).is_err()
                {
                    return self.resolve(key, receipt, Delivery::Held(FROZEN_BEFORE_SEND));
                }
                let (price, qty) = order.amendment().unwrap_or((order.price, order.qty));
                let terms = self.terms(id, price, qty)?;
                self.record_marks(&account, order, terms.price, receipt.uncertain)?;
            }
        }
        receipt.attempt += 1;
        receipt.sent_ns = self.now;
        receipt.delivery = Delivery::Sending;
        self.changes.values.receipts.insert(key, receipt);
        Ok(Output::Send(pending.clone(), id))
    }

    fn resolve(&mut self, key: Key, mut r: Receipt, delivery: Delivery) -> Result<Output> {
        r.uncertain |= delivery == Delivery::Unknown;
        if let Delivery::Held(code) = delivery
            && !r.uncertain
            && r.settled_seq.is_none()
        {
            let mut account = self.user(key.0);
            if let Some(mut order) = account.orders.remove(&r.order_id.context("missing order")?)
                && let Some(pending) = order.pending.as_ref().filter(|p| p.client_id == key.1)
                && !pending.cancel()
            {
                let end = (!pending.amend()).then_some(End::NotSent(code));
                order.pending = None;
                self.finish(key.0, account, order, None, end)?;
            }
        }
        r.delivery = if r.uncertain && matches!(delivery, Delivery::Held(_)) {
            Delivery::Unknown
        } else {
            delivery
        };
        self.changes.values.receipts.insert(key, r);
        Ok(Output::Done)
    }

    fn terminal(&mut self, user_id: u64, order: &mut Order, seq: Option<u64>, end: End) {
        let delta = &mut self.changes.values;
        delta.pushed += 1;
        order.pending = None;
        order.retiring = None;
        delta.hot.insert(
            delta.pushed,
            Terminal {
                shard: self.shard,
                push_id: delta.pushed,
                user_id,
                seq,
                end,
                order: order.clone(),
            },
        );
    }

    fn finish(
        &mut self,
        user: u64,
        mut account: Account,
        mut order: Order,
        event: Option<MatchEvent>,
        end: Option<End>,
    ) -> Result<()> {
        let id = order.contract_id;
        let mut insurance = None;
        let ordinary = user < control::SYSTEM && self.policy.is_some();
        if ordinary
            && order.reduce_only
            && account.scope(id) != 0
            && event.is_some_and(|e| matches!(e.kind, TradeExecuted { .. }))
            && account.positions[&id].lots == 0
        {
            let before = self
                .latest(|s| s.users.get(&user))
                .context("missing account")?
                .available;
            insurance = account.cover(before)?;
        }
        let hold = if end.is_some() {
            0
        } else {
            let need = order.required(&account)?;
            if order.reduce_only
                && (event.is_some() || order.pending.as_ref().is_none_or(Pending::cancel))
            {
                need.min(order.frozen)
            } else {
                need
            }
        };
        account.set_hold(&mut order, hold)?;
        order.updated_ns = event.map_or(self.now, |e| e.timestamp_ns);
        if let Some(reason) = end.clone() {
            self.terminal(user, &mut order, event.map(|e| e.seq), reason);
        } else {
            if event.is_none()
                && let Some(p) = &order.pending
                && !p.cancel()
            {
                account.validate(&order)?;
                self.record_marks(
                    &account,
                    &order,
                    p.terms.as_ref().unwrap_or(&order.terms).price,
                    false,
                )?;
            }
            account.orders.insert(order.order_id, order.clone());
        }
        if event.is_some() || end.is_some() {
            self.on_risk_order(
                user,
                &mut account,
                &order,
                event.map(|e| e.seq),
                end.is_some(),
            )?;
        }
        if ordinary
            && account.available < 0
            && account.scope(id) == 0
            && end.is_some()
            && account.cross_flat()
        {
            insurance = account.cover(0)?;
        }
        if let Some(gap) = insurance {
            self.settle_fund(self.fund()?, -gap)?;
        }
        self.publish(user, account, Some(&order), event, end)
            .insurance = insurance;
        Ok(())
    }

    pub fn run(&mut self, input: Input) -> Result<Output> {
        match input {
            Input::Review(r) => {
                ensure!(self.policy.is_none(), "managed by risk learners");
                self.review(r)
            }
            Input::Risk(c) => self.risk(c),
            Input::Seal(id) => self.seal_delist(id),
            Input::Clear(id, statement) => self.clear(id, statement),
            Input::Client(r) => self.client(r),
            Input::Claim { key, attempt } => self.claim(key, attempt),
            Input::Reply {
                key,
                attempt,
                outcome,
            } => {
                let r = self.receipt(key).context("unknown request")?;
                ensure!(
                    r.attempt == attempt && r.delivery == Delivery::Sending,
                    "late reply"
                );
                self.resolve(key, r, outcome)
            }
            Input::Archive { after, through } => {
                ensure!(
                    after == self.changes.values.archived
                        && through > after
                        && through <= self.base.pushed,
                    "stale archive range"
                );
                self.changes.values.archived = through;
                Ok(Output::Done)
            }
            Input::Reports(events) => {
                for event in events {
                    let id = event.contract_id;
                    if event.seq > self.cursor(id).map_or(0, |e| e.seq)
                        && let Some(wait) = self.before_report(event)?
                    {
                        return Ok(wait);
                    }
                    self.report(event)?;
                }
                Ok(Output::Done)
            }
        }
    }

    fn report(&mut self, e: MatchEvent) -> Result<()> {
        use RejectReason::*;
        let id = e.contract_id;
        ensure!(e.seq > 0, "zero seq");
        let prev = self.cursor(id);
        let last = prev.map_or(0, |p| p.seq);
        if e.seq <= last {
            ensure!(e.seq < last || prev == Some(&e), "conflicting replay");
            return Ok(());
        }
        ensure!(
            e.seq == last + 1,
            "report gap on contract {id}, after {last} got {}",
            e.seq
        );
        match e.kind {
            Funding { .. } => {}
            TradeExecuted {
                maker_user_id,
                maker_order_id,
                taker_user_id,
                taker_order_id,
                ..
            } => {
                ensure!(maker_user_id != taker_user_id, "self fill");
                self.leg(e, maker_user_id, maker_order_id, true)?;
                self.leg(e, taker_user_id, taker_order_id, false)?;
            }
            OrderRejected {
                reason: DuplicateOrderId | StaleOrder | OrderNotFound | Unauthorized,
                ..
            } => {}
            OrderAccepted {
                user_id, order_id, ..
            }
            | OrderCanceled {
                user_id, order_id, ..
            }
            | OrderAmended {
                user_id, order_id, ..
            }
            | OrderRejected {
                user_id, order_id, ..
            } => self.leg(e, user_id, order_id, false)?,
        }
        self.changes.values.reports.insert(id, e);
        Ok(())
    }

    fn leg(&mut self, e: MatchEvent, user_id: u64, order_id: u64, maker: bool) -> Result<()> {
        if user_id % u64::from(self.shards) != u64::from(self.shard) {
            return Ok(());
        }
        let mut account = self.user(user_id);
        let Some(mut o) = account.orders.remove(&order_id) else {
            if matches!(e.kind, OrderRejected { .. }) {
                return Ok(());
            }
            bail!("no order for event {} on contract {}", e.seq, e.contract_id);
        };
        ensure!(o.contract_id == e.contract_id, "wrong contract");
        let mut done = None;
        let end = match e.kind {
            Funding { .. } => bail!("funding has no order"),
            TradeExecuted {
                taker_side,
                price,
                qty,
                maker_remaining,
                ..
            } => {
                let side = if maker {
                    taker_side.opposite()
                } else {
                    taker_side
                };
                ensure!(o.side == side, "side mismatch");
                let fill = Fill {
                    seq: e.seq,
                    timestamp_ns: e.timestamp_ns,
                    maker,
                    price,
                    qty,
                    fee: 0,
                    pnl: 0,
                };
                let fee = account.trade(&mut o, fill)?;
                ensure!(
                    !maker || o.qty - o.filled == maker_remaining,
                    "remaining mismatch"
                );
                self.credit_fee(fee)?;
                (o.filled == o.qty).then_some(End::Filled)
            }
            OrderAccepted {
                side,
                price,
                resting_qty,
                ..
            } => {
                ensure!(
                    (o.side, o.price, o.qty - o.filled) == (side, price, resting_qty),
                    "accept mismatch"
                );
                let p = o.pending.take().context("unexpected accept")?;
                ensure!(matches!(p.command, PlaceLimit { .. }), "not a limit order");
                done = Some(p);
                None
            }
            OrderCanceled {
                canceled_qty,
                reason,
                ..
            } => {
                ensure!(o.qty - o.filled == canceled_qty, "cancel mismatch");
                Some(End::Canceled(reason))
            }
            OrderAmended {
                price,
                qty,
                remaining,
                ..
            } => {
                let mut p = o
                    .retiring
                    .take()
                    .or_else(|| o.pending.take())
                    .context("unexpected amend")?;
                let expected = AmendOrder {
                    user_id,
                    order_id,
                    price,
                    qty,
                };
                ensure!(
                    p.command == expected && qty > o.filled && qty - o.filled == remaining,
                    "amend mismatch"
                );
                o.price = price;
                o.qty = qty;
                o.terms = p.terms.take().context("missing terms")?;
                done = Some(p);
                None
            }
            OrderRejected { reason, .. } => {
                done = o.retiring.take().or_else(|| o.pending.take());
                let Some(p) = &done else {
                    return Ok(());
                };
                match p.command {
                    CancelOrder { .. } => return Ok(()),
                    AmendOrder { .. } => None,
                    _ => {
                        ensure!(o.filled == 0, "reject after trade");
                        if matches!(
                            reason,
                            RejectReason::ContractNotOpen | RejectReason::ContractDelisted
                        ) && self
                            .receipt((user_id, p.client_id))
                            .is_some_and(|r| r.uncertain)
                        {
                            return Ok(());
                        }
                        Some(End::Rejected(reason))
                    }
                }
            }
        };
        let closing = end.is_some();
        let completed = [
            done.as_ref(),
            o.pending.as_ref().filter(|_| closing),
            o.retiring.as_ref().filter(|_| closing),
        ];
        for p in completed.into_iter().flatten() {
            let key = (user_id, p.client_id);
            let mut r = self.receipt(key).context("missing receipt")?;
            r.settled_seq = Some(e.seq);
            self.changes.values.receipts.insert(key, r);
        }
        self.finish(user_id, account, o, Some(e), end)
    }
}
