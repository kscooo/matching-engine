use std::collections::BTreeMap;
use std::ops::{Range, RangeInclusive};

use serde::{Deserialize, Serialize};

pub const FIRST_RULE_VERSION: u32 = 1;
pub const RULE_VERSIONS: RangeInclusive<u32> = FIRST_RULE_VERSION..=FIRST_RULE_VERSION;

pub use counter_margin::{RiskTier, compile_tiers};

pub type ContractId = u32;
pub type OrderId = u64;
pub type UserId = u64;
pub type Price = i64;
pub type Qty = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Bid = 0,
    Ask = 1,
}

impl Side {
    pub const fn opposite(self) -> Self {
        match self {
            Side::Bid => Side::Ask,
            Side::Ask => Side::Bid,
        }
    }

    pub(crate) fn crosses(self, limit: Price, opposite: Price) -> bool {
        match self {
            Side::Bid => limit >= opposite,
            Side::Ask => limit <= opposite,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    Gtc,
    Ioc,
    Fok,
    PostOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelReason {
    UserRequest,
    IocRemainder,
    SelfTradePrevention,
    OpenOrderLimitExceeded,
    ContractDelisted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectReason {
    InvalidPrice,
    InvalidQty,
    DuplicateOrderId,
    OrderNotFound,
    Unauthorized,
    PostOnlyWouldCross,
    FokInsufficientLiquidity,
    NoCounterpartyLiquidity,
    InvalidSlippage,
    NotionalTooSmall,
    StaleOrder,
    MakerLimitExceeded,
    OpenOrderLimitExceeded,
    ContractDelisted,
    ContractNotOpen,
    StaleRisk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FundingSchedule {
    pub first_ns: u64,
    pub interval_secs: u32,
    pub interest_ppm: i32,
    pub cap_ppm: i32,
}

impl FundingSchedule {
    pub const INTERVAL_SECS: RangeInclusive<u32> = 1..=86_400;

    pub fn valid(self) -> bool {
        Self::INTERVAL_SECS.contains(&self.interval_secs)
            && self.first_ns >= self.interval_ns()
            && (1..=100_000).contains(&self.cap_ppm)
            && self.interest_ppm.unsigned_abs() <= self.cap_ppm as u32
    }

    pub fn interval_ns(self) -> u64 {
        u64::from(self.interval_secs) * 1_000_000_000
    }

    pub fn following(self, at: u64, interval_secs: u32) -> Option<Self> {
        let mut next = Self {
            interval_secs,
            ..self
        };
        next.first_ns = at.checked_add(next.interval_ns())?;
        (next.valid() && next.first_ns < u64::MAX).then_some(next)
    }

    pub fn next(self, after: u64) -> Option<u64> {
        if after < self.first_ns {
            return Some(self.first_ns);
        }
        let step = self.interval_ns();
        after.checked_add(step - (after - self.first_ns) % step)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractRules {
    pub tick_size: Price,
    pub qty_step: Qty,
    pub min_qty: Qty,
    pub max_limit_qty: Qty,
    pub max_market_qty: Qty,
    pub min_notional: u128,
    pub max_slippage_bps: u32,
    pub max_fok_makers: u32,
    pub max_open_orders_per_user: u32,
    #[serde(default)]
    pub max_open_orders_by_user: BTreeMap<UserId, u32>,
    pub open_at_ns: u64,
    pub close_at_ns: Option<u64>,
    #[serde(default)]
    pub funding: Option<FundingSchedule>,
}

impl Default for ContractRules {
    fn default() -> Self {
        Self {
            tick_size: 1,
            qty_step: 1,
            min_qty: 1,
            max_limit_qty: Qty::MAX,
            max_market_qty: Qty::MAX,
            min_notional: 0,
            max_slippage_bps: 9999,
            max_fok_makers: 1_000,
            max_open_orders_per_user: 500,
            max_open_orders_by_user: BTreeMap::new(),
            open_at_ns: 0,
            close_at_ns: None,
            funding: None,
        }
    }
}

impl ContractRules {
    pub fn valid(&self) -> bool {
        self.tick_size > 0
            && self.qty_step > 0
            && self.min_qty > 0
            && self.min_qty.is_multiple_of(self.qty_step)
            && self.min_qty <= self.max_limit_qty.min(self.max_market_qty)
            && self.max_slippage_bps < 10_000
            && self.max_fok_makers > 0
            && self.max_open_orders_per_user > 0
            && self.max_open_orders_by_user.values().all(|&max| max > 0)
            && !self.window().is_empty()
            && self
                .funding
                .is_none_or(|s| s.valid() && s.first_ns >= self.open_at_ns)
    }

    pub fn window(&self) -> Range<u64> {
        self.open_at_ns..self.close_at_ns.unwrap_or(u64::MAX)
    }

    pub(crate) fn max_open_orders(&self, user: UserId) -> u32 {
        let own = self.max_open_orders_by_user.get(&user);
        own.copied().unwrap_or(self.max_open_orders_per_user)
    }

    pub(crate) fn check_price(&self, price: Price) -> Result<(), RejectReason> {
        let valid = price > 0 && price % self.tick_size == 0;
        valid.then_some(()).ok_or(RejectReason::InvalidPrice)
    }

    pub(crate) fn check_qty(
        &self,
        qty: Qty,
        max: Qty,
        reduce_only: bool,
    ) -> Result<(), RejectReason> {
        let min = if reduce_only {
            self.qty_step
        } else {
            self.min_qty
        };
        let valid = (min..=max).contains(&qty) && qty.is_multiple_of(self.qty_step);
        valid.then_some(()).ok_or(RejectReason::InvalidQty)
    }

    pub(crate) fn check_notional(
        &self,
        price: Price,
        qty: Qty,
        reduce_only: bool,
    ) -> Result<(), RejectReason> {
        let valid = reduce_only || price as u128 * u128::from(qty) >= self.min_notional;
        valid.then_some(()).ok_or(RejectReason::NotionalTooSmall)
    }

    pub(crate) fn check_limit(
        &self,
        price: Price,
        qty: Qty,
        reduce_only: bool,
    ) -> Result<(), RejectReason> {
        self.check_price(price)?;
        self.check_qty(qty, self.max_limit_qty, reduce_only)?;
        self.check_notional(price, qty, reduce_only)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MatchCommand {
    PlaceLimit {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        qty: Qty,
        tif: TimeInForce,
        timestamp_ns: u64,
        #[serde(default)]
        reduce_only: bool,
    },
    PlaceMarket {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        qty: Qty,
        slippage_bps: u32,
        price_limit: Option<Price>,
        timestamp_ns: u64,
        #[serde(default)]
        reduce_only: bool,
    },
    CancelOrder {
        order_id: OrderId,
        user_id: UserId,
    },
    AmendOrder {
        order_id: OrderId,
        user_id: UserId,
        price: Price,
        qty: Qty,
        #[serde(default)]
        reduce_only: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchEvent {
    pub contract_id: ContractId,
    pub seq: u64,
    pub timestamp_ns: u64,
    pub kind: EventKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventKind {
    Funding {
        interval_secs: u32,
        interest_ppm: i32,
        cap_ppm: i32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_interval_secs: Option<u32>,
    },
    OrderAccepted {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        resting_qty: Qty,
    },
    OrderRejected {
        order_id: OrderId,
        user_id: UserId,
        reason: RejectReason,
    },
    TradeExecuted {
        maker_order_id: OrderId,
        maker_user_id: UserId,
        taker_order_id: OrderId,
        taker_user_id: UserId,
        taker_side: Side,
        price: Price,
        qty: Qty,
        maker_remaining: Qty,
    },
    OrderCanceled {
        order_id: OrderId,
        user_id: UserId,
        canceled_qty: Qty,
        reason: CancelReason,
    },
    OrderAmended {
        order_id: OrderId,
        user_id: UserId,
        price: Price,
        qty: Qty,
        remaining: Qty,
    },
    RiskTiers {
        revision: u64,
        tiers: Vec<RiskTier>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BookUpdate {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub kind: UpdateKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateKind {
    Trade {
        taker_side: Side,
        price: Price,
        qty: Qty,
    },
    LevelChange {
        side: Side,
        price: Price,
        qty: u128,
        order_count: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Level {
    pub price: Price,
    pub qty: u128,
    pub order_count: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Depth {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}
