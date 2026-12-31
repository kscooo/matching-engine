use crate::{InstrumentConfig, Market};
use anyhow::{Context, Result, bail, ensure};
use market_core::{Book, Frame, Series, Trade, history};
use match_api::{
    Wire,
    proto::{
        ContractInfo, ContractRequest, ContractStatus, FillBatch,
        contract_admin_client::ContractAdminClient, market_data_client::MarketDataClient,
    },
};
use match_core::MatchEvent;
use price_api::{Price, PriceStatus};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tonic::{
    Streaming,
    transport::{Channel, Endpoint},
};

const DEADLINE: Duration = Duration::from_millis(800);
type Learner = MarketDataClient<Channel>;
type Admin = ContractAdminClient<Channel>;

fn channel(address: &str) -> Result<Channel> {
    Ok(Endpoint::from_shared(address.to_owned())?
        .connect_timeout(DEADLINE)
        .http2_keep_alive_interval(Duration::from_secs(1))
        .keep_alive_timeout(Duration::from_secs(1))
        .connect_lazy())
}

async fn plan(m: &Market, admin: &mut Admin) -> Result<ContractInfo> {
    let info = timeout(
        DEADLINE,
        admin.get_contract(ContractRequest { contract_id: m.id }),
    )
    .await??
    .into_inner();
    m.view.write().plan = Some(info.clone());
    ensure!(
        matches!(
            info.status(),
            ContractStatus::Trading | ContractStatus::Pending
        ),
        "closed"
    );
    Ok(info)
}

async fn anchor(learner: &mut Learner, id: u32) -> Result<(u64, Streaming<FillBatch>)> {
    let mut stream = learner
        .subscribe_fills(ContractRequest { contract_id: id })
        .await?
        .into_inner();
    let start = stream.message().await?.context("missing fill anchor")?;
    ensure!(start.fills.is_empty(), "bad anchor");
    Ok((start.last_seq, stream))
}

async fn synchronized(
    learner: &mut Learner,
    id: u32,
    target: u64,
) -> Result<(u64, Streaming<FillBatch>)> {
    timeout(DEADLINE, async {
        loop {
            let pair = anchor(learner, id).await?;
            if pair.0 >= target {
                return Ok(pair);
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await?
}

async fn monitor(
    m: &Market,
    mut learner: Learner,
    mut admin: Admin,
    mut watermark: u64,
) -> Result<()> {
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_depth = m.quote.borrow().update_seq;
    loop {
        interval.tick().await;
        let info = plan(m, &mut admin).await?;
        let (current, _) = synchronized(&mut learner, m.id, info.last_seq).await?;
        let applied = m.quote.borrow().update_seq;
        if current != watermark && last_depth == applied {
            let depth = timeout(
                DEADLINE,
                learner.get_depth(ContractRequest { contract_id: m.id }),
            )
            .await??
            .into_inner();
            timeout(DEADLINE, async {
                while m.quote.borrow().update_seq < depth.seq {
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await?;
        }
        last_depth = applied;
        watermark = current;
        m.quote.send_modify(|_| {});
    }
}

async fn fills(m: &Market, start: u64, mut stream: Streaming<FillBatch>) -> Result<()> {
    ensure!(
        m.view.read().trades.cursor.seq <= start,
        "learner behind fills"
    );
    while m.view.read().trades.cursor.seq < start {
        match history::recover(m.history.clone(), m.pool.clone(), m.id, (0, start), false).await {
            Ok(recovered) => {
                m.view.write().trades = recovered;
                break;
            }
            Err(error) => {
                tracing::warn!(id=m.id,%error,"fill catch-up retry");
                sleep(Duration::from_millis(250)).await;
            }
        }
    }
    {
        let mut v = m.view.write();
        v.trades_ready = true;
        let last = v.trades.trades.back().map(|t| (t.price, t.timestamp_ns));
        if let Some(book) = v.book.as_mut()
            && book.last.is_none()
        {
            book.last = last.filter(|&(_, t)| t <= book.timestamp_ns);
            m.quote.send_replace(book.local(m.id));
        }
        m.send(Frame::Ready {
            view: Series::Trades,
            ready: true,
        });
    }
    let mut seq = start;
    while let Some(batch) = stream.message().await? {
        let events: Vec<MatchEvent> = Wire::decode(batch.fills).context("unknown fill")?;
        ensure!(
            events.last().is_some_and(|e| e.seq == batch.last_seq),
            "fill boundary"
        );
        let mut v = m.view.write();
        let mut trades = Vec::new();
        for event in events {
            ensure!(
                event.contract_id == m.id && event.seq > seq,
                "out-of-order fill"
            );
            seq = event.seq;
            let trade = Trade::from_event(&event)?.context("non-trade on fills")?;
            let cursor = &mut v.trades.cursor;
            if seq <= cursor.seq {
                continue;
            }
            ensure!(
                event.timestamp_ns >= cursor.time,
                "fill timestamp regression"
            );
            cursor.seq = seq;
            cursor.time = event.timestamp_ns;
            v.trades.trade(trade.clone());
            trades.push(trade);
        }
        if let Some(t) = trades.last() {
            if let Some(book) = v.book.as_mut()
                && t.timestamp_ns <= book.timestamp_ns
                && book.last.is_none_or(|(_, time)| time <= t.timestamp_ns)
            {
                book.last = Some((t.price, t.timestamp_ns));
                m.quote.send_replace(book.local(m.id));
            }
            m.send(Frame::Trades { trades });
        }
    }
    bail!("fills ended")
}

async fn session(m: &Market, url: &str, admin: &str) -> Result<()> {
    let mut admin = Admin::new(channel(admin)?);
    let mut learner = Learner::new(channel(url)?).max_decoding_message_size(128 * 1024 * 1024);
    let req = ContractRequest { contract_id: m.id };
    let info = plan(m, &mut admin).await?;
    let (start, filled) = synchronized(&mut learner, m.id, info.last_seq).await?;
    let mut updates = timeout(DEADLINE, learner.subscribe(req))
        .await??
        .into_inner();
    let snapshot = timeout(Duration::from_secs(4), learner.get_depth(req))
        .await??
        .into_inner();
    let book = Book::load(snapshot)?;
    let verified = plan(m, &mut admin).await?;
    if verified.last_seq > start {
        synchronized(&mut learner, m.id, verified.last_seq).await?;
    }
    {
        let mut v = m.view.write();
        m.quote.send_replace(book.local(m.id));
        v.book = Some(book);
    }
    let apply = async {
        while let Some(batch) = updates.message().await? {
            let mut v = m.view.write();
            let book = v.book.as_mut().context("offline")?;
            if let Some(delta) = book.update(batch)? {
                m.quote.send_replace(book.local(m.id));
                m.send(Frame::Delta(delta));
            }
        }
        bail!("depth ended")
    };
    tokio::select! {
        result=apply=>result,
        result=fills(m,start,filled)=>result,
        result=monitor(m,learner,admin,start)=>result,
    }
}

pub async fn follow(m: Arc<Market>, inst: InstrumentConfig) {
    let mut i = 0;
    loop {
        let result = session(
            &m,
            &inst.learners[i % inst.learners.len()],
            &inst.admins[(i / inst.learners.len()) % inst.admins.len()],
        )
        .await;
        m.invalidate();
        if let Err(error) = result {
            tracing::warn!(id=m.id,%error,"learner offline");
        }
        if m.view
            .read()
            .plan
            .as_ref()
            .is_some_and(|p| p.status() == ContractStatus::Delisted)
        {
            return;
        }
        i = i.wrapping_add(1);
        sleep(Duration::from_millis(150)).await;
    }
}

fn ready(m: &Market, flag: bool) {
    let mut v = m.view.write();
    if v.prices_ready != flag {
        v.prices_ready = flag;
        m.send(Frame::Ready {
            view: Series::Prices,
            ready: flag,
        });
    }
}

pub async fn prices(m: Arc<Market>, mut rx: watch::Receiver<Option<Price>>) {
    loop {
        let Some(p) = *rx.borrow_and_update() else {
            ready(&m, false);
            if rx.changed().await.is_err() {
                return;
            }
            continue;
        };
        let seen = m.view.read().prices.cursor;
        if p.version() > seen.version() {
            if seen.epoch == p.epoch && seen.seq.checked_add(1) == Some(p.seq) {
                let mut v = m.view.write();
                if matches!(
                    v.prices
                        .cursor
                        .advance(p.epoch, p.seq, p.timestamp_ns, None),
                    Ok(true)
                ) {
                    v.prices.price(p);
                }
            } else {
                ready(&m, false);
                let result = catch_up(&m, &mut rx, p).await;
                if let Err(error) = result {
                    tracing::warn!(id=m.id,%error,"price catch-up retry");
                    sleep(Duration::from_millis(250)).await;
                }
                continue;
            }
        }
        let current = m.view.read().prices.cursor.version();
        ready(
            &m,
            p.status() == PriceStatus::Live && p.version() == current,
        );
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn catch_up(m: &Market, rx: &mut watch::Receiver<Option<Price>>, p: Price) -> Result<()> {
    let load = history::recover(m.history.clone(), m.pool.clone(), m.id, p.version(), true);
    tokio::pin!(load);
    let mut pending = Vec::new();
    let mut agg = loop {
        tokio::select! {
            result=&mut load=>break result?,
            changed=rx.changed(), if pending.len()<4096=>{
                changed?;
                if let Some(next)=*rx.borrow_and_update(){pending.push(next);}
            }
        }
    };
    for next in pending {
        if next.version() <= agg.cursor.version() {
            continue;
        }
        if next.epoch != agg.cursor.epoch || next.seq != agg.cursor.seq + 1 {
            break;
        }
        agg.cursor
            .advance(next.epoch, next.seq, next.timestamp_ns, None)?;
        agg.price(next);
    }
    m.view.write().prices = agg;
    Ok(())
}
