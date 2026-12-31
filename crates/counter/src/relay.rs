use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures::{StreamExt, stream};
use match_api::proto::contract_admin_client::ContractAdminClient;
use match_api::proto::order_entry_client::OrderEntryClient;
use match_api::proto::order_reply::Result as Outcome;
use match_api::proto::{ContractRequest, ContractStatus, Failure, OrderRequest};
use match_api::{Executed, Wire};
use parking_lot::RwLock;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tokio::time::{Instant, sleep, timeout};
use tonic::transport::{Channel, Endpoint};

use crate::archive::{PAGE, Watermark, digest};
use crate::consensus::Group;
use crate::ledger::{Delivery, Input, Key, Listing, Markets, Output, Pending};
use crate::{Config, now};

pub(super) fn channels(urls: &[String]) -> Result<Vec<Channel>> {
    urls.iter()
        .map(|url| {
            Ok(Endpoint::from_shared(url.clone())?
                .connect_timeout(Duration::from_secs(1))
                .connect_lazy())
        })
        .collect()
}

pub fn watch(
    config: Arc<Config>,
    markets: Arc<RwLock<Markets>>,
    groups: &[Arc<Group>],
) -> Result<()> {
    let admin = channels(&config.admin)?;
    for url in &config.prices {
        Endpoint::from_shared(url.clone())?;
    }
    let wait = Duration::from_millis(config.ttl_ms);
    for (&contract_id, &ceiling) in &config.contracts {
        let mut market = crate::ledger::Market::default();
        if let Some(cfg) = &config.clearing {
            market.funding = cfg.funding.get(&contract_id).copied();
            market.clearing = true;
        }
        markets.write().insert(contract_id, market);
        let targets = admin.clone();
        let store = markets.clone();
        tokio::spawn(async move {
            for channel in targets.iter().cycle() {
                let mut client = ContractAdminClient::new(channel.clone());
                let checked_ns = now();
                let reply =
                    timeout(wait, client.get_contract(ContractRequest { contract_id })).await;
                if let Ok(Ok(response)) = reply {
                    let info = response.into_inner();
                    let delisted = matches!(
                        info.status(),
                        ContractStatus::Closing | ContractStatus::Delisted
                    );
                    if let Some(rules) = info.rules {
                        let listing = Listing {
                            revision: info.revision,
                            risk_revision: info.risk_tiers.as_ref().map_or(0, |v| v.revision),
                            open_at_ns: rules.open_at_ns,
                            close_at_ns: rules.close_at_ns,
                            delisted,
                            delisting: info.delisted_at_ns.zip(info.delisted_seq),
                            last_seq: info.last_seq,
                            timestamp_ns: info.timestamp_ns,
                            ceiling,
                            checked_ns,
                        };
                        store.write().entry(contract_id).or_default().listing = Some(listing);
                    }
                } else {
                    store.write().entry(contract_id).or_default().listing = None;
                }
                sleep((wait / 4).min(Duration::from_millis(200))).await;
            }
        });
        let mut prices = crate::prices::follow(&config.prices, contract_id, wait);
        let store = markets.clone();
        let voters = if config.risk.is_some() && config.voters.contains(&config.node) {
            groups.to_vec()
        } else {
            vec![]
        };
        tokio::spawn(async move {
            while prices.changed().await.is_ok() {
                let sample = *prices.borrow_and_update();
                store.write().entry(contract_id).or_default().price = sample;
                if let Some(p) = sample
                    && let Some(value) = p.risk_mark(now(), wait)
                    && value <= ceiling
                {
                    for g in &voters {
                        g.trigger(p, value);
                    }
                }
            }
            store.write().entry(contract_id).or_default().price = None;
        });
    }
    Ok(())
}

async fn submit(
    channel: Channel,
    key: Key,
    item: Pending,
    contract_id: u32,
    risk_revision: u64,
) -> Delivery {
    let mut client = OrderEntryClient::new(channel);
    let request = OrderRequest {
        request_id: key.1,
        risk_revision,
        contract_id,
        command: item.command.encode(),
    };
    let Ok(reply) = client.submit(stream::iter([request])).await else {
        return Delivery::Unknown;
    };
    let Ok(Some(reply)) = reply.into_inner().message().await else {
        return Delivery::Unknown;
    };
    if reply.request_id != key.1 {
        return Delivery::Unknown;
    }
    match reply.result {
        Some(Outcome::Executed(e)) => {
            Executed::decode(e).map_or(Delivery::Unknown, Delivery::Executed)
        }
        Some(Outcome::Failed(n)) => match Failure::try_from(n) {
            Ok(
                Failure::NoLeader
                | Failure::Busy
                | Failure::QueueTimeout
                | Failure::DownstreamLagging,
            ) => Delivery::Retry(n),
            Ok(Failure::InvalidRequest | Failure::FutureTimestamp | Failure::ContractNotListed) => {
                Delivery::Held(n)
            }
            _ => Delivery::Unknown,
        },
        None => Delivery::Unknown,
    }
}

async fn deliver(group: Arc<Group>, channel: Channel, key: Key, attempt: u64) {
    let Ok(Ok(Output::Send(item, id, revision))) =
        group.submit(Input::Claim { key, attempt }).await
    else {
        return;
    };
    if group.raft.as_leader().is_err() {
        return;
    }
    let outcome = timeout(
        Duration::from_secs(2),
        submit(channel, key, item, id, revision),
    )
    .await
    .unwrap_or(Delivery::Unknown);
    let _ = group
        .submit(Input::Reply {
            key,
            attempt: attempt + 1,
            outcome,
        })
        .await;
}

async fn orders(group: Arc<Group>, targets: Vec<Channel>) {
    let mut next = targets.iter().cycle();
    loop {
        sleep(Duration::from_millis(30)).await;
        if group.raft.as_leader().is_err() {
            continue;
        }
        let ready = {
            let ts = now();
            let inner = group.sm.inner.read();
            let state = &inner.state;
            let mut ready = vec![];
            for &key in &inner.pending {
                let receipt = &state.receipts[&key];
                let age = ts.saturating_sub(receipt.sent_ns);
                let eligible = match receipt.delivery {
                    Delivery::Queued => true,
                    Delivery::Retry(_) => age > 250_000_000,
                    Delivery::Executed(e)
                        if e.reject_reason == Some(match_core::RejectReason::StaleOrder) =>
                    {
                        receipt.settled_seq.is_none()
                            && receipt
                                .order_id
                                .and_then(|id| state.users[&key.0].orders.get(&id))
                                .and_then(|o| state.reports.get(&o.contract_id))
                                .is_some_and(|last| last.seq >= e.last_seq)
                    }
                    Delivery::Unknown | Delivery::Sending if age > 2_000_000_000 => receipt
                        .order_id
                        .and_then(|id| state.users[&key.0].orders.get(&id))
                        .and_then(|o| o.pending.as_ref())
                        .is_some_and(|p| !p.amend()),
                    _ => false,
                };
                if eligible {
                    ready.push((key, receipt.attempt));
                }
            }
            ready
        };
        let tasks = ready.into_iter().map(|(key, attempt)| {
            deliver(group.clone(), next.next().unwrap().clone(), key, attempt)
        });
        stream::iter(tasks)
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await;
    }
}

async fn publish(group: &Group, config: &Config, producer: &FutureProducer) -> Result<()> {
    let leader = group.raft.as_leader()?.to_committed_leader_id();
    group.barrier().await?;
    let mut sent = 0;
    let mut confirmed = 0;
    let mut retry = None;
    while group
        .raft
        .as_leader()
        .is_ok_and(|l| l.to_committed_leader_id() == leader)
    {
        let item = {
            let inner = group.sm.inner.read();
            let state = &inner.state;
            if confirmed != state.archived {
                confirmed = state.archived;
                sent = sent.max(confirmed);
                retry = None;
            }
            let end = state.pushed.min(confirmed + 1024);
            if sent > confirmed && sent == end {
                let now = Instant::now();
                if now >= *retry.get_or_insert_with(|| now + Duration::from_secs(5)) {
                    sent = confirmed;
                    retry = None;
                }
            }
            if sent < end {
                Some(
                    state
                        .hot
                        .get(&(sent + 1))
                        .context("missing committed terminal")?
                        .clone(),
                )
            } else {
                None
            }
        };
        let Some(item) = item else {
            sleep(Duration::from_millis(30)).await;
            continue;
        };
        let body = serde_json::to_vec(&item)?;
        let record = FutureRecord::to(&config.archive_kafka.topic)
            .partition(i32::from(group.shard))
            .key(config.cluster.as_str())
            .payload(&body);
        producer
            .send(record, Duration::from_secs(1))
            .await
            .map_err(|(e, _)| e)?;
        sent = item.push_id;
    }
    Ok(())
}

async fn confirm(group: &Group, config: &Config, client: &reqwest::Client) -> Result<()> {
    let after = {
        let inner = group.sm.inner.read();
        if inner.state.hot.is_empty() {
            return Ok(());
        }
        inner.state.archived
    };
    let proof: Watermark = client
        .get(format!("{}/watermark/{}", config.archive, group.shard))
        .query(&[("after", after)])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let through = proof.through;
    ensure!(
        proof.cluster == config.cluster
            && proof.shards == group.shards
            && proof.shard == group.shard
            && proof.after == after
            && (after..=after + PAGE as u64).contains(&through),
        "invalid archive watermark"
    );
    if through == after {
        return Ok(());
    }
    let rows = {
        let inner = group.sm.inner.read();
        let state = &inner.state;
        ensure!(
            state.archived == after && through <= state.pushed,
            "stale archive watermark"
        );
        state
            .hot
            .range(after + 1..=through)
            .map(|(_, t)| t.clone())
            .collect::<Vec<_>>()
    };
    ensure!(
        rows.len() as u64 == through - after && digest(&rows)? == proof.digest,
        "archive content mismatch"
    );
    group
        .submit(Input::Archive { after, through })
        .await?
        .map_err(anyhow::Error::msg)?;
    Ok(())
}

pub fn start(
    config: Arc<Config>,
    group: Arc<Group>,
    producer: FutureProducer,
    client: reqwest::Client,
) -> Result<()> {
    tokio::spawn(orders(group.clone(), channels(&config.orders)?));
    let publisher = group.clone();
    let cfg = config.clone();
    tokio::spawn(async move {
        loop {
            if publisher.raft.as_leader().is_ok()
                && let Err(error) = publish(&publisher, &cfg, &producer).await
            {
                tracing::warn!(shard=publisher.shard, %error, "terminal delivery pending");
                sleep(Duration::from_millis(500)).await;
            }
            sleep(Duration::from_millis(50)).await;
        }
    });
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(100)).await;
            if group.raft.as_leader().is_ok()
                && let Err(error) = confirm(&group, &config, &client).await
            {
                tracing::warn!(shard=group.shard, %error, "terminal confirmation pending");
                sleep(Duration::from_millis(500)).await;
            }
        }
    });
    Ok(())
}
