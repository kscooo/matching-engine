use match_api::Wire;
use match_api::proto::ContractStatus::{self, Delisted, Pending, Trading};
use match_api::proto::{ContractInfo, ContractRequest};
use tonic::{Code, Status};

use super::listing::{Admin, delist, dial, list, replan};
use super::market_data::{dial as watch, follow, pull, updates};
use super::orders::Desk;
use super::*;

const SECOND: u64 = 1_000_000_000;
const DAY: u64 = 86_400 * SECOND;

fn hours(open_at_ns: u64, close_at_ns: Option<u64>) -> ContractRules {
    ContractRules {
        open_at_ns,
        close_at_ns,
        ..Default::default()
    }
}

async fn info(admin: &Admin, contract_id: u32) -> Result<ContractInfo, Status> {
    let mut admin = admin.clone();
    let response = admin.get_contract(ContractRequest { contract_id }).await?;
    Ok(response.into_inner())
}

async fn status(admin: &Admin, contract: u32, expected: ContractStatus) -> ContractInfo {
    let mut found = None;
    wait_until!({
        found = info(admin, contract).await.ok();
        found.as_ref().is_some_and(|i| i.status() == expected)
    });
    found.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orders_and_market_data_follow_the_trading_hours() {
    let (net, mq) = (Net::new(), Mq::new());
    let roles = [Voter, Voter, Voter, MarketDataLearner];
    let nodes = net.start(roles, plain, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let admin = dial(&nodes[3]).await;
    let mut desk = Desk::open(&orders::dial(&nodes[1]).await).await;
    let market = watch(&nodes[3]).await;
    let open = unix_ns() + SECOND;
    let close = open + 2 * SECOND;
    let rules = hours(open, Some(close));
    let listed = list(&admin, 9, rules.clone()).await.unwrap();
    let planned = info(&admin, 9).await.unwrap();
    assert_eq!(planned.status(), Pending);
    assert_eq!(planned.rules, Some(rules.encode()));
    assert_eq!((planned.revision, planned.last_seq), (listed.log_index, 0));
    wait_until!(group(&nodes[3]).applied() >= listed.log_index);
    let mut feed = updates(&market, 9).await.unwrap();
    let early = desk.ask(9, at(open + 1, order(1, Ask))).await;
    assert_eq!(early, Err(Failure::ContractNotListed));
    assert!(unix_ns() < open);
    assert_eq!(status(&admin, 9, Trading).await.last_seq, 0);
    assert_eq!(desk.ask(9, order(1, Ask)).await, Ok((None, 0, 1)));
    assert_eq!(desk.ask(9, order(2, Ask)).await, Ok((None, 0, 2)));
    assert_eq!(desk.ask(9, order(3, Bid)).await, Ok((None, 1, 3)));
    wait_until!(unix_ns() >= close);
    assert_ne!(info(&admin, 9).await.unwrap().status(), Trading);
    let late = desk.ask(9, at(close - 1, order(4, Bid))).await;
    assert_eq!(late, Err(Failure::ContractNotListed));
    let closed = status(&admin, 9, Delisted).await;
    g.settle(&nodes).await;
    let events = mq.of(9);
    assert_eq!(events.len() as u64, closed.last_seq);
    assert!(events.last().unwrap().timestamp_ns >= close);
    assert_eq!(mq.only("cancel"), ["cancel 2 1 ContractDelisted"]);
    let empty = pull(&market, 9).await.unwrap();
    feed.until(empty.seq).await;
    assert_eq!(follow(Depth::default(), &feed.items), empty);
    assert!(empty.asks.is_empty() && empty.bids.is_empty());
    assert_eq!(delist(&admin, 9).await.unwrap().last_seq, closed.last_seq);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_plan_needs_the_current_revision_and_overrules_the_old_timer() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start([Voter], plain, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let admin = dial(&nodes[0]).await;
    let plan = async |revision, open, close| {
        let reply = replan(&admin, 9, hours(open, close), revision).await;
        reply.map(|r| r.log_index).map_err(|e| e.code())
    };
    let revision = async || info(&admin, 9).await.unwrap().revision;
    let (start, end) = (unix_ns() + 3 * DAY, unix_ns() + 4 * DAY);
    for (open, close) in [(start, start), (end, start), (0, unix_ns())] {
        let invalid = plan(0, open, Some(close)).await;
        assert_eq!(invalid, Err(Code::InvalidArgument));
    }
    assert_eq!(plan(77, start, Some(end)).await, Err(Code::AlreadyExists));
    assert_eq!(info(&admin, 9).await.unwrap_err().code(), Code::NotFound);
    let first = plan(0, start, Some(end)).await.unwrap();
    plan(0, start, Some(end)).await.unwrap();
    assert_eq!(revision().await, first);
    let mut other = hours(end, None);
    other.tick_size = 5;
    let other = replan(&admin, 9, other, first).await.unwrap_err();
    assert_eq!(other.code(), Code::AlreadyExists);
    let second = plan(first, end, None).await.unwrap();
    assert_eq!(plan(first, 0, None).await, Err(Code::AlreadyExists));
    let pending = info(&admin, 9).await.unwrap();
    assert_eq!((pending.status(), pending.revision), (Pending, second));
    let close = unix_ns() + SECOND;
    let third = plan(second, 0, Some(close)).await.unwrap();
    assert_eq!(status(&admin, 9, Trading).await.revision, third);
    g.check_on(9, order(1, Ask), None, 0).await;
    assert_eq!(plan(third, end, None).await, Err(Code::AlreadyExists));
    let fourth = plan(third, 0, None).await.unwrap();
    wait_until!(unix_ns() > close);
    g.write(RaftPayload::Delist {
        contract_id: 9,
        timestamp_ns: unix_ns(),
        scheduled: true,
    })
    .await;
    assert_eq!(g.active(), 1);
    plan(fourth, 0, Some(unix_ns() + SECOND)).await.unwrap();
    status(&admin, 9, Delisted).await;
    g.settle(&nodes).await;
    assert_eq!(mq.only("cancel"), ["cancel 1 1 ContractDelisted"]);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_uses_the_logged_time_and_queued_orders_cannot_cross_the_deadline() {
    let (net, mq) = (Net::new(), Mq::new());
    let configure = |opts: &mut GroupOptions| {
        opts.batcher_config.max_batch_wait = Duration::from_secs(2);
    };
    let nodes = net.start([Voter], configure, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let admin = dial(&nodes[0]).await;
    let (open, close) = (unix_ns() - SECOND, unix_ns() + SECOND);
    list(&admin, 9, hours(open, Some(close))).await.unwrap();
    for (time, cmd, expected) in [
        (open - 1, order(1, Ask), Some(ContractNotOpen)),
        (open, order(2, Ask), None),
        (close - 1, order(3, Ask), None),
        (close, order(4, Bid), Some(ContractNotOpen)),
    ] {
        let result = g.write_batch(9, time, vec![cmd]).await;
        assert_eq!(result[0].reject_reason, expected);
    }
    let mut desk = Desk::open(&orders::dial(&nodes[0]).await).await;
    list(&admin, 10, hours(close, None)).await.unwrap();
    let refused = Err(Failure::ContractNotListed);
    assert_eq!(g.batcher.submit(10, order(1, Ask)).await, refused);
    desk.push(9, order(5, Bid));
    wait_until!(stats(&nodes[0]).commands_submitted == 1);
    assert!(unix_ns() < close);
    wait_until!(unix_ns() >= close);
    assert_eq!(g.batcher.submit(9, order(6, Bid)).await, refused);
    assert_eq!(stats(&nodes[0]).commands_submitted, 1);
    assert_eq!(desk.reply().await.1, Err(Failure::ContractNotListed));
    wait_until!(g.active() == 0);
    g.settle(&nodes).await;
    assert_eq!(mq.only("cancel").len(), 2);
    assert!(mq.only("trade").is_empty());
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_new_leader_opens_and_closes_without_the_old_leader() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [leader, next, _] = ring(&all).await;
    let admin = dial(&nodes[next]).await;
    let open = unix_ns() + 2 * SECOND;
    let close = open + 2 * SECOND;
    let listed = list(&admin, 9, hours(open, Some(close))).await.unwrap();
    for g in all {
        wait_until!(g.applied() >= listed.log_index);
    }
    let old = all[leader].node_id;
    net.isolate(old);
    status(&admin, 9, Trading).await;
    let mut desk = Desk::open(&orders::dial(&nodes[next]).await).await;
    assert_eq!(desk.ask(9, order(1, Ask)).await, Ok((None, 0, 1)));
    status(&admin, 9, Delisted).await;
    assert!(unix_ns() >= close);
    net.heal(old);
    let new = wait_for_leader(&all[next].raft, WAIT).await.unwrap();
    let g = all[new as usize - 1];
    g.reconnect(old).await;
    g.settle(&nodes).await;
    assert_eq!(mq.only("cancel"), ["cancel 1 1 ContractDelisted"]);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_and_wal_recover_missed_deadlines_and_future_plans() {
    let (net, mq) = (Net::with(&s3::mock().await.0), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let g = group(&voter);
    let admin = dial(&voter).await;
    let (open, close) = (unix_ns() + 2 * SECOND, unix_ns() + 3 * SECOND);
    list(&admin, 7, hours(open, None)).await.unwrap();
    delist(&admin, 7).await.unwrap();
    let gone = info(&admin, 7).await.unwrap();
    let rejected = replan(&admin, 7, hours(open + DAY, None), gone.revision).await;
    assert_eq!(rejected.unwrap_err().code(), Code::AlreadyExists);
    assert_eq!(info(&admin, 7).await.unwrap(), gone);
    list(&admin, 8, hours(0, Some(close))).await.unwrap();
    let future = list(&admin, 9, hours(open + DAY, None)).await.unwrap();
    let applied = g.check_on(8, order(1, Bid), None, 0).await.log_index;
    group(&learner).publish_to(g, applied).await;
    let snapshot = g.snapshot_index().unwrap();
    list(&admin, 10, hours(open, Some(close))).await.unwrap();
    list(&admin, 11, hours(open, None)).await.unwrap();
    let moved = hours(open + 2 * DAY, None);
    let moved = replan(&admin, 9, moved, future.log_index).await.unwrap();
    g.raft.write_blank().await.unwrap();
    stop([voter, learner]).await;
    assert!(unix_ns() < open);
    wait_until!(unix_ns() >= close);
    let voter = net.join(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    let admin = dial(&voter).await;
    assert_eq!(g.snapshot_index(), Some(snapshot));
    let refused = g.try_on(8, order(2, Ask)).await;
    assert_eq!(refused, Err(Failure::ContractNotListed));
    for (contract, last_seq) in [(7, 0), (8, 2), (10, 0)] {
        assert_eq!(status(&admin, contract, Delisted).await.last_seq, last_seq);
    }
    assert_eq!(info(&admin, 7).await.unwrap(), gone);
    let pending = info(&admin, 9).await.unwrap();
    assert_eq!(pending.status(), Pending);
    assert_eq!(pending.revision, moved.log_index);
    g.check_on(11, order(4, Ask), None, 0).await;
    wait_until!(g.pending() == 0);
    assert_eq!(mq.only("cancel"), ["cancel 1 1 ContractDelisted"]);
    finish([voter], &mq).await;
}
