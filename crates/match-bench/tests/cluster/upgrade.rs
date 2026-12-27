use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::{ActivateVersionRequest, ActivationReply, GetVersionRequest, GroupVersion};
use match_raft::{Activation, Versions};
use tonic::transport::Channel;
use tonic::{Code, Status};

use super::listing::{delist, list, replan};
use super::*;

pub(super) type Admin = UpgradeAdminClient<Channel>;

async fn dial(n: &MultiRaftNode) -> Admin {
    let (addr, _) = n
        .serve_upgrade("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    Admin::connect(format!("http://{addr}")).await.unwrap()
}

pub(super) async fn status(admin: &Admin) -> Result<GroupVersion, Status> {
    let reply = admin
        .clone()
        .get_version(GetVersionRequest { group_id: 1 })
        .await?;
    Ok(reply.into_inner())
}

pub(super) async fn activate(
    admin: &Admin,
    target: Versions,
    expected: u64,
) -> Result<ActivationReply, Status> {
    let request = ActivateVersionRequest {
        group_id: 1,
        target: Some(target.into()),
        expected_activation_index: expected,
    };
    Ok(admin.clone().activate_version(request).await?.into_inner())
}

pub(super) async fn ready(admin: &Admin, count: usize) {
    wait_until!(
        status(admin)
            .await
            .is_ok_and(|v| v.members.len() == count && v.members.iter().all(|m| m.ready))
    );
}

fn capped(opts: &mut GroupOptions) {
    manual(opts);
    opts.supported_versions = Versions::V1;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolling_upgrade_checks_every_member_and_survives_leader_transfer() {
    let (net, mq) = (Net::new(), Mq::new());
    let roles = [Voter, Voter, Voter, SnapshotLearner, MarketDataLearner];
    let mut nodes = Vec::from(net.start(roles, capped, |_| mq.clone()).await);
    let all: Vec<_> = nodes.iter().map(group).collect();
    let [old, next, other] = ring(&all).await;
    let first = all[old].check(order(1, Ask), None, 0).await;
    all[old].settle(&nodes).await;
    let admin = dial(&nodes[old]).await;
    ready(&admin, 5).await;
    let before = status(&admin).await.unwrap();
    assert_eq!(before.current.unwrap().active, Some(Versions::V1.into()));
    assert!(
        before
            .members
            .iter()
            .all(|m| m.supported == Some(Versions::V1.into()))
    );
    let restart = async |nodes: &mut Vec<MultiRaftNode>, i: usize| {
        let id = nodes[i].node_id;
        nodes.remove(i).shutdown().await;
        let mut opts = net.opts(roles[i]);
        manual(&mut opts);
        nodes.insert(i, net.join(id, opts, mq.clone()).await);
        group(&nodes[i]).confirm(first).await;
        assert_eq!(
            group(&nodes[i]).state_machine.activation(),
            Activation::default()
        );
    };
    for i in [3, next, other] {
        restart(&mut nodes, i).await;
        ready(&admin, 5).await;
        let error = activate(&admin, Versions::V2, 0).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
    }
    group(&nodes[old])
        .raft
        .trigger()
        .transfer_leader(nodes[next].node_id)
        .await
        .unwrap();
    group(&nodes[next]).leads().await;
    restart(&mut nodes, old).await;
    let admin = dial(&nodes[3]).await;
    ready(&admin, 5).await;
    let error = activate(&admin, Versions::V2, 0).await.unwrap_err();
    assert!(error.message().contains("node 5"), "{error}");
    restart(&mut nodes, 4).await;
    ready(&admin, 5).await;
    net.isolate(5);
    let error = activate(&admin, Versions::V2, 0).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    net.heal(5);
    ready(&admin, 5).await;
    let active = activate(&admin, Versions::V2, 0).await.unwrap();
    assert!(active.activation_index > first);
    assert_eq!(active.active, Some(Versions::V2.into()));
    ready(&admin, 5).await;
    let g = group(&nodes[next]);
    g.check(order(2, Bid), None, 1).await;
    g.settle(&nodes).await;
    for n in &nodes {
        assert_eq!(
            group(n).state_machine.activation().index,
            active.activation_index
        );
    }
    g.raft
        .trigger()
        .transfer_leader(nodes[old].node_id)
        .await
        .unwrap();
    group(&nodes[old]).leads().await;
    ready(&admin, 5).await;
    assert_eq!(activate(&admin, Versions::V2, 0).await.unwrap(), active);
    let mut opts = net.opts(SnapshotLearner);
    capped(&mut opts);
    let stale = net.join(6, opts, mq.clone()).await;
    let error = nodes[old].add_learners(1, [6].into()).await.unwrap_err();
    assert!(
        error.to_string().contains("unsupported versions"),
        "{error}"
    );
    stale.shutdown().await;
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_snapshot_replays_the_activation_and_both_wal_formats_before_the_next_snapshot() {
    let (endpoint, _) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let (admin, listings) = (dial(&voter).await, listing::dial(&voter).await);
    let cmds = [order(1, Ask), order(2, Bid), order(3, Ask)];
    let first = g.send(cmds[0]).await;
    producer.publish_to(g, first).await;
    let baseline = g.stored().await.unwrap();
    let rules = ContractRules::default();
    let before = replan(&listings, 2, rules.clone(), 77).await.unwrap();
    mq.block(true);
    let trade = g.check(cmds[1], None, 1).await;
    let active = activate(&admin, Versions::V2, 0).await.unwrap();
    let index = active.activation_index;
    assert!(index > trade && trade > before.log_index);
    let after = replan(&listings, 3, rules.clone(), 77).await.unwrap_err();
    assert_eq!(after.code(), Code::AlreadyExists);
    let last = g.send(cmds[2]).await;
    assert!(last > index);
    wait_until!(producer.applied() >= last);
    assert_eq!(producer.hash(), g.hash());
    let hash = g.hash();
    assert_eq!(g.pending(), 2);
    assert_eq!(g.stored().await.unwrap(), baseline);
    stop([learner, voter]).await;
    let mut old = net.opts(Voter);
    capped(&mut old);
    let error = refused(&mut node(1), old.clone()).await;
    assert!(
        error.contains("unsupported WAL format") || error.contains("unsupported versions"),
        "{error}"
    );
    std::fs::remove_file(net.file(1, "snapshot.bin")).unwrap();
    mq.block(false);
    let voter = net.join(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    g.confirm(last).await;
    assert_eq!(g.stored().await.unwrap(), baseline);
    assert_eq!(
        g.state_machine.activation(),
        Activation {
            versions: Versions::V2,
            index
        }
    );
    assert_eq!(g.hash(), hash);
    assert_eq!(g.state_machine.rules(2), Some(rules));
    assert_eq!(g.state_machine.rules(3), None);
    assert_eq!(mq.untimed(), expected(&cmds));
    let mut opts = net.opts(SnapshotLearner);
    manual(&mut opts);
    let learner = net.join(2, opts, mq.clone()).await;
    g.reconnect(2).await;
    group(&learner).publish_to(g, last).await;
    let latest = g.stored().await.unwrap();
    assert_ne!(baseline, latest);
    assert_eq!(group(&learner).hash(), hash);
    stop([learner, voter]).await;
    let error = refused(&mut node(1), old).await;
    assert!(error.contains("unsupported versions"), "{error}");
    let voter = net.join(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!(g.stored().await.unwrap(), latest);
    assert_eq!(g.hash(), hash);
    assert_eq!(g.state_machine.activation().index, index);
    let end = g.check(order(4, Bid), None, 1).await;
    g.confirm(end).await;
    let mut opts = net.opts(MarketDataLearner);
    opts.s3_snapshots = None;
    let late = net.join(3, opts, mq.clone()).await;
    voter.add_learners(1, [3].into()).await.unwrap();
    let watch = group(&late);
    watch.confirm(end).await;
    assert_eq!(watch.hash(), g.hash());
    assert_eq!(
        watch.state_machine.activation(),
        g.state_machine.activation()
    );
    assert_eq!(watch.stored().await.unwrap(), latest);
    finish([late, voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_changes_are_conditional_and_cannot_be_reversed() {
    let (net, mq) = (Net::new(), Mq::new());
    let [voter] = net.start([Voter], manual, |_| mq.clone()).await;
    let admin = dial(&voter).await;
    let g = group(&voter);
    for engine in [0, 3] {
        let invalid = Versions {
            engine,
            ..Versions::V1
        };
        assert_eq!(
            activate(&admin, invalid, 0).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let a = Versions {
        log: 2,
        ..Versions::V1
    };
    let b = Versions {
        engine: 2,
        ..Versions::V1
    };
    let (log, engine) = tokio::join!(activate(&admin, a, 0), activate(&admin, b, 0));
    let (applied, stale) = match (log, engine) {
        (Ok(r), Err(e)) | (Err(e), Ok(r)) => (r, e),
        r => panic!("unexpected replies {r:?}"),
    };
    assert_eq!(stale.code(), Code::Aborted);
    assert_eq!(g.state_machine.activation().index, applied.activation_index);
    let both = Versions {
        snapshot: 1,
        ..Versions::V2
    };
    let second = activate(&admin, both, applied.activation_index)
        .await
        .unwrap();
    assert!(second.activation_index > applied.activation_index);
    let err = activate(&admin, Versions::V1, second.activation_index)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let listings = listing::dial(&voter).await;
    let plan = list(&listings, 2, ContractRules::default()).await.unwrap();
    delist(&listings, 2).await.unwrap();
    let original = g.state_machine.contract_info(2).unwrap();
    let rules = ContractRules {
        close_at_ns: Some(u64::MAX - 1),
        ..Default::default()
    };
    let err = replan(&listings, 2, rules, plan.log_index)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    assert_eq!(g.state_machine.contract_info(2).unwrap(), original);
    let current = activate(&admin, Versions::V2, second.activation_index)
        .await
        .unwrap();
    g.raft.write_blank().await.unwrap();
    voter.shutdown().await;
    let voter = open(1, net.opts(Voter), mq.clone()).await;
    group(&voter).leads().await;
    let recovered = status(&dial(&voter).await).await.unwrap();
    assert_eq!(recovered.current, Some(current));
    assert_eq!(
        group(&voter).state_machine.contract_info(2).unwrap(),
        original
    );
    finish([voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incomplete_or_changed_membership_cannot_activate_a_stale_plan() {
    let (net, mq) = (Net::new(), Mq::new());
    let mut opts = net.opts(Voter);
    opts.required_members = [1, 2].into();
    opts.contract_range = 1..=9;
    let mut voter = open(1, opts, mq.clone()).await;
    let mut other = net.opts(Voter);
    other.group_id = 2;
    other.contract_range = 10..=20;
    voter
        .add_contract_group(other, Some(mq.clone()))
        .await
        .unwrap();
    net.serve(&voter).await;
    for id in [1, 2] {
        voter
            .bootstrap_group(id, [1].into(), [].into())
            .await
            .unwrap();
    }
    let g = group(&voter);
    let admin = dial(&voter).await;
    let error = activate(&admin, Versions::V2, 0).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    let metrics = g.raft.metrics();
    let membership = metrics.borrow_watched().membership_config.log_id().unwrap();
    let mut learner = net.opts(SnapshotLearner);
    capped(&mut learner);
    learner.contract_range = 1..=9;
    let first = net.join(2, learner.clone(), mq.clone()).await;
    voter.add_learners(1, [2].into()).await.unwrap();
    ready(&admin, 2).await;
    g.write(RaftPayload::ActivateVersion {
        expected_index: 0,
        membership,
        target: Versions::V2,
    })
    .await;
    let logged = g.applied();
    g.raft.write_blank().await.unwrap();
    wait_until!(group(&first).applied() >= logged);
    assert_eq!(g.state_machine.activation(), Activation::default());
    first.shutdown().await;
    let second = net.join(2, learner.clone(), mq.clone()).await;
    g.reconnect(2).await;
    ready(&admin, 2).await;
    assert_eq!(
        group(&second).state_machine.activation(),
        Activation::default()
    );
    second.shutdown().await;
    learner.supported_versions = Versions::V2;
    let third = net.join(2, learner, mq.clone()).await;
    g.reconnect(2).await;
    ready(&admin, 2).await;
    let active = activate(&admin, Versions::V2, 0).await.unwrap();
    assert!(active.activation_index > logged);
    assert_eq!(
        voter.group(2).unwrap().state_machine.activation(),
        Activation::default()
    );
    finish([third, voter], &mq).await;
}
