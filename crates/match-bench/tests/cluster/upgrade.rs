use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::{ActivationReply, UpgradeRequest};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Channel;
use tonic::{Code, Status};

use super::*;

pub(super) type Admin = UpgradeAdminClient<Channel>;
pub(super) const TARGET: u32 = *match_core::RULE_VERSIONS.end();
const UPGRADE: UpgradeRequest = UpgradeRequest {
    target_version: TARGET,
};

pub(super) async fn dial(n: &MultiRaftNode) -> Admin {
    let voters = group(n)
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .voter_ids()
        .collect();
    let bind = "127.0.0.1:0".parse().unwrap();
    let (addr, _) = n.serve_upgrade(bind, [(1, voters)].into()).await.unwrap();
    Admin::connect(format!("http://{addr}")).await.unwrap()
}

pub(super) async fn activate(admin: &Admin) -> Result<ActivationReply, Status> {
    let result = admin
        .clone()
        .activate_all_groups(UPGRADE)
        .await?
        .into_inner();
    assert_eq!((result.total, result.success), (1, 1));
    assert!(result.failed.is_empty());
    Ok(result.activations.into_iter().next().unwrap())
}

pub(super) async fn ready(admin: &mut Admin) -> ActivationReply {
    loop {
        if let Ok(reply) = admin.get_versions(()).await {
            let state = reply.into_inner().groups.remove(&1).unwrap();
            if state.members.len() == 5 && state.ready {
                return state.current.unwrap();
            }
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upgrade_requires_a_supported_target_and_is_idempotent_across_elections() {
    let (net, mq) = (Net::new(), Mq::new());
    let roles = [Voter, Voter, Voter, SnapshotLearner, MarketDataLearner];
    let nodes = net.start(roles, manual, |_| mq.clone()).await;
    let mut admin = dial(&nodes[3]).await;
    let before = timeout(WAIT, ready(&mut admin)).await.unwrap();
    assert_eq!(
        (before.version, before.activation_index),
        (INITIAL_VERSION, 0)
    );
    let reports = admin.get_versions(()).await.unwrap().into_inner();
    assert!(
        reports.groups[&1]
            .members
            .iter()
            .all(|m| m.max_supported_version == TARGET)
    );
    let all = groups(&nodes);
    let [old, next, _] = ring(&all).await;
    let index = all[old].applied();
    for target_version in [0, TARGET + 1] {
        let err = admin
            .activate_all_groups(UpgradeRequest { target_version })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }
    net.isolate(5);
    let err = activate(&admin).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(all[old].applied(), index);
    net.heal(5);
    timeout(WAIT, ready(&mut admin)).await.unwrap();
    let peer = dial(&nodes[old]).await;
    let (first, second) = tokio::join!(activate(&admin), activate(&peer));
    let active = first.unwrap();
    assert_eq!(active, second.unwrap());
    assert_eq!(active.version, TARGET);
    if TARGET == before.version {
        assert_eq!(active, before);
        assert_eq!(all[old].applied(), index);
    } else {
        assert_eq!(active.activation_index, index + 1);
    }
    let trigger = all[old].raft.trigger();
    trigger.transfer_leader(all[next].node_id).await.unwrap();
    all[next].leads().await;
    assert_eq!(timeout(WAIT, ready(&mut admin)).await.unwrap(), active);
    let index = all[next].applied();
    assert_eq!(activate(&admin).await.unwrap(), active);
    assert_eq!(all[next].applied(), index);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_groups_preflight_and_retry_after_a_remote_commit_fails() {
    let net = Net::new();
    let a = net.join(1, net.opts(Voter), Mq::new()).await;
    let mut opts = net.opts(Voter);
    (opts.group_id, opts.contract_range) = (7, 7..=7);
    let b = net.join(2, opts, Mq::new()).await;
    for n in [&a, &b] {
        n.bootstrap_group(group(n).group_id, [n.node_id].into(), [].into())
            .await
            .unwrap();
        group(n).leads().await;
    }
    let bind = "127.0.0.1:0".parse().unwrap();
    let voters = [(1, [1].into()), (7, [2].into())].into();
    let (addr, _) = a.serve_upgrade(bind, voters).await.unwrap();
    let mut admin = Admin::connect(format!("http://{addr}")).await.unwrap();
    let start = group(&a).applied();
    net.isolate(2);
    let states = admin.get_versions(()).await.unwrap().into_inner().groups;
    assert!(states[&1].ready && !states[&7].ready);
    let err = admin.activate_all_groups(UPGRADE).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(group(&a).applied(), start);
    net.heal(2);

    let remote = net.peers.lock()[&2].addr;
    let proxy = TcpListener::bind(bind).await.unwrap();
    a.router.add_peer(2, proxy.local_addr().unwrap());
    let cut_after_probe = async {
        let (mut client, _) = proxy.accept().await.unwrap();
        net.isolate(2);
        let mut peer = TcpStream::connect(remote).await.unwrap();
        tokio::spawn(async move { tokio::io::copy_bidirectional(&mut client, &mut peer).await });
    };
    let (first, _) = timeout(WAIT, async {
        tokio::join!(admin.activate_all_groups(UPGRADE), cut_after_probe)
    })
    .await
    .unwrap();
    let first = first.unwrap().into_inner();
    assert_eq!((first.total, first.success, first.failed), (2, 1, vec![7]));
    assert_eq!(first.activations[0].group_id, 1);
    let end = start + u64::from(TARGET > INITIAL_VERSION);
    assert_eq!(group(&a).applied(), end);
    assert_eq!(
        group(&b).state_machine.activation().version,
        INITIAL_VERSION
    );

    net.heal(2);
    let retry = admin
        .activate_all_groups(UPGRADE)
        .await
        .unwrap()
        .into_inner();
    assert_eq!((retry.total, retry.success), (2, 2));
    assert!(retry.failed.is_empty());
    assert_eq!(retry.activations[0], first.activations[0]);
    assert_eq!(group(&a).applied(), end);
    let states = admin.get_versions(()).await.unwrap().into_inner().groups;
    assert_eq!(states[&7].leader_id, 2);
    for active in retry.activations {
        assert_eq!(active.version, TARGET);
        assert_eq!(states[&active.group_id].current.as_ref(), Some(&active));
    }
    stop([a, b]).await;
}
