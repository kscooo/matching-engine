use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::{ActivateVersionRequest, ActivationReply, GetVersionRequest};
use match_raft::{BASELINE, SUPPORTED, Versions};
use tonic::{Code, Status, transport::Channel};

use super::*;

pub(super) type Admin = UpgradeAdminClient<Channel>;

pub(super) async fn dial(n: &MultiRaftNode) -> Admin {
    let bind = "127.0.0.1:0".parse().unwrap();
    let (addr, _) = n.serve_upgrade(bind).await.unwrap();
    Admin::connect(format!("http://{addr}")).await.unwrap()
}

pub(super) async fn activate(
    admin: &mut Admin,
    target: Versions,
) -> Result<ActivationReply, Status> {
    let req = ActivateVersionRequest {
        group_id: 1,
        target: Some(target),
        expected_activation_index: 0,
    };
    Ok(admin.activate_version(req).await?.into_inner())
}

pub(super) async fn ready(admin: &mut Admin) -> ActivationReply {
    let req = GetVersionRequest { group_id: 1 };
    let supported = |m: &match_api::proto::MemberVersion| m.ready && m.supported == Some(SUPPORTED);
    loop {
        if let Ok(reply) = admin.get_version(req).await {
            let state = reply.into_inner();
            if state.members.len() == 5 && state.members.iter().all(supported) {
                return state.current.unwrap();
            }
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upgrade_checks_all_replicas_and_retries_across_elections() {
    let (net, mq) = (Net::new(), Mq::new());
    let roles = [Voter, Voter, Voter, SnapshotLearner, MarketDataLearner];
    let nodes = net.start(roles, manual, |_| mq.clone()).await;
    let mut admin = dial(&nodes[3]).await;
    let before = timeout(WAIT, ready(&mut admin)).await.unwrap();
    assert_eq!(before.active, Some(BASELINE));
    let all = groups(&nodes);
    let [old, next, _] = ring(&all).await;
    let index = all[old].applied();
    let [mut engine, mut log, mut snapshot] = [SUPPORTED; 3];
    engine.engine += 1;
    log.log += 1;
    snapshot.snapshot += 1;
    for target in [engine, log, snapshot] {
        assert!(activate(&mut admin, target).await.is_err());
    }
    assert_eq!(all[old].applied(), index);
    net.isolate(5);
    let req = GetVersionRequest { group_id: 1 };
    let reports = admin.get_version(req).await.unwrap().into_inner();
    assert!(reports.members.iter().any(|m| m.node_id == 5 && !m.ready));
    net.heal(5);
    timeout(WAIT, ready(&mut admin)).await.unwrap();
    let active = activate(&mut admin, SUPPORTED).await.unwrap();
    assert_eq!(active.active, Some(SUPPORTED));
    assert_eq!(active.activation_index == 0, SUPPORTED == BASELINE);
    let trigger = all[old].raft.trigger();
    trigger.transfer_leader(all[next].node_id).await.unwrap();
    all[next].leads().await;
    assert_eq!(timeout(WAIT, ready(&mut admin)).await.unwrap(), active);
    assert_eq!(activate(&mut admin, SUPPORTED).await.unwrap(), active);
    let err = activate(&mut admin, Versions::default()).await.unwrap_err();
    assert!(matches!(err.code(), Code::InvalidArgument | Code::Aborted));
    finish(nodes, &mq).await;
}
