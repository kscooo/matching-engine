use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::{ActivationReply, GroupRequest};
use tonic::transport::Channel;
use tonic::{Code, Status};

use super::*;

pub(super) type Admin = UpgradeAdminClient<Channel>;
const GROUP: GroupRequest = GroupRequest { group_id: 1 };

pub(super) async fn dial(n: &MultiRaftNode) -> Admin {
    let bind = "127.0.0.1:0".parse().unwrap();
    let (addr, _) = n.serve_upgrade(bind).await.unwrap();
    Admin::connect(format!("http://{addr}")).await.unwrap()
}

pub(super) async fn activate(admin: &Admin) -> Result<ActivationReply, Status> {
    Ok(admin.clone().activate_upgrade(GROUP).await?.into_inner())
}

pub(super) async fn ready(admin: &mut Admin) -> ActivationReply {
    loop {
        if let Ok(reply) = admin.get_version(GROUP).await {
            let state = reply.into_inner();
            if state.members.len() == 5 && state.members.iter().all(|m| m.ready) {
                return state.current.unwrap();
            }
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upgrade_requires_every_replica_and_increments_once_across_elections() {
    let (net, mq) = (Net::new(), Mq::new());
    let roles = [Voter, Voter, Voter, SnapshotLearner, MarketDataLearner];
    let nodes = net.start(roles, manual, |_| mq.clone()).await;
    let mut admin = dial(&nodes[3]).await;
    let before = timeout(WAIT, ready(&mut admin)).await.unwrap();
    assert_eq!((before.version, before.activation_index), (1, 0));
    let all = groups(&nodes);
    let [old, next, _] = ring(&all).await;
    let index = all[old].applied();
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
    assert_eq!(active.version, before.version + 1);
    assert_eq!(active.activation_index, index + 1);
    assert_eq!(active.build_id.len(), 32);
    let trigger = all[old].raft.trigger();
    trigger.transfer_leader(all[next].node_id).await.unwrap();
    all[next].leads().await;
    assert_eq!(timeout(WAIT, ready(&mut admin)).await.unwrap(), active);
    let index = all[next].applied();
    assert_eq!(activate(&admin).await.unwrap(), active);
    assert_eq!(all[next].applied(), index);
    finish(nodes, &mq).await;
}
