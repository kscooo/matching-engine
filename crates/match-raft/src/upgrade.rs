use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::{join_all, select_ok};
use futures::{StreamExt, stream};
use match_api::proto::upgrade_admin_server::UpgradeAdmin;
use match_api::proto::{
    ActivationReply, GroupVersion, MemberVersion, UpgradeRequest, UpgradeResult, Versions,
};
use match_core::RULE_VERSIONS;
use openraft::ReadPolicy;
use openraft::async_runtime::WatchReceiver;
use serde::{Deserialize, Serialize};
use tokio::time::timeout;
use tonic::{Request, Response, Status};

use crate::config::{GroupId, NodeId, RaftPayload, ServedGroup};
use crate::network::{GrpcRouter, Lane, Rpc};
use crate::version::{Activation, VersionReport};

const TIMEOUT: Duration = Duration::from_secs(3);
const PARALLEL: usize = 16;

impl Activation {
    fn reply(self, group_id: GroupId) -> ActivationReply {
        ActivationReply {
            group_id,
            version: self.version,
            activation_index: self.index,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Inspection {
    leader: VersionReport,
    members: Vec<MemberVersion>,
}

impl Inspection {
    fn ready(&self) -> bool {
        self.leader.max_supported_version == *RULE_VERSIONS.end()
            && self.members.iter().all(|m| m.ready)
    }
}

impl GrpcRouter {
    pub(crate) async fn versions(&self, id: NodeId, group: GroupId) -> Option<VersionReport> {
        let rpc = self.call(id, Lane::Replication, group, Rpc::Versions, TIMEOUT);
        rpc.await.ok().filter(|p: &VersionReport| p.node_id == id)
    }

    pub(crate) async fn inspect(&self, group: &ServedGroup) -> Result<Inspection, Status> {
        if group.raft.as_leader().is_err() {
            return Err(Status::unavailable("not leader"));
        }
        let read = group.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        if !matches!(timeout(TIMEOUT, read).await, Ok(Ok(_))) {
            return Err(Status::unavailable("no leader"));
        }
        let metrics = group.raft.metrics();
        let members = metrics.borrow_watched().membership_config.clone();
        let local = group.sm.version_report();
        if local.membership.is_none() {
            return Err(Status::unavailable("not initialized"));
        }
        if local.cluster.is_none()
            || members.get_joint_config().len() != 1
            || members.log_id() != &local.membership
        {
            return Err(Status::aborted("membership changing"));
        }
        let group_id = group.sm.group_id();
        let probe = async |id| {
            let peer = if id == local.node_id {
                Some(local.clone())
            } else {
                self.versions(id, group_id).await
            };
            let ready = members.get_node(&id).is_some()
                && peer.as_ref().is_some_and(|p| {
                    p.max_supported_version == local.max_supported_version
                        && p.cluster == local.cluster
                        && p.membership == local.membership
                        && p.active == local.active
                });
            MemberVersion {
                node_id: id,
                voter: members.voter_ids().any(|v| v == id),
                max_supported_version: peer.as_ref().map_or(0, |p| p.max_supported_version),
                version: peer.as_ref().map_or(0, |p| p.active.version),
                activation_index: peer.map_or(0, |p| p.active.index),
                ready,
            }
        };
        let mut ids = group.required_members.clone();
        ids.extend(members.nodes().map(|(&id, _)| id));
        let reports = join_all(ids.into_iter().map(probe)).await;
        Ok(Inspection {
            leader: local,
            members: reports,
        })
    }

    pub(crate) async fn activate(
        &self,
        group: &ServedGroup,
        expected: VersionReport,
        target_version: u32,
    ) -> Result<Activation, Status> {
        let _guard = group.upgrade_lock.lock().await;
        let check = self.inspect(group).await?;
        if check.leader.active.version == target_version {
            return Ok(check.leader.active);
        }
        if check.leader != expected || !check.ready() || !check.leader.accepts(target_version) {
            return Err(Status::failed_precondition("group changed during upgrade"));
        }
        let entry = RaftPayload::ActivateUpgrade {
            expected_index: expected.active.index,
            membership: expected
                .membership
                .ok_or_else(|| Status::unavailable("not initialized"))?,
            target_version,
        };
        let write = group.raft.client_write(entry);
        if !matches!(timeout(TIMEOUT, write).await, Ok(Ok(_))) {
            return Err(Status::unknown("check GetVersions or retry"));
        }
        let active = group.sm.activation();
        if active.version != target_version {
            return Err(Status::aborted("membership or activation changed"));
        }
        Ok(active)
    }
}

#[derive(Clone)]
pub(crate) struct UpgradeService {
    pub router: GrpcRouter,
    pub voters: Arc<BTreeMap<GroupId, BTreeSet<NodeId>>>,
}

impl UpgradeService {
    async fn inspections(&self) -> Vec<(GroupId, Option<Inspection>)> {
        let probe = async |(&id, voters): (&GroupId, &BTreeSet<NodeId>)| {
            let reads = voters.iter().map(|&node| {
                Box::pin(
                    self.router
                        .call(node, Lane::Orders, id, Rpc::InspectUpgrade, TIMEOUT * 3),
                )
            });
            (id, select_ok(reads).await.ok().map(|(check, _)| check))
        };
        stream::iter(self.voters.iter().map(probe))
            .buffered(PARALLEL)
            .collect()
            .await
    }
}

#[tonic::async_trait]
impl UpgradeAdmin for UpgradeService {
    async fn get_versions(&self, _: Request<()>) -> Result<Response<Versions>, Status> {
        let mut groups = BTreeMap::new();
        for (id, check) in self.inspections().await {
            let state = check.map(|c| GroupVersion {
                ready: c.ready(),
                current: Some(c.leader.active.reply(id)),
                leader_id: c.leader.node_id,
                members: c.members,
            });
            groups.insert(id, state.unwrap_or_default());
        }
        Ok(Response::new(Versions { groups }))
    }

    async fn activate_all_groups(
        &self,
        request: Request<UpgradeRequest>,
    ) -> Result<Response<UpgradeResult>, Status> {
        let target_version = request.into_inner().target_version;
        if !RULE_VERSIONS.contains(&target_version) {
            return Err(Status::invalid_argument("unsupported target_version"));
        }
        let mut requests = Vec::new();
        for (id, check) in self.inspections().await {
            let Some(check) = check.filter(|c| c.ready() && c.leader.accepts(target_version))
            else {
                return Err(Status::failed_precondition(format!("group {id} not ready")));
            };
            let node = check.leader.node_id;
            let rpc = Rpc::ActivateUpgrade {
                expected: check.leader,
                target_version,
            };
            requests.push(async move {
                let reply =
                    self.router
                        .call::<Activation>(node, Lane::Orders, id, rpc, TIMEOUT * 4);
                reply.await.map(|active| active.reply(id)).map_err(|_| id)
            });
        }
        let mut result = UpgradeResult {
            total: requests.len() as u32,
            ..Default::default()
        };
        let mut replies = stream::iter(requests).buffered(PARALLEL);
        while let Some(reply) = replies.next().await {
            match reply {
                Ok(active) => result.activations.push(active),
                Err(id) => result.failed.push(id),
            }
        }
        result.success = result.activations.len() as u32;
        Ok(Response::new(result))
    }
}
