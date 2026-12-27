use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::{join_all, select_ok};
use futures::{StreamExt, stream};
use match_api::proto::upgrade_admin_server::UpgradeAdmin;
use match_api::proto::{ActivationReply, GroupVersion, MemberVersion, UpgradeResult, Versions};
use openraft::ReadPolicy;
use openraft::async_runtime::WatchReceiver;
use serde::{Deserialize, Serialize};
use tokio::time::timeout;
use tonic::{Request, Response, Status};

use crate::config::{GroupId, NodeId, RaftPayload, ServedGroup};
use crate::network::{GrpcRouter, Lane, Rpc};
use crate::version::{Activation, BuildId, VersionReport};

const TIMEOUT: Duration = Duration::from_secs(3);
const PARALLEL: usize = 16;

impl Activation {
    fn reply(self, group_id: GroupId) -> ActivationReply {
        ActivationReply {
            group_id,
            version: self.version,
            build_id: self.build_id.to_vec(),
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
    fn ready(&self, build: BuildId) -> bool {
        self.leader.build_id == build
            && self.members.iter().all(|m| m.ready)
            && (self.leader.active.build_id == build || self.leader.active.version < u32::MAX)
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
                    p.build_id == local.build_id
                        && p.cluster == local.cluster
                        && p.membership == local.membership
                        && p.active == local.active
                });
            MemberVersion {
                node_id: id,
                voter: members.voter_ids().any(|v| v == id),
                build_id: peer
                    .as_ref()
                    .map(|p| p.build_id.to_vec())
                    .unwrap_or_default(),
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
    ) -> Result<Activation, Status> {
        let _guard = group.upgrade_lock.lock().await;
        let check = self.inspect(group).await?;
        let build_id = expected.build_id;
        if check.leader.build_id == build_id && check.leader.active.build_id == build_id {
            return Ok(check.leader.active);
        }
        if check.leader != expected || !check.ready(build_id) {
            return Err(Status::failed_precondition("group changed during upgrade"));
        }
        let entry = RaftPayload::ActivateUpgrade {
            expected_index: expected.active.index,
            membership: expected
                .membership
                .ok_or_else(|| Status::unavailable("not initialized"))?,
            build_id,
        };
        let write = group.raft.client_write(entry);
        if !matches!(timeout(TIMEOUT, write).await, Ok(Ok(_))) {
            return Err(Status::unknown("check GetVersions or retry"));
        }
        let active = group.sm.activation();
        if active.build_id != build_id {
            return Err(Status::aborted("membership or activation changed"));
        }
        Ok(active)
    }
}

#[derive(Clone)]
pub(crate) struct UpgradeService {
    pub router: GrpcRouter,
    pub voters: Arc<BTreeMap<GroupId, BTreeSet<NodeId>>>,
    pub build_id: BuildId,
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

    async fn activate(
        &self,
        id: GroupId,
        leader: VersionReport,
    ) -> Result<ActivationReply, GroupId> {
        let mut active = leader.active;
        if active.build_id != self.build_id {
            let node = leader.node_id;
            let rpc = Rpc::ActivateUpgrade(leader);
            active = self
                .router
                .call(node, Lane::Orders, id, rpc, TIMEOUT * 4)
                .await
                .map_err(|_| id)?;
        }
        Ok(active.reply(id))
    }
}

#[tonic::async_trait]
impl UpgradeAdmin for UpgradeService {
    async fn get_versions(&self, _: Request<()>) -> Result<Response<Versions>, Status> {
        let mut groups = BTreeMap::new();
        for (id, check) in self.inspections().await {
            let state = check.map(|c| GroupVersion {
                ready: c.ready(self.build_id),
                current: Some(c.leader.active.reply(id)),
                leader_id: c.leader.node_id,
                members: c.members,
            });
            groups.insert(id, state.unwrap_or_default());
        }
        Ok(Response::new(Versions { groups }))
    }

    async fn activate_all_groups(&self, _: Request<()>) -> Result<Response<UpgradeResult>, Status> {
        let mut requests = Vec::new();
        for (id, check) in self.inspections().await {
            let Some(check) = check.filter(|c| c.ready(self.build_id)) else {
                return Err(Status::failed_precondition(format!("group {id} not ready")));
            };
            requests.push(self.activate(id, check.leader));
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
