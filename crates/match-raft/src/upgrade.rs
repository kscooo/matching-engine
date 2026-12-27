use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::upgrade_admin_server::UpgradeAdmin;
use match_api::proto::{
    self, ActivateVersionRequest, ActivationReply, GetVersionRequest, GroupVersion, MemberVersion,
};
use openraft::ReadPolicy;
use openraft::async_runtime::WatchReceiver;
use tokio::time::timeout;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::config::{Directory, GroupId, LogId, RaftPayload, ServedGroup};
use crate::network::{GrpcRouter, Lane, Rpc};
use crate::version::{Activation, VersionReport, Versions};

const TIMEOUT: Duration = Duration::from_secs(3);

impl From<proto::Versions> for Versions {
    fn from(v: proto::Versions) -> Self {
        Self {
            engine: v.engine,
            log: v.log,
            snapshot: v.snapshot,
        }
    }
}

impl From<Versions> for proto::Versions {
    fn from(v: Versions) -> Self {
        Self {
            engine: v.engine,
            log: v.log,
            snapshot: v.snapshot,
        }
    }
}

fn reply(group_id: GroupId, state: Activation) -> ActivationReply {
    ActivationReply {
        group_id,
        active: Some(state.versions.into()),
        activation_index: state.index,
    }
}

#[derive(Clone)]
pub(crate) struct UpgradeService {
    pub directory: Directory,
    pub router: GrpcRouter,
    pub forwards: bool,
}

impl UpgradeService {
    fn route(
        &self,
        id: GroupId,
    ) -> Result<(Arc<ServedGroup>, Option<UpgradeAdminClient<Channel>>), Status> {
        let group = self.directory.groups.read().get(&id).cloned();
        let group = group.ok_or_else(|| Status::not_found("group not hosted here"))?;
        let Err(leader) = group.raft.as_leader() else {
            return Ok((group, None));
        };
        let id = leader
            .leader_id
            .filter(|_| self.forwards)
            .ok_or_else(|| Status::unavailable("no leader"))?;
        let channel = self.router.channel(id, Lane::Orders)?;
        Ok((group, Some(UpgradeAdminClient::new(channel))))
    }

    async fn current(&self, group: &ServedGroup) -> Result<VersionReport, Status> {
        let read = group.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        if !matches!(timeout(TIMEOUT, read).await, Ok(Ok(_))) {
            return Err(Status::unavailable("no leader"));
        }
        Ok(group.sm.version_report())
    }

    async fn members(
        &self,
        group: &ServedGroup,
        local: &VersionReport,
    ) -> Result<(LogId, Vec<MemberVersion>), Status> {
        let members = group
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        let membership = local
            .membership
            .filter(|id| Some(*id) == *members.log_id())
            .ok_or_else(|| Status::aborted("membership changed, retry"))?;
        if local.cluster.is_none() || members.get_joint_config().len() != 1 {
            return Err(Status::failed_precondition("membership is not stable"));
        }
        let group_id = group.sm.group_id();
        let mut ids = group.required_members.clone();
        ids.extend(members.nodes().map(|(&id, _)| id));
        let probe = |id| {
            let voter = members.voter_ids().any(|v| v == id);
            let joined = members.get_node(&id).is_some();
            async move {
                let remote: Option<VersionReport>;
                let peer = if id == local.node_id {
                    Some(local)
                } else {
                    remote = self
                        .router
                        .call(id, Lane::Replication, group_id, Rpc::Versions, TIMEOUT)
                        .await
                        .ok();
                    remote.as_ref().filter(|peer| peer.node_id == id)
                };
                let ready = joined
                    && peer.is_some_and(|p| {
                        p.cluster == local.cluster
                            && p.membership == local.membership
                            && p.active == local.active
                    });
                MemberVersion {
                    node_id: id,
                    voter,
                    ready,
                    supported: peer.map(|p| p.supported.into()),
                    active: peer.map(|p| p.active.versions.into()),
                    activation_index: peer.map_or(0, |p| p.active.index),
                }
            }
        };
        Ok((membership, join_all(ids.into_iter().map(probe)).await))
    }
}

#[tonic::async_trait]
impl UpgradeAdmin for UpgradeService {
    async fn get_version(
        &self,
        request: Request<GetVersionRequest>,
    ) -> Result<Response<GroupVersion>, Status> {
        let request = request.into_inner();
        let id = request.group_id;
        let (group, forward) = self.route(id)?;
        if let Some(mut client) = forward {
            return client.get_version(request).await;
        }
        let local = self.current(&group).await?;
        let (_, members) = self.members(&group, &local).await?;
        Ok(Response::new(GroupVersion {
            current: Some(reply(id, local.active)),
            members,
        }))
    }

    async fn activate_version(
        &self,
        request: Request<ActivateVersionRequest>,
    ) -> Result<Response<ActivationReply>, Status> {
        let request = request.into_inner();
        let id = request.group_id;
        let (group, forward) = self.route(id)?;
        if let Some(mut client) = forward {
            return client.activate_version(request).await;
        }
        let target = request
            .target
            .map(Versions::from)
            .ok_or_else(|| Status::invalid_argument("missing target"))?;
        let _guard = group.upgrade_lock.lock().await;
        let local = self.current(&group).await?;
        if local.active.versions == target {
            return Ok(Response::new(reply(id, local.active)));
        }
        if request.expected_activation_index != local.active.index {
            return Err(Status::aborted(
                "activation changed, read the current version",
            ));
        }
        if !local.active.versions.can_upgrade_to(target) {
            return Err(Status::invalid_argument(
                "versions must advance one step without downgrades",
            ));
        }
        let (membership, members) = self.members(&group, &local).await?;
        for member in members {
            let id = member.node_id;
            if !member.ready {
                return Err(Status::failed_precondition(format!(
                    "node {id} is unavailable or has not caught up"
                )));
            }
            if !member
                .supported
                .is_some_and(|v| Versions::from(v).supports(target))
            {
                return Err(Status::failed_precondition(format!(
                    "node {id} does not support {target:?}"
                )));
            }
        }
        let entry = RaftPayload::ActivateVersion {
            expected_index: local.active.index,
            membership,
            target,
        };
        if !matches!(
            timeout(TIMEOUT, group.raft.client_write(entry)).await,
            Ok(Ok(_))
        ) {
            return Err(Status::unknown(
                "activation outcome unknown, check GetVersion or retry",
            ));
        }
        let active = group.sm.activation();
        if active.versions != target {
            return Err(Status::aborted("membership or activation changed, retry"));
        }
        Ok(Response::new(reply(id, active)))
    }
}
