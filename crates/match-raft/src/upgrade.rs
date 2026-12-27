use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::upgrade_admin_server::UpgradeAdmin;
use match_api::proto::{
    ActivateVersionRequest, ActivationReply, GetVersionRequest, GroupVersion, MemberVersion,
};
use openraft::ReadPolicy;
use openraft::async_runtime::WatchReceiver;
use tokio::time::timeout;
use tonic::{Request, Response, Status, transport::Channel};

use crate::config::{Directory, GroupId, LogId, NodeId, RaftPayload, ServedGroup};
use crate::network::{GrpcRouter, Lane, Rpc};
use crate::version::{Activation, VersionReport, supports};

type Client = UpgradeAdminClient<Channel>;
type Reply<T> = Result<Response<T>, Status>;
const TIMEOUT: Duration = Duration::from_secs(3);

impl GrpcRouter {
    pub(crate) async fn versions(&self, id: NodeId, group: GroupId) -> Option<VersionReport> {
        let rpc = self.call(id, Lane::Replication, group, Rpc::Versions, TIMEOUT);
        rpc.await.ok().filter(|p: &VersionReport| p.node_id == id)
    }
}

impl Activation {
    fn reply(self, group_id: GroupId) -> ActivationReply {
        ActivationReply {
            group_id,
            active: Some(self.versions),
            activation_index: self.index,
        }
    }
}

#[derive(Clone)]
pub(crate) struct UpgradeService {
    pub directory: Directory,
    pub router: GrpcRouter,
    pub forwards: bool,
}

impl UpgradeService {
    fn route(&self, id: GroupId) -> Result<(Arc<ServedGroup>, Option<Client>), Status> {
        let group = self.directory.groups.read().get(&id).cloned();
        let group = group.ok_or_else(|| Status::not_found("group not hosted here"))?;
        let Err(leader) = group.raft.as_leader() else {
            return Ok((group, None));
        };
        let peer = leader.leader_id.filter(|_| self.forwards);
        let id = peer.ok_or_else(|| Status::unavailable("no leader"))?;
        let channel = self.router.channel(id, Lane::Orders)?;
        Ok((group, Some(Client::new(channel))))
    }

    async fn inspect(
        &self,
        group: &ServedGroup,
    ) -> Result<(LogId, Activation, Vec<MemberVersion>), Status> {
        let read = group.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        if !matches!(timeout(TIMEOUT, read).await, Ok(Ok(_))) {
            return Err(Status::unavailable("no leader"));
        }
        let metrics = group.raft.metrics();
        let members = metrics.borrow_watched().membership_config.clone();
        let local = group.sm.version_report();
        let Some(membership) = local.membership else {
            return Err(Status::unavailable("not initialized"));
        };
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
                self.router.versions(id, group_id).await
            };
            let ready = members.get_node(&id).is_some()
                && peer.as_ref().is_some_and(|p| {
                    p.cluster == local.cluster
                        && p.membership == local.membership
                        && p.active == local.active
                });
            MemberVersion {
                node_id: id,
                voter: members.voter_ids().any(|v| v == id),
                supported: peer.as_ref().map(|p| p.supported),
                active: peer.as_ref().map(|p| p.active.versions),
                activation_index: peer.map_or(0, |p| p.active.index),
                ready,
            }
        };
        let mut ids = group.required_members.clone();
        ids.extend(members.nodes().map(|(&id, _)| id));
        let reports = join_all(ids.into_iter().map(probe)).await;
        Ok((membership, local.active, reports))
    }
}

#[tonic::async_trait]
impl UpgradeAdmin for UpgradeService {
    async fn get_version(&self, request: Request<GetVersionRequest>) -> Reply<GroupVersion> {
        let id = request.get_ref().group_id;
        let (group, forward) = self.route(id)?;
        if let Some(mut client) = forward {
            return client.get_version(request).await;
        }
        let (_, active, members) = self.inspect(&group).await?;
        Ok(Response::new(GroupVersion {
            current: Some(active.reply(id)),
            members,
        }))
    }

    async fn activate_version(
        &self,
        request: Request<ActivateVersionRequest>,
    ) -> Reply<ActivationReply> {
        let id = request.get_ref().group_id;
        let (group, forward) = self.route(id)?;
        if let Some(mut client) = forward {
            return client.activate_version(request).await;
        }
        let req = request.into_inner();
        let Some(target) = req.target else {
            return Err(Status::invalid_argument("missing target"));
        };
        let _guard = group.upgrade_lock.lock().await;
        let (membership, active, members) = self.inspect(&group).await?;
        if active.versions == target {
            return Ok(Response::new(active.reply(id)));
        }
        let expected_index = req.expected_activation_index;
        if expected_index != active.index {
            return Err(Status::aborted("activation changed"));
        }
        if !active.allows(target, expected_index) {
            return Err(Status::invalid_argument("invalid version step"));
        }
        for m in members {
            if !m.ready || !m.supported.is_some_and(|max| supports(max, target)) {
                let reason = format!("node {} not ready for target", m.node_id);
                return Err(Status::failed_precondition(reason));
            }
        }
        let entry = RaftPayload::ActivateVersion {
            expected_index,
            membership,
            target,
        };
        let write = group.raft.client_write(entry);
        if !matches!(timeout(TIMEOUT, write).await, Ok(Ok(_))) {
            return Err(Status::unknown("check GetVersion or retry"));
        }
        let active = group.sm.activation();
        if active.versions != target {
            return Err(Status::aborted("membership or activation changed"));
        }
        Ok(Response::new(active.reply(id)))
    }
}
