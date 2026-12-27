use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use match_api::proto::upgrade_admin_client::UpgradeAdminClient;
use match_api::proto::upgrade_admin_server::UpgradeAdmin;
use match_api::proto::{ActivationReply, GroupRequest, GroupVersion, MemberVersion};
use openraft::ReadPolicy;
use openraft::async_runtime::WatchReceiver;
use tokio::time::timeout;
use tonic::{Request, Response, Status, transport::Channel};

use crate::config::{Directory, GroupId, LogId, NodeId, RaftPayload, ServedGroup};
use crate::network::{GrpcRouter, Lane, Rpc};
use crate::version::{Activation, VersionReport};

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
            version: self.version,
            build_id: self.build_id.to_vec(),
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
        Ok((membership, local.active, reports))
    }
}

#[tonic::async_trait]
impl UpgradeAdmin for UpgradeService {
    async fn get_version(&self, request: Request<GroupRequest>) -> Reply<GroupVersion> {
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

    async fn activate_upgrade(&self, request: Request<GroupRequest>) -> Reply<ActivationReply> {
        let id = request.get_ref().group_id;
        let (group, forward) = self.route(id)?;
        if let Some(mut client) = forward {
            return client.activate_upgrade(request).await;
        }
        let _guard = group.upgrade_lock.lock().await;
        let (membership, active, members) = self.inspect(&group).await?;
        let build_id = group.sm.version_report().build_id;
        if active.build_id == build_id
            && members
                .iter()
                .all(|m| m.build_id.is_empty() || m.build_id == build_id)
        {
            return Ok(Response::new(active.reply(id)));
        }
        if let Some(m) = members.iter().find(|m| !m.ready) {
            let reason = format!("node {} not ready for upgrade", m.node_id);
            return Err(Status::failed_precondition(reason));
        }
        if active.version == u32::MAX {
            return Err(Status::out_of_range("version exhausted"));
        }
        let entry = RaftPayload::ActivateUpgrade {
            expected_index: active.index,
            membership,
            build_id,
        };
        let write = group.raft.client_write(entry);
        if !matches!(timeout(TIMEOUT, write).await, Ok(Ok(_))) {
            return Err(Status::unknown("check GetVersion or retry"));
        }
        let active = group.sm.activation();
        if active.build_id != build_id {
            return Err(Status::aborted("membership or activation changed"));
        }
        Ok(Response::new(active.reply(id)))
    }
}
