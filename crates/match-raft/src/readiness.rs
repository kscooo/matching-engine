use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use futures::future::try_join_all;
use openraft::alias::InstantOf;
use openraft::async_runtime::WatchReceiver;
use openraft::raft::FlushPoint;
use openraft::{Instant, ReadPolicy, Vote};
use serde::de::IgnoredAny;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tonic::{Code, Status};

use crate::config::{Directory, LogId, MatchRaft, NodeId, NodeRole, ServedGroup, TypeConfig};
use crate::network::{GrpcRouter, Lane, Rpc};

const TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) async fn read_index(raft: &MatchRaft) -> Result<LogId, Status> {
    let read = raft.ensure_linearizable(ReadPolicy::ReadIndex);
    match timeout(TIMEOUT, read).await {
        Ok(Ok(id)) => Ok(*id.log_id()),
        _ => Err(Status::unavailable("no quorum")),
    }
}

async fn remote_index(router: &GrpcRouter, leader: NodeId, group: &ServedGroup) -> Option<LogId> {
    let id = group.sm.group_id();
    match router
        .request(leader, Lane::Orders, id, Rpc::ReadIndex)
        .await
    {
        Ok(index) => Some(index),
        Err(e) if e.code() == Code::InvalidArgument => {
            router
                .request::<IgnoredAny>(leader, Lane::Orders, id, Rpc::InspectUpgrade)
                .await
                .ok()?;
            let start = InstantOf::<TypeConfig>::now();
            let metrics = group
                .raft
                .wait(Some(TIMEOUT))
                .metrics(
                    |m| m.last_leader_contact.is_some_and(|t| *t >= start),
                    "heartbeat after leader read",
                )
                .await
                .ok()?;
            metrics.cluster_committed
        }
        Err(_) => None,
    }
}

async fn ready(group: &ServedGroup, router: &GrpcRouter) -> Result<(), ()> {
    let (node, role) = group.identity;
    let raft = &group.raft;
    let leader = raft.metrics().borrow_watched().current_leader.ok_or(())?;
    let index = if node == leader {
        read_index(raft).await.map_err(|_| ())?
    } else {
        remote_index(router, leader, group).await.ok_or(())?
    };
    let vote = Vote::new_committed(index.committed_leader_id().term, leader);
    let target = Some(FlushPoint::new(vote, Some(index)));
    let flushed = raft
        .watch_log_progress()
        .wait_until_ge(&target)
        .await
        .map_err(|_| ())?;
    if flushed.is_none_or(|p| p.vote != vote) {
        return Err(());
    }
    let m = raft
        .wait(Some(TIMEOUT))
        .applied_index_at_least(Some(index.index), "readiness")
        .await
        .map_err(|_| ())?;
    let members = &m.committed_membership_config;
    let voter = members.voter_ids().any(|id| id == node);
    if m.running_state.is_err()
        || m.vote != vote
        || m.current_leader != Some(leader)
        || m.current_term != index.committed_leader_id().term
        || members.get_node(&node).is_none()
        || voter != (role == NodeRole::Voter)
        || node != leader && m.last_leader_contact.is_none_or(|t| t.elapsed() > TIMEOUT)
    {
        return Err(());
    }
    Ok(())
}

async fn probe(directory: Directory, router: GrpcRouter) -> StatusCode {
    let groups: Vec<_> = directory.groups.read().values().cloned().collect();
    let checks = try_join_all(groups.iter().map(|g| ready(g, &router)));
    if !groups.is_empty() && matches!(timeout(TIMEOUT, checks).await, Ok(Ok(_))) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

pub(crate) async fn serve(
    addr: SocketAddr,
    directory: Directory,
    router: GrpcRouter,
) -> anyhow::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(addr).await?;
    let addr = listener.local_addr()?;
    let app = Router::new().route("/ready", get(move || probe(directory, router)));
    let task = tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!(%addr, "readiness server stopped: {e}");
        }
    });
    Ok((addr, task))
}
