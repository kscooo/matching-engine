use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse, VoteRequest,
    VoteResponse,
};
use openraft::{BasicNode, OptionalSend};
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::Config;
use crate::consensus::{LogId, Meta, Raft, Snapshot, TypeConfig, Vote};
use crate::ledger::Shard;

type AppendReply = Result<Option<LogId>, Result<(LogId, Option<Vec<LogId>>), Vote>>;

#[derive(Serialize, Deserialize)]
enum Rpc {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    Install(Vote, Meta, Bytes),
}

pub async fn handle(raft: &Raft, body: Bytes) -> Result<Vec<u8>> {
    let call: Rpc = rmp_serde::from_slice(&body)?;
    Ok(match call {
        Rpc::Append(req) => {
            let result: AppendReply = raft.append_entries(req).await?.map_err(|e| match e {
                AppendError::Conflict { log_id, hint } => Ok((log_id, hint.map(|h| h.log_ids))),
                AppendError::HigherVote(vote) => Err(vote),
            });
            rmp_serde::to_vec(&result)?
        }
        Rpc::Vote(req) => rmp_serde::to_vec(&raft.vote(req).await?)?,
        Rpc::PreVote(req) => rmp_serde::to_vec(&raft.pre_vote(req).await?)?,
        Rpc::Install(vote, meta, snapshot) => rmp_serde::to_vec(
            &raft
                .install_full_snapshot(vote, Snapshot { meta, snapshot })
                .await?,
        )?,
    })
}

pub struct Network {
    pub config: Arc<Config>,
    pub shard: Shard,
}

pub struct Peer {
    client: Client,
    url: String,
}

impl Network {
    fn peer(&self, id: u64) -> Peer {
        let address: SocketAddr = self.config.peers[&id];
        let group = self.config.identity(self.shard);
        Peer {
            client: Client::new(),
            url: format!("http://{address}/raft/{group}/{id}/{}", self.shard),
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Peer;
    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Peer {
        self.peer(target)
    }
    async fn new_heartbeat_client(&mut self, target: u64, _: &BasicNode) -> Peer {
        self.peer(target)
    }
    async fn new_snapshot_client(&mut self, target: u64, _: &BasicNode) -> Peer {
        self.peer(target)
    }
}

impl Peer {
    async fn call<T: DeserializeOwned>(
        &self,
        call: Rpc,
        ttl: Duration,
    ) -> Result<T, Unreachable<TypeConfig>> {
        let body = rmp_serde::to_vec(&call).map_err(|e| Unreachable::new(&e))?;
        let reply = self
            .client
            .post(&self.url)
            .timeout(ttl)
            .body(body)
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| Unreachable::new(&e))?;
        let data = reply.bytes().await.map_err(|e| Unreachable::new(&e))?;
        rmp_serde::from_slice(&data).map_err(|e| Unreachable::new(&e))
    }
}

impl RaftNetworkV2<TypeConfig> for Peer {
    type SnapshotData = Bytes;

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let ttl = if req.entries.is_empty() {
            option.hard_ttl()
        } else {
            Duration::from_secs(4)
        };
        let result: AppendReply = self.call(Rpc::Append(req), ttl).await?;
        Ok(result.map_err(|e| match e {
            Ok((log_id, hint)) => AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            },
            Err(vote) => AppendError::HigherVote(vote),
        }))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(self.call(Rpc::Vote(rpc), option.hard_ttl()).await?)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(self.call(Rpc::PreVote(rpc), option.hard_ttl()).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let rpc = Rpc::Install(vote, snapshot.meta, snapshot.snapshot);
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            reply = self.call(rpc,option.hard_ttl()) => reply.map_err(StreamingError::Unreachable),
        }
    }
}
