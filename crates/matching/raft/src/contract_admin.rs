use std::time::Duration;

use match_api::Wire;
use match_api::proto::contract_admin_client::ContractAdminClient;
use match_api::proto::contract_admin_server::ContractAdmin;
use match_api::proto::{
    ContractInfo, ContractReply, ContractRequest, ListContractRequest, SetFundingIntervalRequest,
    SetRiskTiersRequest,
};
use match_core::{ContractId, ContractRules, FundingSchedule};
use openraft::ReadPolicy;
use openraft::errors::{ClientWriteError, RaftError};
use tokio::time::timeout;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::config::{Directory, GroupId, MatchRaft, RaftPayload};
use crate::network::{GrpcRouter, Lane};
use crate::state_machine::MatchStateMachine;
use crate::unix_ns;

const TIMEOUT: Duration = Duration::from_secs(5);

enum Leader {
    Here(GroupId, MatchRaft),
    There(ContractAdminClient<Channel>),
}

#[derive(Clone)]
pub(crate) struct ContractAdminService {
    pub directory: Directory,
    pub router: Option<GrpcRouter>,
}

impl ContractAdminService {
    fn leader(&self, id: ContractId) -> Result<Leader, Status> {
        let groups = self.directory.groups.read();
        let owner = groups.iter().find(|(_, g)| g.contract_range.contains(&id));
        let (&group_id, group) =
            owner.ok_or_else(|| Status::not_found("no group here takes this contract"))?;
        let Err(forward) = group.raft.as_leader() else {
            return Ok(Leader::Here(group_id, group.raft.clone()));
        };
        let peer = forward.leader_id.zip(self.router.as_ref());
        let channel = peer.and_then(|(peer, router)| router.channel(peer, Lane::Orders).ok());
        let channel = channel.ok_or_else(|| Status::unavailable("no leader"))?;
        Ok(Leader::There(ContractAdminClient::new(channel)))
    }

    async fn contract(
        &self,
        raft: &MatchRaft,
        id: ContractId,
    ) -> Result<MatchStateMachine, Status> {
        let read = timeout(TIMEOUT, raft.ensure_linearizable(ReadPolicy::ReadIndex)).await;
        if !matches!(read, Ok(Ok(_))) {
            return Err(Status::unavailable("no leader"));
        }
        let contracts = self.directory.contracts.read();
        let sm = contracts.get(&id).map(|c| c.sm.clone());
        sm.ok_or_else(|| Status::not_found("the contract was never listed"))
    }
}

async fn write(
    raft: MatchRaft,
    group_id: GroupId,
    payload: RaftPayload,
) -> Result<Response<ContractReply>, Status> {
    let unknown = |e: &dyn ToString| {
        let reason = e.to_string();
        Status::unknown(format!("the outcome is unknown, send it again: {reason}"))
    };
    let interval = matches!(payload, RaftPayload::SetFundingInterval { .. });
    let tiers = matches!(payload, RaftPayload::SetRiskTiers { .. });
    let written = timeout(TIMEOUT, raft.client_write(payload)).await;
    let written = written.map_err(|e| unknown(&e))?.map_err(|e| match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(_)) => {
            Status::unavailable("no leader")
        }
        e => unknown(&e),
    })?;
    let applied = written.response().first();
    let applied = applied.ok_or_else(|| {
        if tiers {
            Status::failed_precondition("stale revision or closed contract")
        } else if interval {
            Status::failed_precondition(
                "funding schedule, revision or next settlement time does not match",
            )
        } else {
            Status::already_exists("the contract is delisted, or listed with another plan")
        }
    })?;
    Ok(Response::new(ContractReply {
        group_id,
        log_index: applied.log_index,
        last_seq: applied.last_seq,
    }))
}

#[tonic::async_trait]
impl ContractAdmin for ContractAdminService {
    async fn list_contract(
        &self,
        request: Request<ListContractRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let (group_id, raft) = match self.leader(contract_id)? {
            Leader::Here(group_id, raft) => (group_id, raft),
            Leader::There(mut client) => return client.list_contract(request).await,
        };
        let timestamp_ns = unix_ns();
        let rules = request.rules.and_then(Wire::decode);
        let rules = rules.filter(|r: &ContractRules| r.valid() && timestamp_ns < r.window().end);
        let list = RaftPayload::List {
            contract_id,
            rules: rules.ok_or_else(|| Status::invalid_argument("invalid contract rules"))?,
            expected_revision: request.expected_revision,
            timestamp_ns,
        };
        write(raft, group_id, list).await
    }

    async fn set_risk_tiers(
        &self,
        request: Request<SetRiskTiersRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let (group_id, raft) = match self.leader(contract_id)? {
            Leader::Here(group_id, raft) => (group_id, raft),
            Leader::There(mut client) => return client.set_risk_tiers(request).await,
        };
        let expected_revision = request.expected_revision;
        if expected_revision == 0 {
            return Err(Status::invalid_argument("expected revision required"));
        }
        let tiers = Vec::<match_core::RiskTier>::decode(request.tiers)
            .ok_or_else(|| Status::invalid_argument("invalid risk tiers"))?;
        match_core::compile_tiers(&tiers).map_err(|e| Status::invalid_argument(e.to_string()))?;
        self.contract(&raft, contract_id).await?;
        write(
            raft,
            group_id,
            RaftPayload::SetRiskTiers {
                contract_id,
                expected_revision,
                tiers,
                timestamp_ns: unix_ns(),
            },
        )
        .await
    }

    async fn set_funding_interval(
        &self,
        request: Request<SetFundingIntervalRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let (group_id, raft) = match self.leader(contract_id)? {
            Leader::Here(group_id, raft) => (group_id, raft),
            Leader::There(mut client) => return client.set_funding_interval(request).await,
        };
        let SetFundingIntervalRequest {
            expected_revision,
            after_ns,
            interval_secs,
            ..
        } = request;
        if expected_revision == 0
            || after_ns == 0
            || !FundingSchedule::INTERVAL_SECS.contains(&interval_secs)
        {
            return Err(Status::invalid_argument("invalid funding interval request"));
        }
        self.contract(&raft, contract_id).await?;
        write(
            raft,
            group_id,
            RaftPayload::SetFundingInterval {
                contract_id,
                expected_revision,
                after_ns,
                interval_secs,
                timestamp_ns: unix_ns(),
            },
        )
        .await
    }

    async fn delist_contract(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let (group_id, raft) = match self.leader(contract_id)? {
            Leader::Here(group_id, raft) => (group_id, raft),
            Leader::There(mut client) => return client.delist_contract(request).await,
        };
        self.contract(&raft, contract_id).await?;
        let delist = RaftPayload::Delist {
            contract_id,
            timestamp_ns: unix_ns(),
            scheduled: false,
        };
        write(raft, group_id, delist).await
    }

    async fn fence_contract(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let (group_id, raft) = match self.leader(contract_id)? {
            Leader::Here(group_id, raft) => (group_id, raft),
            Leader::There(mut client) => return client.fence_contract(request).await,
        };
        self.contract(&raft, contract_id).await?;
        let fence = RaftPayload::Batch {
            contract_id,
            timestamp_ns: unix_ns(),
            commands: Vec::new(),
            risk_revisions: Vec::new(),
        };
        write(raft, group_id, fence).await
    }

    async fn get_contract(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<ContractInfo>, Status> {
        let request = request.into_inner();
        let raft = match self.leader(request.contract_id)? {
            Leader::Here(_, raft) => raft,
            Leader::There(mut client) => return client.get_contract(request).await,
        };
        let sm = self.contract(&raft, request.contract_id).await?;
        let info = sm.contract_info(request.contract_id);
        let info = info.ok_or_else(|| Status::not_found("the contract was never listed"))?;
        Ok(Response::new(info))
    }
}
