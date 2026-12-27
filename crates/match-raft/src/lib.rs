mod batcher;
mod config;
mod contract_admin;
mod market_data;
pub mod metrics;
mod multi_raft;
pub mod network;
mod order_entry;
mod relay;
mod state_machine;
mod upgrade;
mod version;
mod storage {
    pub(crate) mod log;
    pub(crate) mod s3;
    pub(crate) mod snapshot;
}

use std::time::{SystemTime, UNIX_EPOCH};

pub use batcher::{BatcherConfig, CommandBatcher};
pub use config::{GroupId, MatchRaft, NodeId, NodeRole, RaftPayload, TypeConfig};
pub use match_api::proto::Versions;
pub use multi_raft::{
    ContractGroupHandle, GroupOptions, MultiRaftNode, SnapshotSchedule, check_groups,
    wait_for_leader,
};
pub use network::GrpcRouter;
pub use relay::{DeliveryFuture, DownstreamSink, RelayConfig, Session};
pub use state_machine::MatchStateMachine;
pub use storage::s3::S3Snapshots;
pub use version::{Activation, BASELINE, SUPPORTED};

pub fn unix_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_nanos() as u64
}

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}
