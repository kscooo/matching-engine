use std::{env, fs::File, io};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;

use crate::config::{LogId, NodeId};

pub(crate) type BuildId = [u8; 32];

pub(crate) async fn build_id() -> io::Result<BuildId> {
    static ID: OnceCell<BuildId> = OnceCell::const_new();
    let read = || {
        let mut hash = Sha256::new();
        io::copy(&mut File::open(env::current_exe()?)?, &mut hash)?;
        Ok(hash.finalize().into())
    };
    ID.get_or_try_init(|| async { tokio::task::spawn_blocking(read).await? })
        .await
        .copied()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activation {
    pub version: u32,
    pub index: u64,
    pub build_id: BuildId,
}

impl Default for Activation {
    fn default() -> Self {
        Self {
            version: 1,
            index: 0,
            build_id: [0; 32],
        }
    }
}

impl Activation {
    pub(crate) fn follows(self, current: Self, last: Option<LogId>) -> bool {
        self == current
            || (self.index > last.map_or(0, |id| id.index) && self.version > current.version)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionReport {
    pub node_id: NodeId,
    pub build_id: BuildId,
    pub active: Activation,
    pub membership: Option<LogId>,
    pub cluster: Option<String>,
}
