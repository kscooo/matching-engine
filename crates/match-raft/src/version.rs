use match_core::RULE_VERSIONS;
use serde::{Deserialize, Serialize};

use crate::config::{LogId, NodeId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activation {
    pub version: u32,
    pub index: u64,
}

impl Default for Activation {
    fn default() -> Self {
        Self {
            version: *RULE_VERSIONS.start(),
            index: 0,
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
    pub max_supported_version: u32,
    pub active: Activation,
    pub membership: Option<LogId>,
    pub cluster: Option<String>,
}

impl VersionReport {
    pub(crate) fn accepts(&self, target: u32) -> bool {
        (self.active.version..=self.max_supported_version).contains(&target)
    }
}
