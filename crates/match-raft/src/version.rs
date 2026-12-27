use match_api::proto::Versions;
use serde::{Deserialize, Serialize};

use crate::config::{LogId, NodeId};

pub const BASELINE: Versions = Versions {
    engine: 1,
    log: 1,
    snapshot: 1,
};
pub const SUPPORTED: Versions = BASELINE;

pub(crate) fn supports(max: Versions, target: Versions) -> bool {
    (BASELINE.engine..=max.engine).contains(&target.engine)
        && (BASELINE.log..=max.log).contains(&target.log)
        && (BASELINE.snapshot..=max.snapshot).contains(&target.snapshot)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activation {
    pub versions: Versions,
    pub index: u64,
}

impl Default for Activation {
    fn default() -> Self {
        Self {
            versions: BASELINE,
            index: 0,
        }
    }
}

impl Activation {
    pub(crate) fn allows(self, target: Versions, expected: u64) -> bool {
        let from = self.versions;
        self.index == expected
            && target != from
            && supports(target, from)
            && target.engine - from.engine <= 1
            && target.log - from.log <= 1
            && target.snapshot - from.snapshot <= 1
    }

    pub(crate) fn follows(self, current: Self, last: Option<LogId>) -> bool {
        self == current
            || (self.index > last.map_or(0, |id| id.index)
                && self.versions != current.versions
                && supports(self.versions, current.versions))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct VersionReport {
    pub node_id: NodeId,
    pub supported: Versions,
    pub active: Activation,
    pub membership: Option<LogId>,
    pub cluster: Option<String>,
}
