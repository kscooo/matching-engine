use std::io;
use std::sync::atomic::{AtomicU32, Ordering};

use serde::{Deserialize, Serialize};

use crate::config::{LogId, NodeId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Versions {
    pub snapshot: u32,
    pub engine: u32,
    pub log: u32,
}

impl Versions {
    pub const V1: Self = Self {
        snapshot: 1,
        engine: 1,
        log: 1,
    };
    pub const LATEST: Self = Self::V2;
    pub const V2: Self = Self {
        snapshot: 2,
        engine: 2,
        log: 2,
    };

    pub(crate) fn supports(self, target: Self) -> bool {
        (1..=self.snapshot).contains(&target.snapshot)
            && (1..=self.engine).contains(&target.engine)
            && (1..=self.log).contains(&target.log)
    }

    pub(crate) fn can_upgrade_to(self, target: Self) -> bool {
        target != self
            && target.supports(self)
            && target.snapshot - self.snapshot <= 1
            && target.engine - self.engine <= 1
            && target.log - self.log <= 1
    }

    pub(crate) fn check(self, target: Self) -> io::Result<()> {
        if !self.supports(target) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("unsupported versions {target:?}, node supports {self:?}"),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Activation {
    pub versions: Versions,
    pub index: u64,
}

impl Default for Activation {
    fn default() -> Self {
        Self {
            versions: Versions::V1,
            index: 0,
        }
    }
}

impl Activation {
    pub(crate) fn follows(self, current: Self, last_applied: Option<LogId>) -> bool {
        self == current
            || (self.index > last_applied.map_or(0, |id| id.index)
                && self.versions != current.versions
                && self.versions.supports(current.versions))
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct VersionReport {
    pub node_id: NodeId,
    pub supported: Versions,
    pub active: Activation,
    pub membership: Option<LogId>,
    pub cluster: Option<String>,
}

pub(crate) struct Codecs {
    pub supported: Versions,
    log: AtomicU32,
}

impl Codecs {
    pub fn new(supported: Versions) -> io::Result<Self> {
        Versions::LATEST.check(supported)?;
        Ok(Self {
            supported,
            log: AtomicU32::new(Versions::V1.log),
        })
    }

    pub fn log(&self) -> u32 {
        self.log.load(Ordering::Acquire)
    }

    pub fn activate(&self, versions: Versions) -> io::Result<()> {
        self.supported.check(versions)?;
        self.log.store(versions.log, Ordering::Release);
        Ok(())
    }
}
