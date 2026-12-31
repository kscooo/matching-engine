use std::fmt::Debug;
use std::fs;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{LogState, OptionalSend, RaftLogReader};
use raft_log::api::raft_log_writer::RaftLogWriter;
use raft_log::codeq::{Decode, Encode, OffsetWriter};
use raft_log::{Config, RaftLog};
use rmp_serde::decode::Error as DecodeError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};

use crate::consensus::{Entry, LogId, TypeConfig, Vote, persist};

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MsgPack<T>(T);

impl<T: Serialize> Encode for MsgPack<T> {
    fn encode<W: io::Write>(&self, mut w: W) -> io::Result<usize> {
        let mut writer = OffsetWriter::new(&mut w);
        rmp_serde::encode::write(&mut writer, &self.0).map_err(io::Error::other)?;
        Ok(writer.offset())
    }
}

impl<T: DeserializeOwned> Decode for MsgPack<T> {
    fn decode<R: io::Read>(r: R) -> io::Result<Self> {
        rmp_serde::from_read(r).map(Self).map_err(|e| match e {
            DecodeError::InvalidMarkerRead(io) | DecodeError::InvalidDataRead(io) => io,
            e => invalid(e),
        })
    }
}

struct Flushed(Option<Box<dyn FnOnce(io::Result<()>) + Send>>);

impl Flushed {
    fn new(done: impl FnOnce(io::Result<()>) + Send + 'static) -> Self {
        Self(Some(Box::new(done)))
    }
}

impl raft_log::Callback for Flushed {
    fn send(mut self, result: io::Result<()>) {
        if let Some(done) = self.0.take() {
            done(result);
        }
    }
}

impl Drop for Flushed {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done(Err(io::Error::other("the WAL writer stopped")));
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct WalTypes;

impl raft_log::Types for WalTypes {
    type LogId = MsgPack<LogId>;
    type LogPayload = MsgPack<Entry>;
    type Vote = MsgPack<Vote>;
    type Callback = Flushed;
    type UserData = MsgPack<String>;

    fn log_index(log_id: &Self::LogId) -> u64 {
        log_id.0.index
    }

    fn payload_size(payload: &Self::LogPayload) -> u64 {
        payload.encode(io::sink()).unwrap_or(0) as u64
    }
}

#[derive(Clone)]
pub(crate) struct LogStore {
    log: Arc<RwLock<RaftLog<WalTypes>>>,
}

impl LogStore {
    pub fn open(dir: &Path, identity: &impl Serialize) -> io::Result<Self> {
        let identity = rmp_serde::to_vec(identity).map_err(io::Error::other)?;
        check_identity(dir, &identity)?;
        let mut config = Config::new(dir.join("wal").to_string_lossy());
        config.wal.flush_batch_wait = Some(Duration::ZERO);
        config.wal.chunk_max_size = Some(64 << 20);
        let mut log = RaftLog::<WalTypes>::open(Arc::new(config))?;
        let chunks = log.stat();
        let wal = &log.config().wal;
        for chunk in chunks.closed_chunks.iter().chain([&chunks.open_chunk]) {
            rewrite(Path::new(&wal.chunk_path(chunk.chunk_id)))?;
        }
        wal.sync_dir()?;
        flush(&mut log)?;
        Ok(Self {
            log: Arc::new(RwLock::new(log)),
        })
    }

    async fn read(&self, start: u64, end: u64, limit: usize) -> io::Result<Vec<Entry>> {
        let log = self.log.read().await;
        let end = end.min(log.log_state().last().map_or(0, |id| id.0.index + 1));
        let mut entries = Vec::new();
        if start >= end {
            return Ok(entries);
        }
        for entry in log.read(start, end) {
            let MsgPack(entry) = entry?.1;

            entries.push(entry);
            if entries.len() >= limit {
                break;
            }
        }
        Ok(entries)
    }
}

fn rewrite(path: &Path) -> io::Result<()> {
    let file = fs::File::options().read(true).write(true).open(path)?;
    let (mut buffer, mut offset) = (vec![0; 1 << 20], 0);
    loop {
        let read = file.read_at(&mut buffer, offset)?;
        if read == 0 {
            return file.sync_all();
        }
        file.write_all_at(&buffer[..read], offset)?;
        offset += read as u64;
    }
}

fn flush(log: &mut RaftLog<WalTypes>) -> io::Result<()> {
    log.flush(true, None)?;
    log.wait_worker_idle()
}

async fn persisted(mut log: OwnedRwLockWriteGuard<RaftLog<WalTypes>>) -> io::Result<()> {
    tokio::task::spawn_blocking(move || flush(&mut log)).await?
}

pub fn pin_policy(dir: &Path, name: &str, identity: Option<&str>) -> io::Result<()> {
    let path = dir.join(format!("{name}.meta"));
    match fs::read_to_string(&path) {
        Ok(stored) if Some(stored.as_str()) == identity => Ok(()),
        Ok(_) => Err(invalid(format!("{name} policy changed"))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            identity.map_or(Ok(()), |s| persist(&path, s.as_bytes()))
        }
        Err(e) => Err(e),
    }
}

fn check_identity(dir: &Path, identity: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let (marker, wal) = (dir.join("group.meta"), dir.join("wal"));
    match fs::read(&marker) {
        Ok(stored) if stored != identity => {
            return Err(invalid(
                "WAL group identity mismatch, the counter topology changed",
            ));
        }
        Ok(_) if !wal.is_dir() => return Err(invalid("missing WAL segment directory")),
        Ok(_) => return Ok(()),
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        Err(_) => {}
    }
    if fs::read_dir(dir)?.next().is_some() {
        return Err(invalid("missing group.meta in non-empty WAL directory"));
    }
    fs::create_dir(wal)?;
    persist(&marker, identity)
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
        let start = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => n.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&n) => n.saturating_add(1),
            Bound::Excluded(&n) => n,
            Bound::Unbounded => u64::MAX,
        };
        self.read(start, end, usize::MAX).await
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        self.read(start, end, 4).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.log.read().await.log_state().vote().map(|v| v.0))
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let log = self.log.read().await;
        let purged = log.log_state().purged().map(|id| id.0);
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: log.log_state().last().map(|id| id.0).or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let mut log = self.log.clone().write_owned().await;
        log.save_vote(MsgPack(*vote))?;
        persisted(log).await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        if let Some(id) = committed {
            let mut log = self.log.clone().write_owned().await;
            log.commit(MsgPack(id))?;
            persisted(log).await?;
        }
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.log.read().await.log_state().committed().map(|id| id.0))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let mut log = self.log.write().await;
        log.append(
            entries
                .into_iter()
                .map(|e| (MsgPack(e.log_id()), MsgPack(e))),
        )?;
        log.flush(true, Some(Flushed::new(move |r| callback.io_completed(r))))?;
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let from = last.map_or(0, |id| id.index + 1);
        let mut log = self.log.write().await;
        if (log.log_state().last()).is_some_and(|id| id.0.index >= from) {
            log.truncate(from)?;
        }
        Ok(())
    }

    async fn purge(&mut self, id: LogId) -> io::Result<()> {
        let mut log = self.log.clone().write_owned().await;
        if (log.log_state().purged()).is_none_or(|purged| purged.0.index < id.index) {
            log.purge(MsgPack(id))?;
            persisted(log).await?;
        }
        Ok(())
    }
}
