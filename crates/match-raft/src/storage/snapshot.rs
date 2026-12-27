use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::Path;

use bincode::Options;
use bytes::Bytes;
use match_core::BookSnapshot;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::config::{GroupId, Snapshot, SnapshotMeta};
use crate::relay::DownstreamBatch;
use crate::{Activation, Versions, invalid};

const MAGIC: &[u8] = b"MATCH-SNAPSHOT\n";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Header {
    pub activation: Activation,
    pub group_id: GroupId,
    pub confirmed_watermark: u64,
    pub meta: SnapshotMeta,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct State {
    pub books: Vec<BookSnapshot>,
    pub pending: Vec<DownstreamBatch>,
}

pub(crate) fn index_of(snapshot: &Snapshot) -> u64 {
    snapshot.meta.last_log_id.map_or(0, |id| id.index)
}

pub(crate) fn seal(header: &Header, state: &State) -> io::Result<Bytes> {
    let mut data = MAGIC.to_vec();
    bincode::serialize_into(&mut data, header).map_err(invalid)?;
    let mut out = BufWriter::new(zstd::Encoder::new(&mut data, 1)?);
    match header.activation.versions.snapshot {
        1 => bincode::serialize_into(&mut out, state),
        2 => bincode::DefaultOptions::new().serialize_into(&mut out, state),
        _ => return Err(invalid("unsupported snapshot format")),
    }
    .map_err(invalid)?;
    out.into_inner().map_err(|e| e.into_error())?.finish()?;
    let checksum = Sha256::digest(&data);
    data.extend_from_slice(&checksum);
    Ok(data.into())
}

pub(crate) fn open(data: &[u8]) -> io::Result<(Header, &[u8])> {
    let (content, checksum) = data
        .split_last_chunk::<32>()
        .filter(|(content, _)| content.starts_with(MAGIC))
        .ok_or_else(|| invalid("unsupported snapshot format"))?;
    if Sha256::digest(content)[..] != checksum[..] {
        return Err(invalid("snapshot checksum mismatch"));
    }
    let mut state = &content[MAGIC.len()..];
    let header: Header = bincode::deserialize_from(&mut state).map_err(invalid)?;
    let Activation { versions, index } = header.activation;
    if !Versions::LATEST.supports(versions) {
        return Err(invalid("unsupported snapshot format"));
    }
    if (versions == Versions::V1) != (index == 0)
        || index > header.meta.last_log_id.map_or(0, |id| id.index)
    {
        return Err(invalid("invalid snapshot activation"));
    }
    Ok((header, state))
}

pub(crate) fn decode(version: u32, state: &[u8]) -> io::Result<State> {
    let mut input = BufReader::new(zstd::Decoder::with_buffer(state)?);
    let state = match version {
        1 => bincode::deserialize_from(&mut input),
        2 => bincode::DefaultOptions::new().deserialize_from(&mut input),
        _ => return Err(invalid("unsupported snapshot format")),
    }
    .map_err(invalid)?;
    if !input.fill_buf()?.is_empty() {
        return Err(invalid("trailing snapshot bytes"));
    }
    Ok(state)
}

pub(crate) fn parse(data: Bytes) -> io::Result<(Header, Snapshot)> {
    let (header, _) = open(&data)?;
    let meta = header.meta.clone();
    let snapshot = data;
    Ok((header, Snapshot { meta, snapshot }))
}

pub(crate) fn load(path: &Path, supported: Versions) -> io::Result<Option<Snapshot>> {
    match fs::read(path) {
        Ok(data) => {
            let (header, snapshot) = parse(data.into())?;
            supported.check(header.activation.versions)?;
            Ok(Some(snapshot))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn persist(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = path.parent().expect("file in node directory");
    let mut file = NamedTempFile::new_in(dir)?;
    file.write_all(data)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(dir)?.sync_all()
}
