use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use counter_server::archive::{MORE, PAGE, Watermark, digest};
use counter_server::ledger::{Shard, Terminal};
use counter_server::settlement;
use parking_lot::Mutex;
use rdkafka::Message;
use rdkafka::consumer::{CommitMode, Consumer};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Deserialize;
use tokio::task::spawn_blocking;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    bind: SocketAddr,
    db: PathBuf,
    cluster: String,
    shards: Shard,
    topic: String,
    client: BTreeMap<String, String>,
}

struct Archive {
    db: Mutex<Connection>,
    cluster: String,
    shards: Shard,
}

fn decode(shards: Shard, shard: Shard, id: u64, user: &str, body: &str) -> Result<Terminal> {
    let item: Terminal = serde_json::from_str(body)?;
    item.validate(shards)?;
    ensure!(
        item.shard == shard && item.push_id == id && item.user_id.to_string() == user,
        "terminal key mismatch"
    );
    Ok(item)
}

fn open(config: &Config) -> Result<Arc<Archive>> {
    let mut db = Connection::open(&config.db)?;
    db.busy_timeout(Duration::from_secs(5))?;
    let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
    ensure!(mode == "wal", "archive needs a persistent WAL database");
    db.execute_batch("PRAGMA synchronous=FULL;")?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch("
        CREATE TABLE IF NOT EXISTS terminal (shard INTEGER, push_id INTEGER, user_id TEXT, body TEXT NOT NULL, PRIMARY KEY(shard,push_id));
        CREATE INDEX IF NOT EXISTS history ON terminal(shard,user_id,push_id);
        CREATE TABLE IF NOT EXISTS progress (shard INTEGER PRIMARY KEY, cluster TEXT NOT NULL, through INTEGER NOT NULL);
    ")?;
    let count: Shard = tx.query_row("SELECT count(*) FROM progress", [], |r| r.get(0))?;
    if count == 0 {
        let mut watermarks = vec![0; usize::from(config.shards)];
        let mut stmt =
            tx.prepare("SELECT shard,push_id,user_id,body FROM terminal ORDER BY shard,push_id")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let shard: Shard = row.get(0)?;
            let id = row.get(1)?;
            decode(
                config.shards,
                shard,
                id,
                &row.get::<_, String>(2)?,
                &row.get::<_, String>(3)?,
            )?;
            let through = &mut watermarks[usize::from(shard)];
            if id == *through + 1 {
                *through = id;
            }
        }
        for (shard, through) in watermarks.into_iter().enumerate() {
            tx.execute(
                "INSERT INTO progress VALUES (?,?,?)",
                params![shard, config.cluster, through],
            )?;
        }
    } else {
        let valid: Shard = tx.query_row(
            "SELECT count(*) FROM progress WHERE cluster=? AND shard>=0 AND shard<?",
            params![config.cluster, config.shards],
            |r| r.get(0),
        )?;
        ensure!(
            count == config.shards && valid == count,
            "wrong archive cluster or shard count"
        );
    }
    tx.commit()?;
    Ok(Arc::new(Archive {
        db: Mutex::new(db),
        cluster: config.cluster.clone(),
        shards: config.shards,
    }))
}

fn progress(db: &Connection, shard: Shard) -> Result<u64> {
    Ok(db.query_row(
        "SELECT through FROM progress WHERE shard=?",
        [shard],
        |row| row.get(0),
    )?)
}

fn store(archive: &Archive, item: Terminal) -> Result<bool> {
    let mut db = archive.db.lock();
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let shard = item.shard;
    let id = item.push_id;
    let mut through = progress(&tx, shard)?;
    let body = serde_json::to_string(&item)?;
    let saved: Option<(String, String)> = tx
        .query_row(
            "SELECT user_id,body FROM terminal WHERE shard=? AND push_id=?",
            (shard, id),
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((user, old)) = saved {
        let prior = decode(archive.shards, shard, id, &user, &old)?;
        ensure!(
            body == serde_json::to_string(&prior)?,
            "conflicting terminal"
        );
    } else {
        ensure!(id > through, "missing archived terminal");
        tx.execute(
            "INSERT INTO terminal VALUES (?,?,?,?)",
            params![shard, id, item.user_id.to_string(), body],
        )?;
    }
    if id == through + 1 {
        let mut stmt = tx
            .prepare("SELECT push_id FROM terminal WHERE shard=? AND push_id>? ORDER BY push_id")?;
        for next in stmt.query_map((shard, through), |r| r.get::<_, u64>(0))? {
            if next? != through + 1 {
                break;
            }
            through += 1;
        }
        tx.execute(
            "UPDATE progress SET through=? WHERE shard=?",
            (through, shard),
        )?;
    }
    let gap: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM terminal WHERE shard=? AND push_id>?)",
        (shard, through),
        |r| r.get(0),
    )?;
    tx.commit()?;
    Ok(!gap)
}

async fn consume(config: &Config, archive: &Arc<Archive>) -> Result<()> {
    let consumer = settlement::consumer(config.client.clone())?;
    tokio::task::block_in_place(|| -> Result<()> {
        let metadata = consumer.fetch_metadata(Some(&config.topic), Duration::from_secs(2))?;
        let topic = metadata
            .topics()
            .iter()
            .find(|t| t.name() == config.topic && t.error().is_none())
            .context("archive topic unavailable")?;
        ensure!(
            topic.partitions().len() == usize::from(config.shards),
            "archive partition count mismatch"
        );
        for partition in topic.partitions() {
            consumer.fetch_watermarks(&config.topic, partition.id(), Duration::from_secs(2))?;
        }
        Ok(())
    })?;
    consumer.subscribe(&[&config.topic])?;
    loop {
        let record = settlement::next_record(&consumer).await?;
        let item: Terminal = serde_json::from_slice(record.payload().context("empty terminal")?)?;
        ensure!(
            record.topic() == config.topic
                && record.key() == Some(config.cluster.as_bytes())
                && record.partition() == i32::from(item.shard),
            "misrouted terminal"
        );
        item.validate(config.shards)?;
        let db = archive.clone();
        let shard = item.shard;
        let push_id = item.push_id;
        if spawn_blocking(move || store(&db, item))
            .await?
            .with_context(|| {
                format!(
                    "shard {shard} terminal {push_id} at offset {}",
                    record.offset()
                )
            })?
        {
            consumer.commit_message(&record, CommitMode::Sync)?;
        } else {
            tracing::warn!(shard, push_id, "terminal gap, offset held for replay");
        }
    }
}

#[derive(Deserialize)]
struct Cursor {
    after: u64,
}

type Reply<T> = Result<Json<T>, StatusCode>;

async fn watermark(
    State(archive): State<Arc<Archive>>,
    Path(shard): Path<Shard>,
    Query(q): Query<Cursor>,
) -> Reply<Watermark> {
    if shard >= archive.shards || q.after >= 1 << 48 {
        return Err(StatusCode::BAD_REQUEST);
    }
    spawn_blocking(move || -> Result<_> {
        let db = archive.db.lock();
        let through = progress(&db, shard)?.min(q.after + PAGE as u64);
        ensure!(through >= q.after, "archive behind counter");
        let mut stmt = db.prepare(
            "SELECT push_id,user_id,body FROM terminal
            WHERE shard=? AND push_id>? AND push_id<=? ORDER BY push_id",
        )?;
        let mut rows = stmt.query((shard, q.after, through))?;
        let mut items = Vec::new();
        while let Some(row) = rows.next()? {
            let id = row.get(0)?;
            ensure!(id == q.after + items.len() as u64 + 1, "archive gap");
            items.push(decode(
                archive.shards,
                shard,
                id,
                &row.get::<_, String>(1)?,
                &row.get::<_, String>(2)?,
            )?);
        }
        ensure!(
            items.len() as u64 == through - q.after,
            "incomplete archive"
        );
        Ok(Json(Watermark {
            cluster: archive.cluster.clone(),
            shard,
            shards: archive.shards,
            after: q.after,
            through,
            digest: digest(&items)?,
        }))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(failed)
}

fn failed(error: anyhow::Error) -> StatusCode {
    tracing::error!(%error, "archive read failed");
    StatusCode::SERVICE_UNAVAILABLE
}

#[derive(Deserialize)]
struct Page {
    #[serde(default)]
    after: u64,
    through: u64,
    cluster: Option<String>,
    shards: Option<Shard>,
    limit: Option<usize>,
}

async fn history(
    State(archive): State<Arc<Archive>>,
    Path((shard, user)): Path<(Shard, u64)>,
    Query(q): Query<Page>,
) -> Result<impl axum::response::IntoResponse, StatusCode> {
    let limit = q.limit.unwrap_or(PAGE);
    if q.after > q.through
        || !(1..=PAGE).contains(&limit)
        || user % u64::from(archive.shards) != u64::from(shard)
        || q.cluster.is_some_and(|v| v != archive.cluster)
        || q.shards.is_some_and(|n| n != archive.shards)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    spawn_blocking(move || -> Result<_> {
        let db = archive.db.lock();
        ensure!(q.through <= progress(&db, shard)?, "incomplete archive");
        let mut stmt = db.prepare(
            "SELECT push_id,body FROM terminal
             WHERE shard=? AND user_id=? AND push_id>? AND push_id<=?
             ORDER BY push_id LIMIT ?",
        )?;
        let user = user.to_string();
        let mut rows = stmt.query(params![shard, user, q.after, q.through, limit + 1])?;
        let mut items = Vec::new();
        while let Some(row) = rows.next()? {
            items.push(decode(
                archive.shards,
                shard,
                row.get(0)?,
                &user,
                &row.get::<_, String>(1)?,
            )?);
        }
        let more = items.len() > limit;
        items.truncate(limit);
        Ok(([(MORE, if more { "true" } else { "false" })], Json(items)))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(failed)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let config: Config = counter_server::settings()?;
    ensure!(
        !config.cluster.is_empty()
            && config.shards > 0
            && !config.topic.is_empty()
            && ["group.id", "bootstrap.servers"]
                .iter()
                .all(|k| config.client.get(*k).is_some_and(|s| !s.is_empty())),
        "incomplete archive configuration"
    );
    let archive = open(&config)?;
    let app = Router::new()
        .route("/watermark/{shard}", get(watermark))
        .route("/history/{shard}/{user}", get(history))
        .with_state(archive.clone());
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let worker = async {
        while let Err(error) = consume(&config, &archive).await {
            tracing::error!(
                ?error,
                "terminal consumption stopped, rejoining at committed offsets"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        result = server => result??,
        _ = worker => anyhow::bail!("terminal consumer stopped"),
    }
    Ok(())
}
