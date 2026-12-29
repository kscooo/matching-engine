use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, ensure};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use counter_server::ledger::Terminal;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use tokio::task::spawn_blocking;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    bind: SocketAddr,
    db: PathBuf,
}

type Db = Arc<Mutex<Connection>>;

fn store(db: Db, item: Terminal) -> Result<u64> {
    let mut db = db.lock();
    let tx = db.transaction()?;
    let key = (item.shard, i64::try_from(item.push_id)?);
    let body = serde_json::to_string(&item)?;
    let saved: Option<String> = tx
        .query_row(
            "SELECT body FROM terminal WHERE shard=? AND push_id=?",
            key,
            |r| r.get(0),
        )
        .optional()?;
    if let Some(old) = saved {
        ensure!(body == old, "conflicting terminal");
    } else {
        let last: i64 = tx.query_row(
            "SELECT COALESCE(MAX(push_id),0) FROM terminal WHERE shard=?",
            [item.shard],
            |r| r.get(0),
        )?;
        ensure!(key.1.checked_sub(1) == Some(last), "archive gap");
        tx.execute(
            "INSERT INTO terminal VALUES (?,?,?,?)",
            params![item.shard, key.1, item.user_id.to_string(), body],
        )?;
    }
    tx.commit()?;
    Ok(item.push_id)
}

async fn archive(
    State(db): State<Db>,
    Json(item): Json<Terminal>,
) -> Result<Json<u64>, StatusCode> {
    spawn_blocking(move || store(db, item))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map(Json)
        .map_err(|_| StatusCode::CONFLICT)
}

#[derive(Deserialize)]
struct Page {
    after: Option<u64>,
    through: u64,
}

async fn history(
    State(db): State<Db>,
    Path((shard, user)): Path<(u16, u64)>,
    Query(q): Query<Page>,
) -> Result<Json<Vec<Terminal>>, StatusCode> {
    spawn_blocking(move || -> Result<_> {
        let db = db.lock();
        let mut stmt = db.prepare(
            "SELECT body FROM terminal
             WHERE shard=? AND user_id=? AND push_id>? AND push_id<=?
             ORDER BY push_id LIMIT 100",
        )?;
        let rows = stmt.query_map(
            params![
                shard,
                user.to_string(),
                i64::try_from(q.after.unwrap_or_default())?,
                i64::try_from(q.through)?
            ],
            |r| r.get::<_, String>(0),
        )?;
        let items = rows
            .map(|s| Ok(serde_json::from_str(&s?)?))
            .collect::<Result<Vec<Terminal>>>()?;
        Ok(Json(items))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let config: Config = counter_server::settings()?;
    let db = Connection::open(config.db)?;
    db.execute_batch("PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS terminal (shard INTEGER, push_id INTEGER, user_id TEXT, body TEXT NOT NULL, PRIMARY KEY(shard,push_id));
        CREATE INDEX IF NOT EXISTS history ON terminal(shard,user_id,push_id);")?;
    let app = Router::new()
        .route(
            "/terminal",
            post(archive).layer(DefaultBodyLimit::max(256 << 20)),
        )
        .route("/history/{shard}/{user}", get(history))
        .with_state(Arc::new(Mutex::new(db)));
    axum::serve(tokio::net::TcpListener::bind(config.bind).await?, app).await?;
    Ok(())
}
