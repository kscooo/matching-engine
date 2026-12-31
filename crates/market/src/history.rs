use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use match_core::MatchEvent;
use price_api::{Price, now_ns};
use prost::Message as ProtoMessage;
use rdkafka::{
    ClientConfig, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    message::Headers,
};
use serde::Deserialize;
pub use sqlx::PgPool;
use sqlx::{Postgres, Row, Transaction, postgres::PgPoolOptions};

use crate::{Aggregate, Bar, Cursor, Kind, MINUTE, PERIODS, RETAIN, TRADES, Trade};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct History {
    pub postgres: String,
    pub brokers: String,
    pub events: String,
    pub prices: String,
    pub partitions: u32,
    pub group: String,
}

impl History {
    pub fn pool(&self) -> Result<PgPool> {
        ensure!(
            self.events != self.prices
                && !self.group.is_empty()
                && (1..=i32::MAX as u32).contains(&self.partitions),
            "invalid history configuration"
        );
        Ok(PgPoolOptions::new()
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(2))
            .connect_lazy(&self.postgres)?)
    }

    pub fn topic(&self, prices: bool) -> &str {
        if prices { &self.prices } else { &self.events }
    }
}

pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub updates: BTreeMap<u32, Vec<Update>>,
}

pub enum Update {
    Event(MatchEvent),
    Price(Price, Option<(u64, u64)>),
}

impl Update {
    pub fn advance(&self, cursor: &mut Cursor) -> Result<bool> {
        match self {
            Self::Event(e) => cursor.advance(0, e.seq, e.timestamp_ns, None),
            Self::Price(p, prev) => cursor.advance(p.epoch, p.seq, p.timestamp_ns, *prev),
        }
    }

    fn append(self, agg: &mut Aggregate) -> Result<()> {
        if !self.advance(&mut agg.cursor)? {
            return Ok(());
        }
        match self {
            Self::Event(e) => {
                if let Some(t) = Trade::from_event(&e)? {
                    agg.trade(t);
                }
            }
            Self::Price(p, _) => agg.price(p),
        }
        Ok(())
    }
}

impl Record {
    pub fn decode<M: Message>(config: &History, msg: &M) -> Result<Self> {
        let mut updates: BTreeMap<u32, Vec<Update>> = BTreeMap::new();
        let payload = msg.payload().context("missing payload")?;
        if msg.topic() == config.prices {
            let p = Price::decode(payload)?;
            ensure!(
                p.epoch > 0
                    && p.seq > 0
                    && (p.contract_id % config.partitions) as i32 == msg.partition(),
                "invalid price routing"
            );
            let prev = msg
                .headers()
                .and_then(|h| h.iter().find(|item| item.key == "previous"))
                .and_then(|h| h.value);
            let prev = if let Some(raw) = prev {
                ensure!(raw.len() == 16, "invalid predecessor");
                Some((
                    u64::from_be_bytes(raw[..8].try_into()?),
                    u64::from_be_bytes(raw[8..].try_into()?),
                ))
            } else {
                ensure!(p.seq > 1, "missing price term predecessor");
                None
            };
            updates.insert(p.contract_id, vec![Update::Price(p, prev)]);
        } else {
            ensure!(
                msg.topic() == config.events && msg.partition() == 0,
                "invalid report routing"
            );
            for e in match_api::EventBatch::decode(payload)?.events {
                ensure!(e.seq > 0, "invalid report sequence");
                updates
                    .entry(e.contract_id)
                    .or_default()
                    .push(Update::Event(e));
            }
        }
        Ok(Self {
            topic: msg.topic().to_owned(),
            partition: msg.partition(),
            offset: msg.offset(),
            updates,
        })
    }
}

pub async fn prepare(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(727004965)")
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(include_str!("schema.sql"))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

type Tx<'a> = Transaction<'a, Postgres>;

async fn load_cursor(tx: &mut Tx<'_>, topic: &str, id: u32) -> Result<Cursor> {
    let value: Option<String> =
        sqlx::query_scalar("SELECT cursor_data FROM market_cursor WHERE topic=$1 AND contract=$2")
            .bind(topic)
            .bind(i64::from(id))
            .fetch_optional(&mut **tx)
            .await?;
    Ok(value
        .map(|json| serde_json::from_str(&json))
        .transpose()?
        .unwrap_or_default())
}

async fn store(tx: &mut Tx<'_>, record: &Record, id: u32, updates: &[Update]) -> Result<()> {
    let topic = &record.topic;
    let mut cursor = load_cursor(tx, topic, id).await?;
    let mut minutes: BTreeMap<(Kind, u64), Bar> = BTreeMap::new();
    let mut trades = Vec::new();
    let mut ids = Vec::new();
    for update in updates {
        if !update.advance(&mut cursor)? {
            continue;
        }
        let bars = match update {
            Update::Event(e) => {
                let Some(t) = Trade::from_event(e)? else {
                    continue;
                };
                ids.push(t.seq.to_be_bytes().to_vec());
                trades.push(serde_json::to_string(&t)?);
                vec![t.bar()]
            }
            Update::Price(p, _) => Bar::prices(*p),
        };
        for b in bars {
            minutes
                .entry((b.kind, b.minute))
                .and_modify(|old| old.merge(&b))
                .or_insert(b);
        }
    }
    if !trades.is_empty() {
        sqlx::query("INSERT INTO market_trades(topic,contract,seq,data)
            SELECT $1,$2,seq,data FROM UNNEST($3::bytea[],$4::text[]) AS t(seq,data) ON CONFLICT DO NOTHING")
            .bind(topic).bind(i64::from(id)).bind(ids).bind(trades).execute(&mut **tx).await?;
        sqlx::query("DELETE FROM market_trades WHERE topic=$1 AND contract=$2 AND seq < (
            SELECT seq FROM market_trades WHERE topic=$1 AND contract=$2 ORDER BY seq DESC LIMIT 1 OFFSET $3)")
            .bind(topic).bind(i64::from(id)).bind(TRADES as i64-1).execute(&mut **tx).await?;
    }
    for ((kind, minute), mut bar) in minutes {
        let old: Option<String> = sqlx::query_scalar(
            "SELECT data FROM market_bars WHERE topic=$1 AND contract=$2 AND kind=$3 AND minute=$4",
        )
        .bind(topic)
        .bind(i64::from(id))
        .bind(kind.name())
        .bind(minute as i64)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(data) = old {
            let mut merged: Bar = serde_json::from_str(&data)?;
            merged.merge(&bar);
            bar = merged;
        }
        sqlx::query(
            "INSERT INTO market_bars(topic,partition,contract,kind,minute,data,first_offset,closed)
            VALUES ($1,$2,$3,$4,$5,$6,$7,false) ON CONFLICT(topic,contract,kind,minute)
            DO UPDATE SET data=excluded.data",
        )
        .bind(topic)
        .bind(record.partition)
        .bind(i64::from(id))
        .bind(kind.name())
        .bind(minute as i64)
        .bind(serde_json::to_string(&bar)?)
        .bind(record.offset)
        .execute(&mut **tx)
        .await?;
    }
    sqlx::query("UPDATE market_bars SET closed=true WHERE topic=$1 AND contract=$2 AND NOT closed AND minute<$3")
        .bind(topic).bind(i64::from(id)).bind((cursor.time/MINUTE) as i64).execute(&mut **tx).await?;
    sqlx::query(
        "INSERT INTO market_cursor(topic,contract,cursor_data) VALUES ($1,$2,$3)
        ON CONFLICT(topic,contract) DO UPDATE SET cursor_data=excluded.cursor_data",
    )
    .bind(topic)
    .bind(i64::from(id))
    .bind(serde_json::to_string(&cursor)?)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn ingest(pool: &PgPool, record: &Record) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO market_offsets(topic,partition,next_offset) VALUES ($1,$2,0) ON CONFLICT DO NOTHING")
        .bind(&record.topic).bind(record.partition).execute(&mut *tx).await?;
    let next: i64 = sqlx::query_scalar(
        "SELECT next_offset FROM market_offsets WHERE topic=$1 AND partition=$2 FOR UPDATE",
    )
    .bind(&record.topic)
    .bind(record.partition)
    .fetch_one(&mut *tx)
    .await?;
    if record.offset >= next {
        ensure!(record.offset == next, "missing broker offsets at {next}");
        for (&id, updates) in &record.updates {
            store(&mut tx, record, id, updates).await?;
        }
        sqlx::query("UPDATE market_offsets SET next_offset=$3 WHERE topic=$1 AND partition=$2")
            .bind(&record.topic)
            .bind(record.partition)
            .bind(record.offset + 1)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn checkpoint(
    pool: &PgPool,
    topic: &str,
    partition: i32,
    grace_ms: u64,
) -> Result<Option<i64>> {
    let mut tx = pool.begin().await?;
    let next: Option<i64> = sqlx::query_scalar(
        "SELECT next_offset FROM market_offsets WHERE topic=$1 AND partition=$2 FOR UPDATE",
    )
    .bind(topic)
    .bind(partition)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(next) = next else { return Ok(None) };
    let cutoff = now_ns().saturating_sub(grace_ms.saturating_mul(1_000_000)) / MINUTE;
    sqlx::query("UPDATE market_bars SET closed=true WHERE topic=$1 AND partition=$2 AND NOT closed AND minute<$3")
        .bind(topic).bind(partition).bind(cutoff as i64).execute(&mut *tx).await?;
    let first: Option<i64> = sqlx::query_scalar(
        "SELECT MIN(first_offset) FROM market_bars WHERE topic=$1 AND partition=$2 AND NOT closed",
    )
    .bind(topic)
    .bind(partition)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(first.unwrap_or(next)))
}

pub async fn history(
    pool: &PgPool,
    topic: &str,
    id: u32,
    kind: Kind,
    period: u32,
    before: u64,
    limit: usize,
) -> Result<Vec<Bar>> {
    ensure!(
        PERIODS.contains(&period) && (1..=RETAIN).contains(&limit),
        "invalid period/limit"
    );
    let before = i64::try_from(before).unwrap_or(i64::MAX);
    let mut rows = sqlx::query_scalar::<_, String>(
        "WITH recent AS (
        SELECT DISTINCT minute / $5 AS bucket FROM market_bars
        WHERE topic=$1 AND contract=$2 AND kind=$3 AND closed AND minute<$4
        ORDER BY bucket DESC LIMIT $6)
        SELECT data FROM market_bars WHERE topic=$1 AND contract=$2 AND kind=$3 AND closed
        AND minute<$4 AND minute >= (SELECT MIN(bucket)*$5 FROM recent) ORDER BY minute",
    )
    .bind(topic)
    .bind(i64::from(id))
    .bind(kind.name())
    .bind(before)
    .bind(i64::from(period))
    .bind(limit as i64)
    .fetch(pool);
    let mut bars: Vec<Bar> = Vec::with_capacity(limit);
    while let Some(row) = rows.try_next().await? {
        let b = serde_json::from_str::<Bar>(&row)?.rollup(period);
        if let Some(last) = bars.last_mut()
            && last.minute == b.minute
        {
            last.merge(&b)
        } else {
            bars.push(b)
        }
    }
    Ok(bars)
}

async fn load(
    pool: &PgPool,
    topic: &str,
    partition: i32,
    id: u32,
    prices: bool,
) -> Result<(Aggregate, i64)> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let offset: Option<i64> = sqlx::query_scalar(
        "SELECT next_offset FROM market_offsets WHERE topic=$1 AND partition=$2",
    )
    .bind(topic)
    .bind(partition)
    .fetch_optional(&mut *tx)
    .await?;
    let mut agg = Aggregate {
        cursor: load_cursor(&mut tx, topic, id).await?,
        ..Default::default()
    };
    let start = (agg.cursor.time / MINUTE).saturating_sub(RETAIN as u64) / 10080 * 10080;
    let rows=sqlx::query("SELECT data FROM market_bars WHERE topic=$1 AND contract=$2 AND minute >= $3 ORDER BY minute")
        .bind(topic).bind(i64::from(id)).bind(start as i64).fetch_all(&mut *tx).await?;
    for r in rows {
        agg.bars.append(&serde_json::from_str(r.get(0))?);
    }
    if !prices {
        let trades:Vec<String>=sqlx::query_scalar("SELECT data FROM market_trades WHERE topic=$1 AND contract=$2 ORDER BY seq DESC LIMIT $3")
            .bind(topic).bind(i64::from(id)).bind(TRADES as i64).fetch_all(&mut *tx).await?;
        for row in trades.into_iter().rev() {
            agg.remember(serde_json::from_str(&row)?);
        }
    }
    tx.commit().await?;
    Ok((agg, offset.unwrap_or(0)))
}

pub async fn recover(
    config: History,
    pool: PgPool,
    id: u32,
    target: (u64, u64),
    prices: bool,
) -> Result<Aggregate> {
    let topic = config.topic(prices).to_owned();
    let partition = if prices {
        (id % config.partitions) as i32
    } else {
        0
    };
    let (mut agg, mut offset) = load(&pool, &topic, partition, id, prices)
        .await
        .unwrap_or_default();
    if agg.cursor.version() >= target {
        return Ok(agg);
    }
    tokio::task::spawn_blocking(move || -> Result<Aggregate> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", format!("{}-rebuild-{id}", config.group))
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .create()?;
        let mut start = TopicPartitionList::new();
        start.add_partition_offset(&topic, partition, Offset::Offset(offset))?;
        consumer.assign(&start)?;
        let mut last = std::time::Instant::now();
        while agg.cursor.version() < target {
            ensure!(
                last.elapsed() < Duration::from_secs(5),
                "catch-up stalled at {offset}"
            );
            let Some(msg) = consumer.poll(Duration::from_millis(100)) else {
                continue;
            };
            let mut record = Record::decode(&config, &msg?)?;
            ensure!(record.offset == offset, "retention gap");
            offset += 1;
            last = std::time::Instant::now();
            for item in record.updates.remove(&id).unwrap_or_default() {
                item.append(&mut agg)?;
                if agg.cursor.version() >= target {
                    break;
                }
            }
        }
        Ok(agg)
    })
    .await?
}
