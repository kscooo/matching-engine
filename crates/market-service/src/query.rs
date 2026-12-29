use crate::{Market, Markets};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use market_core::{Frame, Kind, PERIODS, RETAIN, Series, history};
use price_api::now_ns;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

pub fn router(markets: Markets) -> Router {
    Router::new()
        .route("/depth/{id}", get(depth))
        .route("/summary/{id}", get(summary))
        .route("/bars/{id}", get(bars))
        .route("/feed/{id}", get(feed))
        .with_state(markets)
}

type Reply = Result<Json<Value>, StatusCode>;

#[derive(Deserialize)]
struct Levels {
    limit: Option<usize>,
}

async fn depth(
    State(markets): State<Markets>,
    Path(id): Path<u32>,
    Query(q): Query<Levels>,
) -> Result<Json<market_core::Snapshot>, StatusCode> {
    let market = markets.get(&id).ok_or(StatusCode::NOT_FOUND)?;
    let view = market.view.read();
    let book = view.book.as_ref().ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(book.snapshot(q.limit.unwrap_or(usize::MAX))))
}

async fn summary(State(markets): State<Markets>, Path(id): Path<u32>) -> Reply {
    let market = markets.get(&id).ok_or(StatusCode::NOT_FOUND)?;
    let v = market.view.read();
    let plan = v.plan.as_ref().map(|p| {
        json!({"status":p.status().as_str_name().trim_start_matches("CONTRACT_STATUS_").to_ascii_lowercase(),
        "open_at_ns":p.rules.as_ref().map(|r|r.open_at_ns.to_string()),
        "close_at_ns":p.rules.as_ref().and_then(|r|r.close_at_ns).map(|t|t.to_string())})
    });
    Ok(Json(
        json!({"plan":plan,"bbo":v.book.as_ref().map(|b|b.snapshot(1)),
        "trades":v.trades_ready.then_some(&v.trades.trades),
        "ticker":v.trades_ready.then(||v.trades.bars.ticker(now_ns())),
        "price_bars_ready":v.prices_ready}),
    ))
}

#[derive(Deserialize)]
struct Bars {
    kind: Kind,
    period: u32,
    limit: Option<usize>,
    before: Option<u64>,
}

async fn bars(
    State(markets): State<Markets>,
    Path(id): Path<u32>,
    Query(q): Query<Bars>,
) -> Result<Json<Vec<market_core::Bar>>, StatusCode> {
    let m = markets.get(&id).ok_or(StatusCode::NOT_FOUND)?;
    let limit = q.limit.unwrap_or(100);
    if !PERIODS.contains(&q.period) || !(1..=RETAIN).contains(&limit) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(before) = q.before {
        let topic = m.history.topic(q.kind != Kind::Trade);
        let rows = history::history(&m.pool, topic, id, q.kind, q.period, before, limit)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        return Ok(Json(rows));
    }
    let v = m.view.read();
    let agg = match q.kind {
        Kind::Trade if v.trades_ready => &v.trades,
        Kind::Index | Kind::Mark if v.prices_ready => &v.prices,
        _ => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };
    Ok(Json(agg.bars.tail(q.kind, q.period, limit)))
}

async fn feed(
    State(markets): State<Markets>,
    Path(id): Path<u32>,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(m) = markets.get(&id).filter(|m| m.push).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    ws.on_upgrade(move |socket| stream(m, socket))
}

async fn write(ws: &mut WebSocket, bytes: Bytes) -> bool {
    matches!(
        timeout(Duration::from_secs(1), ws.send(Message::Binary(bytes))).await,
        Ok(Ok(()))
    )
}

async fn stream(m: Arc<Market>, mut ws: WebSocket) {
    let (initial, mut rx) = {
        let v = m.view.read();
        let Some(book) = v.book.as_ref() else { return };
        let mut frames = vec![
            Frame::Snapshot(book.snapshot(usize::MAX)),
            Frame::Ready {
                view: Series::Trades,
                ready: v.trades_ready,
            },
            Frame::Ready {
                view: Series::Prices,
                ready: v.prices_ready,
            },
        ];
        if v.trades_ready {
            frames.push(Frame::Ticker {
                ticker: v.trades.bars.ticker(now_ns()),
            });
            frames.push(Frame::Bars {
                bars: v.trades.bars.current(),
            });
        }
        if v.prices_ready {
            frames.push(Frame::Bars {
                bars: v.prices.bars.current(),
            });
        }
        (frames, m.channel.subscribe())
    };
    for frame in initial {
        let Ok(bytes) = serde_json::to_vec(&frame) else {
            return;
        };
        if !write(&mut ws, bytes.into()).await {
            return;
        }
    }
    let Ok(data) = serde_json::to_vec(&Frame::Heartbeat) else {
        return;
    };
    let ping = Bytes::from(data);
    let mut heartbeat = tokio::time::interval(Duration::from_millis(500));
    loop {
        let frame = tokio::select! {
            _=heartbeat.tick()=>ping.clone(),
            item=rx.recv()=>if let Ok(Some(frame))=item{frame}else{return},
            incoming=ws.recv()=>match incoming {Some(Ok(Message::Pong(_)|Message::Ping(_)))=>continue,_=>return},
        };
        if !write(&mut ws, frame).await {
            return;
        }
    }
}
