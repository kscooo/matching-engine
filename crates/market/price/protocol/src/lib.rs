use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tonic::transport::Endpoint;

pub mod proto {
    tonic::include_proto!("cex.prices.v1");
}

pub use proto::*;

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

impl Price {
    pub fn version(&self) -> (u64, u64) {
        (self.epoch, self.seq)
    }

    pub fn fresh(&self, now: u64, ttl: Duration) -> bool {
        self.epoch != 0
            && self.seq != 0
            && self.timestamp_ns > 0
            && now
                .checked_sub(self.timestamp_ns)
                .is_some_and(|age| Duration::from_nanos(age) < ttl)
    }

    pub fn risk_mark(&self, now: u64, ttl: Duration) -> Option<i64> {
        (self.status() == PriceStatus::Live
            && self.valid_sources >= 2
            && self.index_price? > 0
            && self.mark_price? > 0
            && self.fresh(now, ttl))
        .then_some(self.mark_price?)
    }
}

pub fn follow(
    endpoints: &[String],
    contract_id: u32,
    ttl: Duration,
) -> watch::Receiver<Option<Price>> {
    let (tx, rx) = watch::channel(None);
    let (incoming, mut changes) = tokio::sync::mpsc::channel(32);
    for (source, url) in endpoints.iter().enumerate() {
        let Ok(endpoint) = Endpoint::from_shared(url.clone()) else {
            continue;
        };
        let channel = endpoint.connect_timeout(ttl).connect_lazy();
        let mut client = prices_client::PricesClient::new(channel);
        let incoming = incoming.clone();
        tokio::spawn(async move {
            loop {
                let result = timeout(ttl, client.watch(Instrument { contract_id })).await;
                if let Ok(Ok(reply)) = result {
                    let mut stream = reply.into_inner();
                    loop {
                        tokio::select! {
                            _ = incoming.closed() => return,
                            result = timeout(ttl,stream.message()) => {
                                let Ok(Ok(Some(p))) = result else { break };
                                if incoming.send((source,Some(p))).await.is_err() { return; }
                            }
                        }
                    }
                    if incoming.send((source, None)).await.is_err() {
                        return;
                    }
                }
                tokio::select! {
                    _ = incoming.closed() => return,
                    _ = sleep(Duration::from_millis(100)) => {}
                }
            }
        });
    }
    drop(incoming);
    tokio::spawn(async move {
        let mut last = Price::default();
        let mut active = None;
        let mut timer = tokio::time::interval((ttl / 5).max(Duration::from_millis(1)));
        loop {
            tokio::select! {
                _ = tx.closed() => return,
                _ = timer.tick() => {}
                change = changes.recv() => {
                    let Some((source, update)) = change else { tx.send_replace(None); return };
                    match update {
                        Some(p) if p.contract_id == contract_id && p.version() > last.version()
                            && p.timestamp_ns >= last.timestamp_ns && p.fresh(now_ns(),ttl) => {
                            last = p;
                            active = Some(source);
                            tx.send_replace(Some(p));
                        }
                        None if active == Some(source) => { active = None; tx.send_replace(None); }
                        _ => {}
                    }
                }
            }
            if active.is_some() && !last.fresh(now_ns(), ttl) {
                active = None;
                tx.send_replace(None);
            }
        }
    });
    rx
}
