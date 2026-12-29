use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use price_api::Price;
use prost::Message;
use rdkafka::{
    ClientConfig,
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, sleep};

use crate::Config;

fn b64(data: impl AsRef<[u8]>) -> String {
    STANDARD.encode(data)
}

fn decode(value: &Value) -> Result<Vec<u8>> {
    Ok(STANDARD.decode(value.as_str().context("missing value")?)?)
}

fn number(v: &Value) -> Result<u64> {
    Ok(v.as_str().context("missing integer")?.parse()?)
}

#[derive(Clone)]
pub struct Election {
    http: reqwest::Client,
    url: String,
    path: String,
}

#[derive(Clone, Copy)]
pub struct Term {
    pub epoch: u64,
    pub prev: (u64, u64),
    pub time: u64,
    id: i64,
    renew_at: Instant,
    expires: Instant,
}

impl Election {
    pub fn new(cfg: &Config, contract: u32) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_millis(450))
                .build()?,
            url: cfg.etcd.trim_end_matches('/').to_owned(),
            path: format!("{}/{contract}/", cfg.prefix),
        })
    }

    async fn call(&self, method: &str, data: Value) -> Result<Value> {
        let mut response = self
            .http
            .post(format!("{}/v3/{method}", self.url))
            .json(&data)
            .send()
            .await?
            .error_for_status()?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            bytes.extend_from_slice(&chunk);
            if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                ensure!(value.get("error").is_none(), "etcd rejected {method}");
                return Ok(value);
            }
        }
        anyhow::bail!("incomplete etcd reply")
    }

    fn key(&self, name: &str) -> String {
        b64(format!("{}{name}", self.path))
    }

    async fn fenced(&self, term: Term, ops: Value) -> Result<Value> {
        ensure!(Instant::now() < term.expires, "expired lease");
        let reply=self.call("kv/txn",json!({
            "compare":[{"key":self.key("owner"),"target":"CREATE","create_revision":term.epoch.to_string()},
                       {"key":self.key("owner"),"target":"LEASE","lease":term.id.to_string()}],
            "success":ops
        })).await?;
        ensure!(
            reply["succeeded"] == true && Instant::now() < term.expires,
            "lost price leadership"
        );
        Ok(reply)
    }

    pub async fn campaign(&self) -> Result<Option<Term>> {
        let owner = self.key("owner");
        let read = self.call("kv/range", json!({"key":owner})).await?;
        if read["kvs"][0].is_object() {
            return Ok(None);
        }
        let start = Instant::now();
        let lease = self.call("lease/grant", json!({"TTL":"3"})).await?;
        let id = lease["ID"].as_str().context("lease")?.parse::<i64>()?;
        let res=self.call("kv/txn",json!({
            "compare":[{"key":owner,"target":"CREATE","create_revision":"0"}],
            "success":[{"request_put":{"key":owner,"value":b64(id.to_string()),"lease":id.to_string()}},
                       {"request_range":{"key":self.key("head")}}]
        })).await?;
        if res["succeeded"] != true {
            return Ok(None);
        }
        let head = &res["responses"][1]["response_range"]["kvs"][0]["value"];
        let p = if head.is_null() {
            Price::default()
        } else {
            Price::decode(decode(head)?.as_slice())?
        };
        Ok(Some(Term {
            epoch: number(&res["header"]["revision"])?,
            prev: p.version(),
            time: p.timestamp_ns,
            id,
            renew_at: start + Duration::from_millis(600),
            expires: start + Duration::from_secs(2),
        }))
    }

    pub async fn publish(&self, term: &mut Term, mut price: Price) -> Result<Price> {
        let now = Instant::now();
        ensure!(
            now < term.expires && price.timestamp_ns >= term.time,
            "stale publisher"
        );
        if now >= term.renew_at {
            let res = self
                .call("lease/keepalive", json!({"ID":term.id.to_string()}))
                .await?;
            ensure!(number(&res["result"]["TTL"])? >= 2, "expired lease");
            term.renew_at = now + Duration::from_millis(600);
            term.expires = now + Duration::from_secs(2);
        }
        price.epoch = term.epoch;
        price.seq = if term.epoch == term.prev.0 {
            term.prev.1.checked_add(1).context("sequence exhausted")?
        } else {
            1
        };
        let data = price.encode_to_vec();
        let mut record = term.prev.0.to_be_bytes().to_vec();
        record.extend(term.prev.1.to_be_bytes());
        record.extend(&data);
        let key = self.key(&format!("queue/{:020}/{:020}", price.epoch, price.seq));
        self.fenced(
            *term,
            json!([
                {"request_put":{"key":key,"value":b64(record)}},
                {"request_put":{"key":self.key("head"),"value":b64(data)}}
            ]),
        )
        .await?;
        term.prev = price.version();
        term.time = price.timestamp_ns;
        Ok(price)
    }

    async fn drain(
        &self,
        term: Term,
        producer: &FutureProducer,
        topic: &str,
        partition: i32,
        contract: u32,
    ) -> Result<usize> {
        let reply = self
            .fenced(
                term,
                json!([{"request_range":{
                    "key":self.key("queue/"),"range_end":self.key("queue0"),"limit":"64"
                }}]),
            )
            .await?;
        let Some(items) = reply["responses"][0]["response_range"]["kvs"].as_array() else {
            return Ok(0);
        };
        let mut ack = Vec::new();
        for item in items {
            if Instant::now() + Duration::from_millis(450) >= term.expires {
                break;
            }
            let bytes = decode(&item["value"])?;
            ensure!(bytes.len() > 16, "bad history record");
            let (previous, payload) = bytes.split_at(16);
            let key = contract.to_be_bytes();
            let headers = OwnedHeaders::new().insert(Header {
                key: "previous",
                value: Some(previous),
            });
            let record = FutureRecord::to(topic)
                .partition(partition)
                .key(&key[..])
                .payload(payload)
                .headers(headers);
            producer
                .send(record, Duration::from_millis(100))
                .await
                .map_err(|(e, _)| e)?;
            ack.push(json!({"request_delete_range":{"key":item["key"]}}));
        }
        if !ack.is_empty() {
            self.fenced(term, Value::Array(ack)).await?;
        }
        Ok(items.len())
    }

    pub async fn relay(
        self,
        mut lease: watch::Receiver<Option<Term>>,
        cfg: Config,
        contract: u32,
        producer: FutureProducer,
    ) {
        let mut backoff = 100;
        loop {
            let term = *lease.borrow_and_update();
            if let Some(term) = term {
                let partition = (contract % cfg.partitions) as i32;
                match self
                    .drain(term, &producer, &cfg.topic, partition, contract)
                    .await
                {
                    Ok(count) => {
                        backoff = 100;
                        if count > 0 {
                            sleep(Duration::from_secs_f64(
                                count as f64 / f64::from(cfg.history_per_second),
                            ))
                            .await;
                            continue;
                        }
                    }
                    Err(error) => {
                        tracing::warn!(contract,%error,"price history retry");
                        sleep(Duration::from_millis(backoff)).await;
                        backoff = (backoff * 2).min(2000);
                        continue;
                    }
                }
            }
            if lease.changed().await.is_err() {
                return;
            }
        }
    }
}

pub fn producer(cfg: &Config) -> Result<FutureProducer> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", &cfg.brokers)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("linger.ms", "1")
        .set("message.timeout.ms", "1500")
        .set("request.timeout.ms", "1000")
        .create()?)
}
