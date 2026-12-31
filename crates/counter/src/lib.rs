use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use openraft::async_runtime::WatchReceiver;
use openraft::storage::RaftLogStorage;
use openraft::{BasicNode, SnapshotPolicy};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use consensus::{Group, Machine, Raft};
use ledger::{Markets, Shard};

pub use adl_service::queue as adl;
mod clearing;
mod consensus;
mod network;
mod relay;
mod risk_runtime;
mod service;
mod wal;

pub mod archive;
pub mod ledger;
pub mod settlement;
pub use price_api as prices;
pub use price_api::now_ns as now;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub cluster: String,
    #[serde(default)]
    pub risk: Option<ledger::risk::Policy>,
    #[serde(default)]
    pub clearing: Option<clearing::Config>,
    pub node: u64,
    pub peers: BTreeMap<u64, SocketAddr>,
    pub voters: BTreeSet<u64>,
    pub shards: Shard,
    pub dir: PathBuf,
    pub orders: Vec<String>,
    pub admin: Vec<String>,
    pub prices: Vec<String>,
    pub contracts: BTreeMap<u32, i64>,
    pub ttl_ms: u64,
    pub archive: String,
    pub archive_kafka: archive::Kafka,
    pub snapshot_logs: u64,
    pub upstream_token: String,
    #[serde(default)]
    pub control_token: Option<String>,
}

impl Config {
    fn risk_identity(&self, shard: Shard, legacy: Option<&counter_margin::Table>) -> String {
        let members: Vec<_> = self.peers.keys().collect();
        let topology = (
            "counter-v1",
            &self.cluster,
            &self.voters,
            members,
            self.shards,
            shard,
            &self.contracts,
        );
        let mut bytes = rmp_serde::to_vec(&topology).expect("topology");
        if let Some(p) = &self.risk {
            bytes.extend(
                rmp_serde::to_vec(&(
                    "risk-v1",
                    &p.queue.topic,
                    p.version,
                    legacy.unwrap_or(&p.rules),
                    p.fund,
                    p.red_line,
                    p.band_bps,
                ))
                .unwrap(),
            );
        }
        format!("{:x}", Sha256::digest(bytes))
    }

    fn identity(&self, shard: Shard) -> String {
        let mut base = self.risk_identity(shard, None);
        if self.risk.is_some() {
            base.push_str("-risk-tiers-v1");
        }
        self.clearing_identity(base)
    }

    fn clearing_identity(&self, base: String) -> String {
        let mut bytes = base.as_bytes().to_vec();
        if let Some(cfg) = &self.clearing {
            bytes.extend(
                rmp_serde::to_vec(&(
                    "clearing-v1",
                    &cfg.topic,
                    cfg.partitions,
                    self.ttl_ms,
                    cfg.delist_window_secs,
                    &cfg.funding,
                ))
                .unwrap(),
            );
        } else {
            return base;
        }
        format!("{:x}", Sha256::digest(bytes))
    }
}

pub fn settings<T: serde::de::DeserializeOwned>() -> Result<T> {
    let path = std::env::args()
        .nth(1)
        .context("provide a JSON configuration file")?;
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

pub async fn run(config: Config, bootstrap: bool) -> Result<()> {
    if let Some(p) = &config.risk {
        p.validate(&config)?;
    }
    if let Some(cfg) = &config.clearing {
        cfg.validate(&config)?;
    }
    let config = Arc::new(config);
    let node = config.node;
    let addr = config.peers.get(&node).context("unknown node")?;
    ensure!(
        config.voters.iter().all(|id| config.peers.contains_key(id)) && !config.voters.is_empty(),
        "invalid voters"
    );
    ensure!(
        config.shards > 0 && !config.cluster.is_empty() && !config.upstream_token.is_empty(),
        "incomplete topology"
    );
    ensure!(
        !config.admin.is_empty() && !config.prices.is_empty() && !config.orders.is_empty(),
        "missing endpoints"
    );
    ensure!(
        (1..=60000).contains(&config.ttl_ms) && config.snapshot_logs >= 4,
        "invalid limits"
    );
    ensure!(
        !config.contracts.is_empty()
            && config
                .contracts
                .iter()
                .all(|(&id, v)| id > 0 && (1..=counter_margin::MAX_PRICE).contains(v)),
        "invalid contract"
    );
    let voter = config.voters.contains(&node);
    ensure!(!bootstrap || voter, "bootstrap on a voter");
    let archive = voter.then(|| config.archive_kafka.producer()).transpose()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()?;
    let url = reqwest::Url::parse(&config.archive)?;
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.host().is_some(),
        "invalid archive URL"
    );
    let markets: Arc<RwLock<Markets>> = Default::default();
    let mut groups = vec![];
    let legacy = config.risk.as_ref().map(|policy| {
        let mut rules = policy.rules.clone();
        for tier in rules.values_mut().flat_map(|r| &mut r.tiers) {
            tier.max_leverage = counter_margin::DEFAULT_LEVERAGE;
        }
        rules
    });
    for shard in 0..config.shards {
        let identity = config.identity(shard);
        let dir = config.dir.join(format!("shard-{shard}"));
        let storage = config.risk_identity(shard, legacy.as_ref());
        if let Some(p) = &config.risk
            && dir.join("group.meta").try_exists()?
            && !dir.join("leverage.meta").try_exists()?
        {
            ensure!(
                p.rules
                    .values()
                    .all(|r| r.tiers[0].max_leverage >= counter_margin::DEFAULT_LEVERAGE),
                "legacy positions require the original default leverage"
            );
        }
        let mut log = wal::LogStore::open(&dir, &(node, &storage))?;
        let clearing = config
            .clearing
            .as_ref()
            .map(|_| config.clearing_identity(storage.clone()));
        let leverage = config
            .risk
            .as_ref()
            .map(|_| config.risk_identity(shard, None));
        wal::pin_policy(&dir, "clearing", clearing.as_deref())?;
        wal::pin_policy(&dir, "leverage", leverage.as_deref())?;
        let adopt = voter && config.peers.len() > config.voters.len();
        let sm = Machine::load(dir.join("snapshot.bin"), storage, adopt)?;
        let purged = log.get_log_state().await?.last_purged_log_id;
        ensure!(
            sm.inner.read().applied >= purged,
            "missing required snapshot"
        );
        let raft_config = openraft::Config {
            cluster_name: identity.clone(),
            heartbeat_interval: 100,
            election_timeout_min: 350,
            election_timeout_max: 650,
            install_snapshot_timeout: 10000,
            enable_pre_vote: Some(true),
            enable_elect: voter,
            snapshot_policy: if adopt {
                SnapshotPolicy::Never
            } else {
                SnapshotPolicy::LogsSinceLast(config.snapshot_logs)
            },
            max_in_snapshot_log_to_keep: config.snapshot_logs.min(128),
            purge_batch_size: config.snapshot_logs.min(64),
            ..Default::default()
        }
        .validate()?;
        let network = network::Network {
            config: config.clone(),
            shard,
        };
        let raft = Raft::build(
            node,
            Arc::new(raft_config),
            network,
            log.clone(),
            sm.clone(),
        )
        .await?;
        raft.run();
        if bootstrap && !raft.is_initialized().await? {
            let voters = config
                .voters
                .iter()
                .map(|&id| (id, BasicNode::new(&identity)))
                .collect::<BTreeMap<_, _>>();
            raft.initialize(voters).await?;
        }
        if adopt {
            let peers = config
                .peers
                .iter()
                .filter(|(id, _)| !config.voters.contains(id))
                .map(|(_, addr)| format!("http://{addr}/snapshot/{identity}/{shard}"))
                .collect();
            tokio::spawn(sm.clone().follow(log, peers));
        }
        let group = Group::start(
            raft,
            sm,
            shard,
            config.shards,
            markets.clone(),
            config.ttl_ms * 1_000_000,
            config.risk.clone(),
        );
        if let Some(producer) = &archive {
            relay::start(
                config.clone(),
                group.clone(),
                producer.clone(),
                client.clone(),
            )?;
        }
        tokio::spawn(supervise(config.clone(), group.clone()));
        groups.push(group);
    }
    relay::watch(config.clone(), markets, &groups)?;
    if voter && let Some(cfg) = &config.clearing {
        clearing::start(cfg.clone(), groups.clone());
    }
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let risk = risk_runtime::router(config.clone(), groups.clone())?;
    axum::serve(
        listener,
        service::router(config, groups, client).merge(risk),
    )
    .await?;
    Ok(())
}

async fn supervise(config: Arc<Config>, group: Arc<Group>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let raft = &group.raft;
        let metrics = raft.metrics().borrow_watched().clone();
        if metrics.running_state.is_err() {
            tracing::error!(shard = group.shard, "group stopped");
            std::process::exit(1);
        }
        let target = if config.voters.contains(&config.node) {
            group.sm.current().and_then(|s| s.meta.last_log_id)
        } else {
            *metrics.committed_membership_config.log_id()
        };
        if target > metrics.snapshot && metrics.last_applied >= target {
            let _ = raft.trigger().snapshot().await;
        }
        if raft.as_leader().is_ok() {
            for &id in config.peers.keys() {
                if metrics.membership_config.get_node(&id).is_none() && !config.voters.contains(&id)
                {
                    let node = BasicNode::new(config.identity(group.shard));
                    let _ = raft.add_learner(id, node, false).await;
                }
            }
        }
    }
}
