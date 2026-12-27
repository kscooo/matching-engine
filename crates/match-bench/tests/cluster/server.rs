use std::collections::BTreeSet;
use std::env::var_os;
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::AtomicU16;
use std::time::Instant;

use rdkafka::mocking::MockCluster;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tonic::transport::Endpoint;

use super::kafka::{Broker, consume};
use super::listing::{Admin, delist, list};
use super::orders::{Client, Desk, keep_trading, ran_once};
use super::*;

const TOPIC: &str = "events";
static PORT: AtomicU16 = AtomicU16::new(0);

struct Servers {
    dir: TempDir,
    ports: Vec<[u16; 6]>,
    broker: Broker,
    s3: u16,
    running: BTreeMap<usize, Child>,
}

impl Servers {
    async fn launch() -> (Self, Arc<Mutex<s3::Service>>) {
        let broker = MockCluster::new(1).unwrap();
        broker.create_topic(TOPIC, 1, 1).unwrap();
        let (endpoint, service) = s3::mock().await;
        let first = 20_000 + (std::process::id() % 10_000) as u16;
        let mut free = std::iter::repeat_with(|| first + PORT.fetch_add(1, SeqCst))
            .filter(|&port| TcpListener::bind(("127.0.0.1", port)).is_ok());
        let ports = [[0; 6]; 5].map(|ports| ports.map(|_| free.next().unwrap()));
        let mut servers = Self {
            dir: tempdir().unwrap(),
            ports: ports.into(),
            broker,
            s3: endpoint.port,
            running: BTreeMap::new(),
        };
        for id in [1, 5, 4, 3, 2] {
            servers.start(id);
            sleep(Duration::from_millis(200)).await;
        }
        (servers, service)
    }

    fn config(&self, id: usize) -> String {
        let [raft, orders, market_data, admin, upgrade, ready] = self.ports[id - 1];
        let nodes = (1..).zip(&self.ports);
        let nodes =
            nodes.map(|(id, [raft, ..])| format!("{{ id = {id}, addr = \"localhost:{raft}\" }}"));
        format!(
            r#"
data_dir = "{}"
raft_addr = "127.0.0.1:{raft}"
order_addr = "127.0.0.1:{orders}"
ready_addr = "127.0.0.1:{ready}"
admin_addr = "127.0.0.1:{admin}"
upgrade_addr = "127.0.0.1:{upgrade}"
market_data_addr = "127.0.0.1:{market_data}"
nodes = [{}]

[kafka]
client = {{ "bootstrap.servers" = "{}" }}
topic = "{TOPIC}"
check_topic = false

[s3]
bucket = "matching-e2e"
prefix = "test-cluster"

[[groups]]
id = 1
contract_range = [1, 999]
voters = [1, 2, 3]
market_data_learners = [4]
snapshot_learners = [5]
"#,
            self.dir.path().display(),
            nodes.collect::<Vec<_>>().join(", "),
            self.broker.bootstrap_servers(),
        )
    }

    fn start(&mut self, id: usize) {
        let path = self.dir.path().join(format!("{id}.toml"));
        std::fs::write(&path, self.config(id)).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "server::killed_servers_come_back", "--nocapture"])
            .env("MATCH_E2E_CONFIG", path)
            .env("MATCH_E2E_NODE", id.to_string())
            .env("AWS_ENDPOINT", format!("http://127.0.0.1:{}", self.s3))
            .envs([("AWS_ALLOW_HTTP", "true"), ("AWS_REGION", "us-east-1")])
            .envs([
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
            ])
            .kill_on_drop(true)
            .spawn();
        self.running.insert(id, child.unwrap());
    }

    async fn dial(&self, id: usize) -> Client {
        let url = format!("http://127.0.0.1:{}", self.ports[id - 1][1]);
        let endpoint = Endpoint::from_shared(url).unwrap();
        let mut channel = None;
        wait_until!({
            channel = endpoint.connect().await.ok();
            channel.is_some()
        });
        Client::new(channel.unwrap())
    }

    fn admin(&self, id: usize) -> Admin {
        let url = format!("http://127.0.0.1:{}", self.ports[id - 1][3]);
        Admin::new(Endpoint::from_shared(url).unwrap().connect_lazy())
    }

    #[cfg(target_os = "linux")]
    fn upgrade(&self) -> upgrade::Admin {
        let addr = format!("http://127.0.0.1:{}", self.ports[3][4]);
        upgrade::Admin::new(Endpoint::from_shared(addr).unwrap().connect_lazy())
    }

    async fn delisted<const N: usize>(
        &self,
        admin: &Admin,
        contracts: [u32; N],
    ) -> [Vec<MatchEvent>; N] {
        let mut ends = [0; N];
        for (contract, end) in contracts.into_iter().zip(&mut ends) {
            wait_until!(delist(admin, contract).await.is_ok());
            *end = delist(admin, contract).await.unwrap().last_seq as usize;
        }
        let mut events = contracts.map(|_| vec![]);
        wait_until!({
            let seen = consume(&self.broker.bootstrap_servers(), TOPIC).await.mq;
            events = contracts.map(|contract| seen.of(contract));
            events.each_ref().map(Vec::len) == ends
        });
        events
    }
}

async fn serve(path: &Path) {
    let config = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let id = std::env::var("MATCH_E2E_NODE").unwrap().parse().unwrap();
    match_server::run(config, id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_servers_come_back() {
    if let Some(path) = var_os("MATCH_E2E_CONFIG") {
        return serve(Path::new(&path)).await;
    }
    let (mut servers, service) = Servers::launch().await;
    for (id, range, refusal) in [
        (1, "[1000, 2000]", "duplicate group 1"),
        (2, "[999, 1000]", "groups 1 and 2 share contracts"),
        (2, "[0, 1000]", "groups 2 and 1 share contracts"),
        (2, "[2000, 1000]", "the contract range of group 2 is empty"),
    ] {
        let other = format!("[[groups]]\nid = {id}\ncontract_range = {range}\nvoters = [4]");
        let config = toml::from_str(&(servers.config(1) + &other)).unwrap();
        let error = match_server::run(config, 1).await.unwrap_err();
        assert_eq!(error.to_string(), refusal);
    }
    let client = servers.dial(4).await;
    let admin = servers.admin(4);
    let orders = Admin::connect(format!("http://127.0.0.1:{}", servers.ports[3][1]))
        .await
        .unwrap();
    let refused = list(&orders, 1, Default::default()).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unimplemented);
    let mut desk = Desk::open(&client).await;
    for contract in [1, 2] {
        wait_until!(list(&admin, contract, Default::default()).await.is_ok());
        wait_until!(desk.ask(contract, cancel(1, 1)).await.is_ok());
    }

    let mut done = BTreeSet::new();
    for id in [5, 1, 2, 3] {
        let until = Instant::now() + Duration::from_millis(2_500);
        let faults = async {
            sleep(Duration::from_millis(500)).await;
            servers.running.remove(&id).unwrap().kill().await.unwrap();
            sleep(Duration::from_millis(1_000)).await;
            servers.start(id);
        };
        let (ran, ()) = tokio::join!(keep_trading(&client, 1, id as u64, until), faults);
        assert!(ran.len() > 200, "{}", ran.len());
        done.extend(ran);
        let mut desk = Desk::open(&servers.dial(id).await).await;
        wait_until!(desk.ask(2, cancel(1, 1)).await.is_ok());
    }
    wait_until!(service.lock().published > 0 && service.lock().downloads >= 3);
    assert!(matches!(desk.ask(2, order(1, Ask)).await, Ok((None, ..))));
    let [first, second] = servers.delisted(&admin, [1, 2]).await;
    ran_once(first, &done);
    assert_eq!(
        describe(second.last().unwrap()),
        "cancel 1 1 ContractDelisted"
    );

    for (_, mut child) in std::mem::take(&mut servers.running) {
        let id = child.id().unwrap().to_string();
        let sent = Command::new("kill").arg(id).status().await.unwrap();
        assert!(sent.success());
        let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "{status}");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn confirmed_orders_survive_a_power_loss_of_every_server() {
    use super::orders::trade;
    const OPEN: u64 = 64;
    let (mut servers, _) = Servers::launch().await;
    let mut client = servers.dial(4).await;
    wait_until!(list(&servers.admin(4), 1, Default::default()).await.is_ok());
    let mut done = BTreeSet::new();
    for round in 1..=3 {
        let mut desk = Desk::open(&client).await;
        wait_until!(desk.ask(1, cancel(1, 1)).await.is_ok());
        let mut admin = servers.upgrade();
        timeout(WAIT, upgrade::ready(&mut admin)).await.unwrap();
        let confirmed = Arc::new(Mutex::new(BTreeSet::new()));
        let (base, seen) = ((round as u64) << 32, confirmed.clone());
        let load = tokio::spawn(async move {
            let mut desk = Desk::open(&client).await;
            let mut sent = 0;
            loop {
                sent += 1;
                desk.push(1, trade(base + sent));
                if sent >= OPEN
                    && let (request, Ok((None, ..))) = desk.reply().await
                {
                    seen.lock().insert(base + request);
                }
            }
        });
        wait_until!(confirmed.lock().len() > 500);
        let active = upgrade::activate(&admin).await.unwrap();
        assert_eq!(active.version, upgrade::TARGET);
        let dirs = [1, 2, 3, 4, 5].map(|id| servers.dir.path().join(format!("node-{id}-market-1")));
        let stuck = dirs.each_ref().map(|dir| dir.join("wal/stuck"));
        for path in &stuck {
            std::fs::write(path, []).unwrap();
        }
        sleep(Duration::from_millis(100)).await;
        for server in servers.running.values_mut() {
            server.start_kill().unwrap();
        }
        load.abort();
        let _ = load.await;
        for (_, mut server) in std::mem::take(&mut servers.running) {
            server.wait().await.unwrap();
        }
        for path in stuck {
            std::fs::remove_file(path).unwrap();
        }
        let lost: u64 = dirs.iter().map(|dir| disk::lose_unsynced(dir)).sum();
        assert!(lost > 0);
        let confirmed = std::mem::take(&mut *confirmed.lock());

        for id in 1..=5 {
            servers.start(id);
        }
        client = servers.dial(round).await;
        let recovered = timeout(WAIT, upgrade::ready(&mut servers.upgrade()))
            .await
            .unwrap();
        assert_eq!(recovered, active);
        let mut desk = Desk::open(&client).await;
        let mut left: BTreeSet<_> = (base + 1..=confirmed.last().unwrap() + OPEN).collect();
        done.extend(&left);
        wait_until!({
            let sent = left.iter().take(1_000);
            let sent: BTreeMap<_, _> = sent.map(|&id| (desk.push(1, trade(id)), id)).collect();
            for (request, result) in desk.replies(sent.len()).await {
                let id = sent[&request];
                if let Ok((reason, ..)) = result {
                    let survived = reason == Some(DuplicateOrderId);
                    assert!(survived || !confirmed.contains(&id), "{id} is lost");
                    left.remove(&id);
                }
            }
            left.is_empty()
        });
    }
    let [events] = servers.delisted(&servers.admin(3), [1]).await;
    ran_once(events, &done);
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_with_a_failed_disk_exits_while_the_others_keep_trading() {
    let (mut servers, _) = Servers::launch().await;
    let client = servers.dial(4).await;
    let admin = servers.admin(4);
    wait_until!(list(&admin, 1, Default::default()).await.is_ok());
    let mut desk = Desk::open(&client).await;
    wait_until!(desk.ask(1, cancel(1, 1)).await.is_ok());
    let mut done = BTreeSet::new();
    for id in [1, 2, 3] {
        let until = Instant::now() + Duration::from_millis(2_500);
        let fault = async {
            sleep(Duration::from_millis(500)).await;
            let wal = servers.dir.path().join(format!("node-{id}-market-1/wal"));
            let broken = wal.join("broken");
            std::fs::write(&broken, []).unwrap();
            let mut server = servers.running.remove(&id).unwrap();
            let status = timeout(WAIT, server.wait()).await.unwrap().unwrap();
            assert_eq!(status.code(), Some(1));
            std::fs::remove_file(broken).unwrap();
            assert!(disk::has_stale_cache(&wal));
            servers.start(id);
        };
        let (ran, ()) = tokio::join!(keep_trading(&client, 1, id as u64, until), fault);
        assert!(ran.len() > 200, "{}", ran.len());
        done.extend(ran);
        let mut desk = Desk::open(&servers.dial(id).await).await;
        wait_until!(desk.ask(1, cancel(1, 1)).await.is_ok());
        let wal = servers.dir.path().join(format!("node-{id}-market-1/wal"));
        assert!(!disk::has_stale_cache(&wal));
    }
    let [events] = servers.delisted(&admin, [1]).await;
    ran_once(events, &done);
}

async fn readiness(port: u16) -> u16 {
    let probe = async {
        let Ok(mut socket) = TcpStream::connect(("127.0.0.1", port)).await else {
            return 0;
        };
        let request = b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        socket.write_all(request).await.unwrap();
        let mut line = String::new();
        BufReader::new(socket).read_line(&mut line).await.unwrap();
        line.split_whitespace().nth(1).unwrap().parse().unwrap()
    };
    timeout(Duration::from_secs(3), probe).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_rejects_an_isolated_voter_with_an_open_order_port() {
    let (mut servers, _service) = Servers::launch().await;
    let admin = servers.admin(2);
    wait_until!(list(&admin, 1, Default::default()).await.is_ok());
    let mut desk = Desk::open(&servers.dial(2).await).await;
    wait_until!(desk.ask(1, cancel(1, 1)).await.is_ok());
    for [.., port] in &servers.ports {
        wait_until!(readiness(*port).await == 200);
    }
    servers.running.remove(&2).unwrap().kill().await.unwrap();
    let ports = servers.ports.clone();
    for peer in &mut servers.ports {
        peer[0] = 1;
    }
    servers.ports[1][0] = 0;
    servers.start(2);
    servers.ports = ports;
    let client = servers.dial(2).await;
    let port = servers.ports[1][5];
    wait_until!(readiness(port).await == 503);
    let mut desk = Desk::open(&client).await;
    assert_eq!(desk.ask(1, order(1, Ask)).await, Err(Failure::NoLeader));
    wait_until!(readiness(servers.ports[0][5]).await == 200);
    let mut healthy = Desk::open(&servers.dial(1).await).await;
    assert!(healthy.ask(1, order(2, Ask)).await.is_ok());
    servers.running.remove(&2).unwrap().kill().await.unwrap();
    servers.start(2);
    let mut recovered = Desk::open(&servers.dial(2).await).await;
    wait_until!(readiness(port).await == 200);
    let retry = recovered.ask(1, order(2, Ask)).await;
    assert!(matches!(retry, Ok((Some(DuplicateOrderId), ..))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_requires_every_local_group() {
    let net = Net::new();
    let mut voter = node(1);
    for id in 1..=2 {
        let mut opts = net.opts(Voter);
        (opts.group_id, opts.contract_range) = (id, id..=id);
        voter
            .add_contract_group(opts, Some(Mq::new()))
            .await
            .unwrap();
    }
    let (addr, _) = voter
        .serve_readiness("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    voter
        .bootstrap_group(1, [1].into(), [].into())
        .await
        .unwrap();
    assert_eq!(readiness(addr.port()).await, 503);
    voter
        .bootstrap_group(2, [1].into(), [].into())
        .await
        .unwrap();
    wait_until!(readiness(addr.port()).await == 200);
    voter.shutdown().await;
    assert_eq!(readiness(addr.port()).await, 503);
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_waits_for_a_learner_to_flush_the_leaders_commit() {
    let net = Net::new();
    let [voter, learner] = net.start(PAIR, manual, |_| Mq::new()).await;
    let (addr, _) = learner
        .serve_readiness("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    wait_until!(readiness(addr.port()).await == 200);
    let stuck = net.file(2, "wal/stuck");
    std::fs::write(&stuck, []).unwrap();
    let index = group(&voter).send(order(1, Ask)).await;
    let status = readiness(addr.port()).await;
    let progress = group(&learner).raft.watch_log_progress();
    let flushed = || {
        progress
            .get()
            .and_then(|p| p.last_log_id)
            .map(|id| id.index)
    };
    let before = flushed();
    std::fs::remove_file(stuck).unwrap();
    assert!(before < Some(index));
    assert_eq!(status, 503);
    wait_until!(readiness(addr.port()).await == 200);
    assert!(group(&learner).applied() >= index);
    assert!(flushed() >= Some(index));
    stop([learner, voter]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_rejects_a_leader_without_quorum() {
    let net = Net::new();
    let mq = Mq::new();
    let voters = net.start(VOTERS, manual, |_| mq.clone()).await;
    let [from, _, _] = ring(&groups(&voters)).await;
    let leader = &voters[from];
    let (addr, _) = leader
        .serve_readiness("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    wait_until!(readiness(addr.port()).await == 200);
    net.isolate(leader.node_id);
    wait_until!(readiness(addr.port()).await == 503);
    net.heal(leader.node_id);
    wait_until!(readiness(addr.port()).await == 200);
    stop(voters).await;
}
