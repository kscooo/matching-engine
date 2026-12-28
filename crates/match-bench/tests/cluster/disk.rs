use std::collections::BTreeSet;
use std::ffi::{CStr, OsStr, c_char, c_int, c_long, c_void};
use std::fs::{self, File};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::Instant;

use openraft::errors::Fatal;

use super::orders::{Desk, dial, ran_once, trade};
use super::*;

const SYNCED: &CStr = c"user.synced";
const FAILED: &CStr = c"user.failed";
const PAUSE: &CStr = c"user.pause";
const BROKEN: &str = "broken";
const STUCK: &str = "stuck";
const SLOW_REMOVAL: &str = "slow-removal";

#[unsafe(no_mangle)]
extern "C" fn fsync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fsync)
}

#[unsafe(no_mangle)]
extern "C" fn fdatasync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fdatasync)
}

#[unsafe(no_mangle)]
extern "C" fn unlink(name: *const c_char) -> c_int {
    let path = Path::new(OsStr::from_bytes(
        unsafe { CStr::from_ptr(name) }.to_bytes(),
    ));
    if path.with_file_name(SLOW_REMOVAL).exists() {
        std::thread::sleep(Duration::from_millis(60));
    }
    unsafe { libc::syscall(libc::SYS_unlinkat, libc::AT_FDCWD, name, 0) as c_int }
}

#[unsafe(no_mangle)]
extern "C" fn pwrite64(fd: c_int, data: *const c_void, size: usize, at: i64) -> isize {
    if mark(fd, PAUSE) == Some(1) {
        set_mark(fd, PAUSE, 2);
        let start = Instant::now();
        while mark(fd, PAUSE) == Some(2) && start.elapsed() < WAIT {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let written = unsafe { libc::syscall(libc::SYS_pwrite64, fd, data, size, at) } as isize;
    if let Some(dirty) = mark(fd, FAILED)
        && at as u64 <= dirty
        && written > 0
    {
        set_mark(fd, FAILED, dirty.max(at as u64 + written as u64));
    }
    written
}

fn mark(fd: c_int, name: &CStr) -> Option<u64> {
    let mut value = 0u64;
    let size = unsafe { libc::fgetxattr(fd, name.as_ptr(), (&raw mut value).cast(), 8) };
    (size == 8).then_some(value)
}

fn set_mark(fd: c_int, name: &CStr, value: u64) {
    unsafe { libc::fsetxattr(fd, name.as_ptr(), (&raw const value).cast(), 8, 0) };
}

fn cut(file: &File) -> u64 {
    let len = file.metadata().unwrap().len();
    let synced = mark(file.as_raw_fd(), SYNCED).unwrap_or(0);
    file.set_len(len.min(synced)).unwrap();
    len.saturating_sub(synced)
}

fn sync(fd: c_int, call: c_long) -> c_int {
    let path = fs::read_link(format!("/proc/self/fd/{fd}")).unwrap_or_default();
    while path.with_file_name(STUCK).exists() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let directory_error = path.ends_with("wal") && path.join("broken-directory").exists();
    if directory_error || path.with_file_name(BROKEN).exists() {
        set_mark(fd, FAILED, mark(fd, SYNCED).unwrap_or(0));
        unsafe { *libc::__errno_location() = libc::EIO };
        return -1;
    }
    let len = fs::metadata(&path).map_or(0, |m| m.len());
    let done = unsafe { libc::syscall(call, fd) } as c_int;
    if done == 0 {
        let dirty = mark(fd, FAILED).unwrap_or(len);
        set_mark(fd, SYNCED, dirty.min(len));
        if dirty >= len {
            unsafe { libc::fremovexattr(fd, FAILED.as_ptr()) };
        }
    }
    done
}

pub(super) fn has_stale_cache(dir: &Path) -> bool {
    let mut files = fs::read_dir(dir).unwrap();
    files.any(|file| {
        mark(
            File::open(file.unwrap().path()).unwrap().as_raw_fd(),
            FAILED,
        )
        .is_some()
    })
}

pub(super) fn lose_unsynced(dir: &Path) -> u64 {
    let entries = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path());
    let lost = entries.map(|path| {
        if path.is_dir() {
            return lose_unsynced(&path);
        }
        cut(&File::options().write(true).open(&path).unwrap())
    });
    lost.sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_with_a_failed_disk_stops_without_confirming_an_order() {
    run_failed_disk(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_with_a_failed_disk_stops_and_a_retry_runs_once() {
    run_failed_disk(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_learner_stops_when_its_purge_cannot_be_flushed() {
    let (net, mq) = (Net::new(), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let index = group(&voter).send(order(1, Ask)).await;
    group(&learner).confirm(index).await;
    File::create(net.file(2, "wal").join(BROKEN)).unwrap();
    group(&learner).trigger_snapshot().await;
    let stopped = timeout(WAIT, learner.failed()).await.unwrap();
    assert!(matches!(stopped, (1, Fatal::StorageError(_))));
    stop([learner, voter]).await;
}

fn incomplete_tail(net: &Net, id: u64) -> PathBuf {
    let chunk = fs::read_dir(net.file(id, "wal"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "wal"))
        .unwrap();
    let mut file = File::options().append(true).open(&chunk).unwrap();
    file.write_all(&fs::read(&chunk).unwrap()[..1]).unwrap();
    file.sync_all().unwrap();
    chunk
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_lock_owner_can_rewrite_a_recovered_wal() {
    let (net, mq) = (Net::new(), Mq::new());
    let [voter] = net.start([Voter], manual, |_| mq.clone()).await;
    let index = group(&voter).send(order(1, Ask)).await;
    group(&voter).confirm(index).await;
    voter.shutdown().await;
    let tail = File::open(incomplete_tail(&net, 1)).unwrap();
    let fd = tail.as_raw_fd();
    let valid = tail.metadata().unwrap().len() - 1;
    set_mark(fd, PAUSE, 1);
    let (opts, sink) = (net.opts(Voter), mq.clone());
    let opening = tokio::spawn(open(1, opts, sink));
    wait_until!(mark(fd, PAUSE) == Some(2));
    let mut second = node(1);
    let result = second
        .add_contract_group(net.opts(Voter), Some(mq.clone()))
        .await;
    set_mark(fd, PAUSE, 0);
    let error = result.err().expect("two instances opened the same WAL");
    assert!(error.to_string().contains("already locked"), "{error}");
    let live = opening.await.unwrap();
    assert_eq!(tail.metadata().unwrap().len(), valid);
    group(&live).leads().await;
    let index = group(&live).send(order(2, Ask)).await;
    group(&live).confirm(index).await;
    live.shutdown().await;
    let restarted = open(1, net.opts(Voter), mq).await;
    group(&restarted).leads().await;
    assert_eq!(group(&restarted).active(), 2);
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_learner_stops_when_a_chunk_removal_cannot_be_synced() {
    let (net, mq) = (Net::new(), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let leader = group(&voter);
    group(&learner)
        .confirm(leader.send(order(1, Ask)).await)
        .await;
    learner.shutdown().await;
    let chunk = incomplete_tail(&net, 2);
    let mut opts = net.opts(SnapshotLearner);
    manual(&mut opts);
    let learner = net.join(2, opts, mq).await;
    leader.reconnect(2).await;
    let g = group(&learner);
    for id in 2..=4 {
        g.confirm(leader.send(order(id, Ask)).await).await;
    }
    File::create(net.file(2, "wal/broken-directory")).unwrap();
    g.trigger_snapshot().await;
    let stopped = timeout(WAIT, learner.failed()).await.unwrap();
    assert!(!chunk.exists());
    let wal = File::open(net.file(2, "wal")).unwrap();
    assert!(mark(wal.as_raw_fd(), FAILED).is_some());
    assert!(matches!(stopped, (1, Fatal::StorageError(_))));
    stop([learner, voter]).await;
}

fn segments(net: &Net, id: u64) -> Vec<PathBuf> {
    let files = fs::read_dir(net.file(id, "wal")).unwrap();
    let paths = files.map(|e| e.unwrap().path());
    paths
        .filter(|p| p.extension() == Some("wal".as_ref()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_wal_removal_on_the_leader_keeps_orders_moving_without_an_election() {
    purge_backlog(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_voters_clear_a_wal_backlog_from_one_snapshot_after_an_s3_outage() {
    purge_backlog(false).await;
}

async fn purge_backlog(trading: bool) {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), Mq::new());
    let small = |opts: &mut GroupOptions| {
        manual(opts);
        opts.wal_segment_bytes = 32 << 10;
    };
    let nodes = net.start(CLUSTER, small, |_| mq.clone()).await;
    let all = groups(&nodes);
    let leader = all[ring(&all).await[0]];
    let learner = all[3];
    service.lock().block_uploads = true;
    let mut done = BTreeSet::new();
    for batch in 0..16 {
        let ids = (batch * 3072 + 1)..=((batch + 1) * 3072);
        done.extend(ids.clone());
        leader
            .write_batch(1, unix_ns(), ids.map(trade).collect())
            .await;
    }
    leader.settle(&nodes).await;
    learner.trigger_snapshot().await;
    wait_until!(service.lock().failed_uploads > 0);
    let snapshot = learner.applied();
    let target = Some(snapshot - 1);
    let backlog = [1, 2, 3].map(|id| segments(&net, id));
    assert!(backlog.iter().all(|old| old.len() >= 16));
    let metrics = leader.raft.metrics();
    let term = metrics.borrow_watched().current_term;
    File::create(net.file(leader.node_id, "wal").join(SLOW_REMOVAL)).unwrap();
    let mut desk = Desk::open(&dial(&nodes[3]).await).await;
    service.lock().block_uploads = false;
    if trading {
        let mut slowest = Duration::ZERO;
        let start = Instant::now();
        while leader.purged() < target {
            let sent = Instant::now();
            for _ in 0..64 {
                let id = done.len() as u64 + 1;
                desk.push(1, trade(id));
                done.insert(id);
            }
            let replies = desk.replies(64).await;
            slowest = slowest.max(sent.elapsed());
            assert!(replies.values().all(|r| matches!(r, Ok((None, ..)))));
            assert!(start.elapsed() < WAIT);
        }
        assert!(
            !slowest.is_zero() && slowest < Duration::from_millis(500),
            "{slowest:?}"
        );
        eprintln!("slowest 64 orders during WAL purge took {slowest:?}");
    } else {
        wait_until!(leader.purged().is_some());
        assert!(leader.purged() < target);
        wait_until!(leader.purged() == target);
        assert_eq!(leader.applied(), snapshot);
    }
    assert_eq!(builds(&nodes[3]), 1);
    for (voter, old) in all.iter().zip(backlog) {
        wait_until!(voter.purged() == target);
        assert!(old.iter().filter(|path| path.exists()).count() <= 2);
        assert_eq!(voter.raft.metrics().borrow_watched().current_term, term);
    }
    leader.leads().await;
    leader.settle(&nodes).await;
    ran_once(mq.of(1), &done);
    stop(nodes).await;
}

async fn run_failed_disk(on_leader: bool) {
    let (net, mq) = (Net::new(), Mq::new());
    let mut nodes = Vec::from(net.start(VOTERS, plain, |_| mq.clone()).await);
    let all: Vec<_> = nodes.iter().map(group).collect();
    let [from, to, spare] = ring(&all).await;
    let [old, next, other] = [from, to, spare].map(|i| all[i]);
    old.send(order(1, Ask)).await;
    old.settle(&nodes).await;
    let before = old.applied();

    let failed = if on_leader { from } else { to };
    if !on_leader {
        net.isolate(other.node_id);
    }
    let wal = net.file(all[failed].node_id, "wal");
    File::create(wal.join(BROKEN)).unwrap();
    let batcher = old.batcher.clone();
    let asked = tokio::spawn(async move { batcher.submit(1, order(2, Ask)).await });
    let metrics = all[failed].raft.metrics();
    wait_until!(metrics.borrow_watched().running_state.is_err());
    if !on_leader {
        sleep(Duration::from_millis(300)).await;
        assert_eq!((old.applied(), old.active()), (before, 1));
        net.heal(other.node_id);
        old.reconnect(other.node_id).await;
    }
    let reply = timeout(WAIT, asked).await.unwrap().unwrap();
    let unknown = reply == Err(Failure::OutcomeUnknown);
    assert!(unknown || reply.is_ok(), "{reply:?}");
    let mut last = from;
    if on_leader {
        let elected = async || next.raft.current_leader().await;
        wait_until!(elected().await.is_some_and(|id| id != old.node_id));
        last = wait_for_leader(&next.raft, WAIT).await.unwrap() as usize - 1;
    }
    let g = all[last];
    g.leads().await;
    let retried = g.on(1, order(2, Ask)).await.reject_reason;
    let ran = retried == Some(DuplicateOrderId);
    assert!(ran || on_leader && unknown && retried.is_none());
    g.check(order(3, Bid), None, 1).await;
    drop(metrics);

    let id = nodes[failed].node_id;
    nodes.remove(failed).shutdown().await;
    fs::remove_file(wal.join(BROKEN)).unwrap();
    lose_unsynced(&wal);
    let n = net.join(id, net.opts(Voter), mq.clone()).await;
    nodes.insert(failed, n);
    group(&nodes[last]).settle(&nodes).await;
    assert_eq!(mq.only("accept"), ["accept 1 1", "accept 2 1"]);
    assert_eq!(mq.only("trade"), ["trade 3x1 1@100 left 0"]);
    stop(nodes).await;
}
