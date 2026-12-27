use std::ffi::{CStr, c_int, c_long, c_void};
use std::fs::{self, File};
use std::os::fd::AsRawFd;
use std::path::Path;

use openraft::errors::Fatal;

use super::*;

const SYNCED: &CStr = c"user.synced";
const FAILED: &CStr = c"user.failed";
const BROKEN: &str = "broken";
const STUCK: &str = "stuck";

#[unsafe(no_mangle)]
extern "C" fn fsync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fsync)
}

#[unsafe(no_mangle)]
extern "C" fn fdatasync(fd: c_int) -> c_int {
    sync(fd, libc::SYS_fdatasync)
}

#[unsafe(no_mangle)]
extern "C" fn pwrite64(fd: c_int, data: *const c_void, size: usize, at: i64) -> isize {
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
    if path.with_file_name(BROKEN).exists() {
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
