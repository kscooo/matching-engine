use arc_swap::ArcSwapOption;
use bytes::Bytes;
use std::sync::{
    Arc,
    atomic::{
        AtomicU64,
        Ordering::{Acquire, Release},
    },
};
use tokio::sync::Notify;

struct Slot {
    seq: u64,
    frame: Option<Bytes>,
}

struct Shared {
    slots: Box<[ArcSwapOption<Slot>]>,
    head: AtomicU64,
    changed: Notify,
}

pub struct Sender(Arc<Shared>);

#[derive(Clone)]
pub struct Channel(Arc<Shared>);

pub struct Reader {
    ring: Arc<Shared>,
    next: u64,
}

pub fn ring(capacity: usize) -> (Sender, Channel) {
    assert!(capacity.is_power_of_two());
    let shared = Arc::new(Shared {
        slots: (0..capacity).map(|_| ArcSwapOption::empty()).collect(),
        head: AtomicU64::new(0),
        changed: Notify::new(),
    });
    (Sender(shared.clone()), Channel(shared))
}

impl Sender {
    pub fn publish(&mut self, frame: Option<Bytes>) {
        let shared = &self.0;
        let seq = shared.head.load(Acquire) + 1;
        shared.slots[seq as usize & (shared.slots.len() - 1)]
            .store(Some(Arc::new(Slot { seq, frame })));
        shared.head.store(seq, Release);
        shared.changed.notify_waiters();
    }
}

impl Channel {
    pub fn subscribe(&self) -> Reader {
        Reader {
            ring: self.0.clone(),
            next: self.0.head.load(Acquire) + 1,
        }
    }
}

impl Reader {
    pub fn pending(&self) -> u64 {
        self.ring.head.load(Acquire) - (self.next - 1)
    }

    pub async fn read(&mut self) -> Option<Bytes> {
        let r = &self.ring;
        let size = r.slots.len();
        loop {
            let changed = r.changed.notified();
            let head = r.head.load(Acquire);
            if self.next > head {
                changed.await;
                continue;
            }
            if head - self.next >= size as u64 {
                return None;
            }
            let slot = r.slots[self.next as usize & (size - 1)].load_full()?;
            if slot.seq != self.next || r.head.load(Acquire) - self.next >= size as u64 {
                return None;
            }
            self.next += 1;
            return slot.frame.clone();
        }
    }
}
