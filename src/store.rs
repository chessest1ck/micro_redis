//! Every command executes entirely inside one `Store::lock` critical section on
//! the database the session selected, so its linearization point is inside that
//! critical section, which lies inside the command's request/response window;
//! no lock is held across `.await`, and no code path holds two locks, so
//! deadlock is impossible. Blocked clients are registered and served inside the
//! same critical sections as the data they wait on, so registration, every push,
//! and every hand-off are atomic with respect to each other. `SET` on a key with
//! waiters wakes them with WRONGTYPE in its critical section, so a blocked
//! multi-key pop never outlives a type change of one of its keys.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard};

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::session::NUM_DATABASES;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Str(Bytes),
    List(VecDeque<Bytes>),
}

/// Operation applied to a key holding a different type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrongType;

impl WrongType {
    pub const MESSAGE: &'static str =
        "WRONGTYPE Operation against a key holding the wrong kind of value";
}

/// Which end of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    Left,
    Right,
}

pub type WaiterId = u64;
/// What a blocked client receives: the popped `(key, value)`, or `WrongType`
/// when `SET` overwrote one of its keys while it was waiting.
pub type Delivery = Result<(Bytes, Bytes), WrongType>;

#[derive(Debug)]
struct Waiter {
    keys: Vec<Bytes>,
    end: End,
    tx: oneshot::Sender<Delivery>,
}

/// One database. All methods are synchronous and run while the caller holds
/// this database's lock, so each call is atomic with respect to every other
/// command on the same database.
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Bytes, Value>,
    /// Per key, waiter ids in registration (FIFO) order.
    queues: HashMap<Bytes, VecDeque<WaiterId>>,
    /// Live registrations. A waiter is in here iff it has been neither served nor unblocked.
    waiters: HashMap<WaiterId, Waiter>,
    next_id: WaiterId,
}

impl Db {
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>, WrongType> {
        match self.data.get(key) {
            None => Ok(None),
            Some(Value::Str(v)) => Ok(Some(v.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    pub fn set(&mut self, key: Bytes, value: Bytes) {
        self.data.insert(key.clone(), Value::Str(value));
        self.wake_wrongtype(&key);
    }

    /// A waiter registered while all its keys were missing, and any push to one
    /// of them would have served it, so all its other keys are still missing.
    /// The sequential `BLPOP` it is waiting to perform would therefore now fail
    /// with WRONGTYPE on `key`: wake every waiter on `key` with that error, in
    /// FIFO order, inside this critical section.
    fn wake_wrongtype(&mut self, key: &Bytes) {
        let Some(q) = self.queues.remove(key) else {
            return;
        };
        for id in q {
            if let Some(waiter) = self.waiters.remove(&id) {
                self.dequeue_all(id, &waiter.keys);
                let _ = waiter.tx.send(Err(WrongType));
            }
        }
    }

    pub fn exists(&self, keys: &[Bytes]) -> i64 {
        keys.iter()
            .filter(|k| self.data.contains_key(k.as_ref()))
            .count() as i64
    }

    pub fn push(&mut self, key: Bytes, values: Vec<Bytes>, end: End) -> Result<usize, WrongType> {
        if values.is_empty() {
            return match self.data.get(&key[..]) {
                None => Ok(0),
                Some(Value::List(l)) => Ok(l.len()),
                Some(Value::Str(_)) => Err(WrongType),
            };
        }
        let entry = self
            .data
            .entry(key.clone())
            .or_insert_with(|| Value::List(VecDeque::new()));
        let Value::List(list) = entry else {
            return Err(WrongType);
        };
        match end {
            End::Left => values.into_iter().for_each(|v| list.push_front(v)),
            End::Right => values.into_iter().for_each(|v| list.push_back(v)),
        }
        let len = list.len();
        self.serve(&key);
        Ok(len)
    }

    pub fn pop(&mut self, key: &[u8], end: End) -> Result<Option<Bytes>, WrongType> {
        let Some(value) = self.data.get_mut(key) else {
            return Ok(None);
        };
        let Value::List(list) = value else {
            return Err(WrongType);
        };
        let popped = match end {
            End::Left => list.pop_front(),
            End::Right => list.pop_back(),
        };
        debug_assert!(popped.is_some(), "empty list stored in db");
        if list.is_empty() {
            self.data.remove(key);
        }
        Ok(popped)
    }

    pub fn pop_first(
        &mut self,
        keys: &[Bytes],
        end: End,
    ) -> Result<Option<(Bytes, Bytes)>, WrongType> {
        for key in keys {
            if let Some(v) = self.pop(key, end)? {
                return Ok(Some((key.clone(), v)));
            }
        }
        Ok(None)
    }

    pub fn block(&mut self, keys: Vec<Bytes>, end: End) -> (WaiterId, oneshot::Receiver<Delivery>) {
        let id = self.next_id;
        self.next_id += 1;
        let (tx, rx) = oneshot::channel();
        for k in &keys {
            self.queues.entry(k.clone()).or_default().push_back(id);
        }
        self.waiters.insert(id, Waiter { keys, end, tx });
        (id, rx)
    }

    /// `true` if the waiter was still registered (never served); `false` if it
    /// was already served, in which case its value is in the receiver.
    pub fn unblock(&mut self, id: WaiterId) -> bool {
        let Some(waiter) = self.waiters.remove(&id) else {
            return false;
        };
        self.dequeue_all(id, &waiter.keys);
        true
    }

    fn dequeue_all(&mut self, id: WaiterId, keys: &[Bytes]) {
        for k in keys {
            if let Some(q) = self.queues.get_mut(k) {
                q.retain(|&w| w != id);
                if q.is_empty() {
                    self.queues.remove(k);
                }
            }
        }
    }

    fn serve(&mut self, key: &Bytes) {
        loop {
            if !matches!(self.data.get(key), Some(Value::List(l)) if !l.is_empty()) {
                return;
            }
            let Some(q) = self.queues.get_mut(key) else {
                return;
            };
            let Some(id) = q.pop_front() else {
                self.queues.remove(key);
                return;
            };
            if q.is_empty() {
                self.queues.remove(key);
            }
            let Some(waiter) = self.waiters.remove(&id) else {
                continue;
            };
            self.dequeue_all(id, &waiter.keys);
            let v = match self.pop(key, waiter.end) {
                Ok(Some(v)) => v,
                _ => unreachable!("serve: list checked non-empty under the lock"),
            };
            if let Err(Ok((_, v))) = waiter.tx.send(Ok((key.clone(), v))) {
                match self
                    .data
                    .entry(key.clone())
                    .or_insert_with(|| Value::List(VecDeque::new()))
                {
                    Value::List(l) => match waiter.end {
                        End::Left => l.push_front(v),
                        End::Right => l.push_back(v),
                    },
                    Value::Str(_) => unreachable!("serve: key was a list"),
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn waiter_count(&self) -> usize {
        self.waiters.len()
    }

    #[cfg(test)]
    pub(crate) fn queued_count(&self) -> usize {
        self.queues.values().map(VecDeque::len).sum()
    }
}

/// Cache-line-isolated slot so two databases' locks never false-share.
#[repr(align(128))]
#[derive(Debug, Default)]
struct Slot(Mutex<Db>);

/// All 16 databases. Shared by every connection via `Arc<Store>`.
#[derive(Debug)]
pub struct Store {
    dbs: [Slot; NUM_DATABASES as usize],
}

impl Store {
    pub fn new() -> Self {
        Store {
            dbs: std::array::from_fn(|_| Slot::default()),
        }
    }

    /// Lock database `index` (0..16, already validated by `Session`).
    ///
    /// Panics if `index` is out of range. Aborts the process if the lock is
    /// poisoned (fail-stop: a panic interrupted a critical section, so the
    /// database may violate its invariants).
    ///
    /// Callers must drop the guard before any `.await`.
    pub fn lock(&self, index: u8) -> MutexGuard<'_, Db> {
        match self.dbs[index as usize].0.lock() {
            Ok(guard) => guard,
            Err(_) => {
                eprintln!("fatal: database {index} lock poisoned; aborting");
                std::process::abort();
            }
        }
    }
}

impl Default for Store {
    fn default() -> Self {
        Store::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn push_empty_values_inserts_nothing() {
        let mut db = Db::default();
        assert_eq!(db.push(b("k"), vec![], End::Right), Ok(0));
        assert_eq!(db.exists(&[b("k")]), 0);
    }

    fn push1(db: &mut Db, k: &str, vals: &[&str], end: End) -> usize {
        db.push(b(k), vals.iter().map(|v| b(v)).collect(), end)
            .unwrap()
    }

    #[test]
    fn pop_first_order_and_wrongtype() {
        let mut db = Db::default();
        push1(&mut db, "b", &["x"], End::Right);
        push1(&mut db, "c", &["y"], End::Right);
        assert_eq!(
            db.pop_first(&[b("a"), b("b"), b("c")], End::Left),
            Ok(Some((b("b"), b("x"))))
        );
        db.set(b("a"), b("s"));
        push1(&mut db, "b", &["x"], End::Right);
        assert_eq!(db.pop_first(&[b("a"), b("b")], End::Left), Err(WrongType));
        let mut empty = Db::default();
        assert_eq!(empty.pop_first(&[b("a"), b("b")], End::Left), Ok(None));
    }

    #[test]
    fn serve_on_push() {
        let mut db = Db::default();
        let (_, mut rx) = db.block(vec![b("q")], End::Left);
        assert_eq!(push1(&mut db, "q", &["x"], End::Right), 1);
        assert_eq!(rx.try_recv().unwrap(), Ok((b("q"), b("x"))));
        assert_eq!(db.exists(&[b("q")]), 0);
        assert_eq!(db.waiter_count(), 0);
        assert_eq!(db.queued_count(), 0);
    }

    #[test]
    fn serve_is_fifo() {
        let mut db = Db::default();
        let (_, mut a) = db.block(vec![b("q")], End::Left);
        let (_, mut bb) = db.block(vec![b("q")], End::Left);
        push1(&mut db, "q", &["x"], End::Right);
        assert_eq!(a.try_recv().unwrap(), Ok((b("q"), b("x"))));
        assert!(bb.try_recv().is_err());
        push1(&mut db, "q", &["y"], End::Right);
        assert_eq!(bb.try_recv().unwrap(), Ok((b("q"), b("y"))));
    }

    #[test]
    fn one_push_serves_many() {
        let mut db = Db::default();
        let mut rxs: Vec<_> = (0..3)
            .map(|_| db.block(vec![b("q")], End::Left).1)
            .collect();
        assert_eq!(push1(&mut db, "q", &["a", "b", "c"], End::Right), 3);
        for (rx, want) in rxs.iter_mut().zip(["a", "b", "c"]) {
            assert_eq!(rx.try_recv().unwrap(), Ok((b("q"), b(want))));
        }
        assert_eq!(db.exists(&[b("q")]), 0);
    }

    #[test]
    fn right_waiter_takes_tail() {
        let mut db = Db::default();
        let (_, mut rx) = db.block(vec![b("q")], End::Right);
        push1(&mut db, "q", &["a", "b"], End::Right);
        assert_eq!(rx.try_recv().unwrap(), Ok((b("q"), b("b"))));
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("a"))));
    }

    #[test]
    fn lpush_serves_left_waiter() {
        let mut db = Db::default();
        let (_, mut rx) = db.block(vec![b("q")], End::Left);
        assert_eq!(push1(&mut db, "q", &["a", "b", "c"], End::Left), 3);
        assert_eq!(rx.try_recv().unwrap(), Ok((b("q"), b("c"))));
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("b"))));
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("a"))));
    }

    #[test]
    fn multi_key_waiter_served_once() {
        let mut db = Db::default();
        let (_, mut rx) = db.block(vec![b("k1"), b("k2")], End::Left);
        push1(&mut db, "k2", &["x"], End::Right);
        assert_eq!(rx.try_recv().unwrap(), Ok((b("k2"), b("x"))));
        assert_eq!(db.queued_count(), 0);
        assert_eq!(push1(&mut db, "k1", &["y"], End::Right), 1);
        assert_eq!(db.pop(b"k1", End::Left), Ok(Some(b("y"))));
    }

    #[test]
    fn dropped_receiver_is_skipped_or_restored() {
        let mut db = Db::default();
        let (_, rx_a) = db.block(vec![b("q")], End::Left);
        drop(rx_a);
        let (_, mut rx_b) = db.block(vec![b("q")], End::Left);
        push1(&mut db, "q", &["x"], End::Right);
        assert_eq!(rx_b.try_recv().unwrap(), Ok((b("q"), b("x"))));
        assert_eq!(db.exists(&[b("q")]), 0);
        assert_eq!(db.waiter_count(), 0);

        let mut db = Db::default();
        let (_, rx_a) = db.block(vec![b("q")], End::Left);
        drop(rx_a);
        assert_eq!(push1(&mut db, "q", &["x"], End::Right), 1);
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("x"))));
        assert_eq!(db.waiter_count(), 0);
    }

    #[test]
    fn unblock_deregisters() {
        let mut db = Db::default();
        let (id, _rx) = db.block(vec![b("q")], End::Left);
        assert!(db.unblock(id));
        assert!(!db.unblock(id));
        push1(&mut db, "q", &["x"], End::Right);
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("x"))));
        assert_eq!(db.waiter_count(), 0);
        assert_eq!(db.queued_count(), 0);
    }

    #[test]
    fn duplicate_keys_served_once() {
        let mut db = Db::default();
        let (_, mut rx) = db.block(vec![b("q"), b("q")], End::Left);
        push1(&mut db, "q", &["x"], End::Right);
        assert_eq!(rx.try_recv().unwrap(), Ok((b("q"), b("x"))));
        assert_eq!(db.queued_count(), 0);
        push1(&mut db, "q", &["y"], End::Right);
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("y"))));
    }

    #[test]
    fn set_wakes_waiters_with_wrongtype() {
        let mut db = Db::default();
        let (_, mut a) = db.block(vec![b("k")], End::Left);
        let (_, mut bb) = db.block(vec![b("x"), b("k")], End::Left);
        db.set(b("k"), b("s"));
        assert_eq!(a.try_recv(), Ok(Err(WrongType)));
        assert_eq!(bb.try_recv(), Ok(Err(WrongType)));
        assert_eq!(db.waiter_count(), 0);
        assert_eq!(db.queued_count(), 0);
        assert_eq!(db.push(b("x"), vec![b("v")], End::Right), Ok(1));
        assert_eq!(db.pop(b"x", End::Left), Ok(Some(b("v"))));
    }

    #[test]
    fn set_on_other_key_leaves_waiters() {
        let mut db = Db::default();
        let (_, mut a) = db.block(vec![b("k")], End::Left);
        db.set(b("other"), b("s"));
        assert_eq!(a.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert_eq!(db.waiter_count(), 1);
    }

    #[test]
    fn get_set_basic() {
        let mut db = Db::default();
        assert_eq!(db.get(b"k"), Ok(None));
        db.set(b("k"), b("v"));
        assert_eq!(db.get(b"k"), Ok(Some(b("v"))));
    }

    #[test]
    fn set_overwrites_list() {
        let mut db = Db::default();
        db.push(b("k"), vec![b("a")], End::Right).unwrap();
        db.set(b("k"), b("v"));
        assert_eq!(db.get(b"k"), Ok(Some(b("v"))));
    }

    #[test]
    fn get_on_list_is_wrongtype() {
        let mut db = Db::default();
        db.push(b("k"), vec![b("a")], End::Right).unwrap();
        assert_eq!(db.get(b"k"), Err(WrongType));
    }

    #[test]
    fn push_on_string_is_wrongtype() {
        let mut db = Db::default();
        db.set(b("k"), b("v"));
        assert_eq!(db.push(b("k"), vec![b("a")], End::Left), Err(WrongType));
        assert_eq!(db.get(b"k"), Ok(Some(b("v"))));
    }

    #[test]
    fn lpush_order() {
        let mut db = Db::default();
        assert_eq!(
            db.push(b("k"), vec![b("a"), b("b"), b("c")], End::Left),
            Ok(3)
        );
        for want in ["c", "b", "a"] {
            assert_eq!(db.pop(b"k", End::Left), Ok(Some(b(want))));
        }
    }

    #[test]
    fn rpush_order() {
        let mut db = Db::default();
        db.push(b("k"), vec![b("a"), b("b"), b("c")], End::Right)
            .unwrap();
        let mut copy = Db::default();
        copy.push(b("k"), vec![b("a"), b("b"), b("c")], End::Right)
            .unwrap();
        for want in ["a", "b", "c"] {
            assert_eq!(db.pop(b"k", End::Left), Ok(Some(b(want))));
        }
        for want in ["c", "b", "a"] {
            assert_eq!(copy.pop(b"k", End::Right), Ok(Some(b(want))));
        }
    }

    #[test]
    fn push_returns_cumulative_length() {
        let mut db = Db::default();
        assert_eq!(db.push(b("k"), vec![b("a")], End::Right), Ok(1));
        assert_eq!(db.push(b("k"), vec![b("b"), b("c")], End::Right), Ok(3));
    }

    #[test]
    fn pop_missing_and_wrongtype() {
        let mut db = Db::default();
        assert_eq!(db.pop(b"k", End::Left), Ok(None));
        db.set(b("s"), b("v"));
        assert_eq!(db.pop(b"s", End::Left), Err(WrongType));
    }

    #[test]
    fn drained_list_is_deleted() {
        let mut db = Db::default();
        db.push(b("k"), vec![b("a")], End::Right).unwrap();
        assert_eq!(db.pop(b"k", End::Left), Ok(Some(b("a"))));
        assert_eq!(db.exists(&[b("k")]), 0);
        assert_eq!(db.get(b"k"), Ok(None));
        assert_eq!(db.push(b("k"), vec![b("b")], End::Right), Ok(1));
    }

    #[test]
    fn exists_counts_duplicates() {
        let mut db = Db::default();
        db.set(b("a"), b("1"));
        db.push(b("l"), vec![b("x")], End::Left).unwrap();
        assert_eq!(db.exists(&[b("a"), b("a"), b("b"), b("l")]), 3);
        assert_eq!(db.exists(&[]), 0);
    }

    #[test]
    fn binary_keys_and_values() {
        let mut db = Db::default();
        let raw = Bytes::from_static(b"\x00\xff\r\n");
        db.set(raw.clone(), raw.clone());
        assert_eq!(db.get(&raw), Ok(Some(raw)));
    }

    #[test]
    fn databases_are_independent() {
        let store = Store::new();
        store.lock(0).set(b("k"), b("v"));
        assert_eq!(store.lock(3).get(b"k"), Ok(None));
        assert_eq!(store.lock(0).get(b"k"), Ok(Some(b("v"))));
    }

    #[test]
    #[should_panic]
    fn lock_out_of_range_panics() {
        let store = Store::new();
        drop(store.lock(15));
        drop(store.lock(16));
    }

    #[test]
    fn slot_is_cache_line_isolated() {
        assert!(std::mem::align_of::<Slot>() >= 128);
        assert_eq!(std::mem::size_of::<Slot>() % 128, 0);
    }

    #[test]
    fn concurrent_pushes_are_atomic() {
        let store = Arc::new(Store::new());
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let store = Arc::clone(&store);
                std::thread::spawn(move || {
                    for i in 0..10_000 {
                        let v = b(&format!("{t}-{i}"));
                        store.lock(0).push(b("k"), vec![v], End::Right).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let mut seen = HashSet::new();
        let mut db = store.lock(0);
        while let Some(v) = db.pop(b"k", End::Left).unwrap() {
            assert!(seen.insert(v), "duplicate value");
        }
        assert_eq!(seen.len(), 80_000);
    }

    #[test]
    fn concurrent_push_pop_conserves_elements() {
        const TARGET: usize = 20_000;
        let store = Arc::new(Store::new());
        let popped_count = Arc::new(AtomicUsize::new(0));

        let pushers: Vec<_> = (0..4)
            .map(|t| {
                let store = Arc::clone(&store);
                std::thread::spawn(move || {
                    for i in 0..10_000 {
                        let v = b(&format!("{t}-{i}"));
                        store.lock(0).push(b("k"), vec![v], End::Right).unwrap();
                    }
                })
            })
            .collect();
        let poppers: Vec<_> = (0..4)
            .map(|_| {
                let store = Arc::clone(&store);
                let count = Arc::clone(&popped_count);
                std::thread::spawn(move || {
                    let mut mine = Vec::new();
                    while count.load(Ordering::SeqCst) < TARGET {
                        let got = store.lock(0).pop(b"k", End::Left).unwrap();
                        match got {
                            Some(v) => {
                                if count.fetch_add(1, Ordering::SeqCst) < TARGET {
                                    mine.push(v);
                                } else {
                                    store.lock(0).push(b("k"), vec![v], End::Left).unwrap();
                                }
                            }
                            None => std::thread::yield_now(),
                        }
                    }
                    mine
                })
            })
            .collect();

        for h in pushers {
            h.join().unwrap();
        }
        let mut all: Vec<Bytes> = Vec::new();
        for h in poppers {
            all.extend(h.join().unwrap());
        }
        let mut db = store.lock(0);
        while let Some(v) = db.pop(b"k", End::Left).unwrap() {
            all.push(v);
        }
        let set: HashSet<_> = all.iter().cloned().collect();
        assert_eq!(all.len(), 40_000);
        assert_eq!(set.len(), 40_000);
    }
}
