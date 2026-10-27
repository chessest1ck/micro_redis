//! Every command executes entirely inside one `Store::lock` critical section on
//! the database the session selected, so its linearization point is inside that
//! critical section, which lies inside the command's request/response window;
//! no lock is held across `.await`, and no code path holds two locks, so
//! deadlock is impossible.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard};

use bytes::Bytes;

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

/// One database. All methods are synchronous and run while the caller holds
/// this database's lock, so each call is atomic with respect to every other
/// command on the same database.
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Bytes, Value>,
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
        self.data.insert(key, Value::Str(value));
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
            .entry(key)
            .or_insert_with(|| Value::List(VecDeque::new()));
        let Value::List(list) = entry else {
            return Err(WrongType);
        };
        match end {
            End::Left => values.into_iter().for_each(|v| list.push_front(v)),
            End::Right => values.into_iter().for_each(|v| list.push_back(v)),
        }
        Ok(list.len())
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
