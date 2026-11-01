//! Parsing is pure and lock-free; `execute` takes at most one database lock,
//! so each data command's linearization point lies inside that critical
//! section; `PING` takes no lock (exempt from linearizability); invalid
//! requests are rejected before any lock and change no state.

use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::reply::Reply;
use crate::session::{SelectPermit, Session};
use crate::store::{Delivery, End, Store, WaiterId, WrongType};

/// A validated client command. Constructed only by `Command::parse`, which
/// guarantees arity (e.g. `Push::values` is never empty).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Ping(Option<Bytes>),
    Get(Bytes),
    Set(Bytes, Bytes),
    Exists(Vec<Bytes>),
    Push {
        key: Bytes,
        values: Vec<Bytes>,
        end: End,
    },
    Select(Bytes),
    /// `timeout: None` = block forever.
    BPop {
        keys: Vec<Bytes>,
        timeout: Option<Duration>,
        end: End,
    },
}

/// What the connection should do next.
#[derive(Debug)]
pub enum Outcome {
    Reply(Reply),
    Block(Blocked),
}

#[derive(Debug)]
pub struct Blocked {
    pub db: u8,
    pub id: WaiterId,
    pub rx: oneshot::Receiver<Delivery>,
    /// `None` = no timeout.
    pub deadline: Option<Instant>,
}

impl Command {
    /// `args` must be non-empty (codec invariant).
    pub fn parse(args: Vec<Bytes>) -> Result<Command, Reply> {
        let n = args.len();
        let name = args[0].clone();
        let mut it = args.into_iter().skip(1);
        let wrong = |name: &'static str| {
            Reply::Error(format!(
                "ERR wrong number of arguments for '{name}' command"
            ))
        };

        if name.eq_ignore_ascii_case(b"PING") {
            match n {
                1 => Ok(Command::Ping(None)),
                2 => Ok(Command::Ping(it.next())),
                _ => Err(wrong("ping")),
            }
        } else if name.eq_ignore_ascii_case(b"GET") {
            match (n, it.next()) {
                (2, Some(k)) => Ok(Command::Get(k)),
                _ => Err(wrong("get")),
            }
        } else if name.eq_ignore_ascii_case(b"SET") {
            match n {
                3 => {
                    let k = it.next().unwrap();
                    let v = it.next().unwrap();
                    Ok(Command::Set(k, v))
                }
                _ if n < 3 => Err(wrong("set")),
                _ => Err(Reply::Error("ERR syntax error".into())),
            }
        } else if name.eq_ignore_ascii_case(b"EXISTS") {
            if n >= 2 {
                Ok(Command::Exists(it.collect()))
            } else {
                Err(wrong("exists"))
            }
        } else if name.eq_ignore_ascii_case(b"LPUSH") || name.eq_ignore_ascii_case(b"RPUSH") {
            let (end, label) = if name.eq_ignore_ascii_case(b"LPUSH") {
                (End::Left, "lpush")
            } else {
                (End::Right, "rpush")
            };
            if n >= 3 {
                let key = it.next().unwrap();
                Ok(Command::Push {
                    key,
                    values: it.collect(),
                    end,
                })
            } else {
                Err(wrong(label))
            }
        } else if name.eq_ignore_ascii_case(b"SELECT") {
            match (n, it.next()) {
                (2, Some(i)) => Ok(Command::Select(i)),
                _ => Err(wrong("select")),
            }
        } else if name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"BRPOP") {
            let (end, label) = if name.eq_ignore_ascii_case(b"BLPOP") {
                (End::Left, "blpop")
            } else {
                (End::Right, "brpop")
            };
            if n < 3 {
                return Err(wrong(label));
            }
            if n > 7 {
                return Err(Reply::Error(format!(
                    "ERR at most 5 keys are allowed for '{label}' command"
                )));
            }
            let mut keys: Vec<Bytes> = it.collect();
            let last = keys.pop().unwrap();
            let timeout = parse_timeout(&last)?;
            Ok(Command::BPop { keys, timeout, end })
        } else {
            let mut rest = String::new();
            for a in it {
                if rest.len() >= 128 {
                    break;
                }
                let take = a.len().min(128 - rest.len());
                rest.push_str(&format!("'{}' ", String::from_utf8_lossy(&a[..take])));
            }
            let shown = &name[..name.len().min(128)];
            Err(Reply::Error(format!(
                "ERR unknown command '{}', with args beginning with: {rest}",
                String::from_utf8_lossy(shown)
            )))
        }
    }
}

fn parse_timeout(raw: &[u8]) -> Result<Option<Duration>, Reply> {
    let t = std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|t| t.is_finite())
        .ok_or_else(|| Reply::Error("ERR timeout is not a float or out of range".into()))?;
    if t < 0.0 {
        return Err(Reply::Error("ERR timeout is negative".into()));
    }
    if t == 0.0 {
        return Ok(None);
    }
    Duration::try_from_secs_f64(t)
        .map(Some)
        .map_err(|_| Reply::Error("ERR timeout is out of range".into()))
}

/// Decide a timed-out block under the DB lock: still registered → never served (`*-1`);
/// already gone → a push served it in an earlier critical section, so the value is in `rx`.
pub fn resolve_timeout(store: &Store, b: &mut Blocked) -> Reply {
    let mut db = store.lock(b.db);
    if db.unblock(b.id) {
        return Reply::NullArray;
    }
    drop(db);
    match b.rx.try_recv() {
        Ok(d) => delivery_reply(d),
        Err(_) => Reply::NullArray,
    }
}

/// Reply for a blocked client's hand-off.
pub fn delivery_reply(d: Delivery) -> Reply {
    match d {
        Ok((k, v)) => Reply::Array(vec![Reply::Bulk(k), Reply::Bulk(v)]),
        Err(WrongType) => wrong_type(),
    }
}

fn wrong_type() -> Reply {
    Reply::Error(WrongType::MESSAGE.into())
}

pub fn execute(
    cmd: Command,
    permit: Option<SelectPermit>,
    session: &mut Session,
    store: &Store,
) -> Outcome {
    let reply = match cmd {
        Command::Ping(None) => Reply::Simple("PONG"),
        Command::Ping(Some(m)) => Reply::Bulk(m),
        Command::Select(i) => match session.select(permit, &i) {
            Ok(()) => Reply::Simple("OK"),
            Err(e) => Reply::Error(e.message().into()),
        },
        Command::Get(k) => {
            let db = store.lock(session.db());
            match db.get(&k) {
                Ok(Some(v)) => Reply::Bulk(v),
                Ok(None) => Reply::NullBulk,
                Err(WrongType) => wrong_type(),
            }
        }
        Command::Set(k, v) => {
            let mut db = store.lock(session.db());
            db.set(k, v);
            Reply::Simple("OK")
        }
        Command::Exists(ks) => {
            let db = store.lock(session.db());
            Reply::Integer(db.exists(&ks))
        }
        Command::Push { key, values, end } => {
            let mut db = store.lock(session.db());
            match db.push(key, values, end) {
                Ok(n) => Reply::Integer(n as i64),
                Err(WrongType) => wrong_type(),
            }
        }
        Command::BPop { keys, timeout, end } => {
            let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
            let mut db = store.lock(session.db());
            match db.pop_first(&keys, end) {
                Err(WrongType) => wrong_type(),
                Ok(Some((k, v))) => Reply::Array(vec![Reply::Bulk(k), Reply::Bulk(v)]),
                Ok(None) => {
                    let (id, rx) = db.block(keys, end);
                    return Outcome::Block(Blocked {
                        db: session.db(),
                        id,
                        rx,
                        deadline,
                    });
                }
            }
        }
    };
    Outcome::Reply(reply)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|s| Bytes::copy_from_slice(s.as_bytes()))
            .collect()
    }

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn err(s: &str) -> Reply {
        Reply::Error(s.into())
    }

    fn wrong(name: &str) -> Reply {
        err(&format!(
            "ERR wrong number of arguments for '{name}' command"
        ))
    }

    #[test]
    fn parse_valid_forms() {
        assert_eq!(Command::parse(args(&["PING"])), Ok(Command::Ping(None)));
        assert_eq!(
            Command::parse(args(&["PING", "msg"])),
            Ok(Command::Ping(Some(b("msg"))))
        );
        assert_eq!(
            Command::parse(args(&["GET", "k"])),
            Ok(Command::Get(b("k")))
        );
        assert_eq!(
            Command::parse(args(&["SET", "k", "v"])),
            Ok(Command::Set(b("k"), b("v")))
        );
        assert_eq!(
            Command::parse(args(&["EXISTS", "a", "b", "a"])),
            Ok(Command::Exists(vec![b("a"), b("b"), b("a")]))
        );
        assert_eq!(
            Command::parse(args(&["LPUSH", "k", "a", "b"])),
            Ok(Command::Push {
                key: b("k"),
                values: vec![b("a"), b("b")],
                end: End::Left
            })
        );
        assert_eq!(
            Command::parse(args(&["RPUSH", "k", "a"])),
            Ok(Command::Push {
                key: b("k"),
                values: vec![b("a")],
                end: End::Right
            })
        );
        assert_eq!(
            Command::parse(args(&["SELECT", "1"])),
            Ok(Command::Select(b("1")))
        );
    }

    #[test]
    fn parse_case_insensitive() {
        assert_eq!(
            Command::parse(args(&["get", "k"])),
            Ok(Command::Get(b("k")))
        );
        assert_eq!(
            Command::parse(args(&["GeT", "k"])),
            Ok(Command::Get(b("k")))
        );
        assert!(matches!(
            Command::parse(args(&["lpush", "k", "v"])),
            Ok(Command::Push { end: End::Left, .. })
        ));
    }

    #[test]
    fn parse_wrong_arity() {
        let cases: [(&[&str], &str); 9] = [
            (&["PING", "a", "b"], "ping"),
            (&["GET"], "get"),
            (&["GET", "a", "b"], "get"),
            (&["SET", "k"], "set"),
            (&["EXISTS"], "exists"),
            (&["LPUSH", "k"], "lpush"),
            (&["RPUSH"], "rpush"),
            (&["SELECT"], "select"),
            (&["SELECT", "1", "2"], "select"),
        ];
        for (a, name) in cases {
            assert_eq!(Command::parse(args(a)), Err(wrong(name)), "{a:?}");
        }
    }

    #[test]
    fn parse_set_syntax_error() {
        assert_eq!(
            Command::parse(args(&["SET", "k", "v", "EX", "10"])),
            Err(err("ERR syntax error"))
        );
    }

    #[test]
    fn parse_unknown() {
        assert_eq!(
            Command::parse(args(&["FOO"])),
            Err(err("ERR unknown command 'FOO', with args beginning with: "))
        );
        assert_eq!(
            Command::parse(args(&["FOO", "a", "b"])),
            Err(err(
                "ERR unknown command 'FOO', with args beginning with: 'a' 'b' "
            ))
        );
    }

    #[test]
    fn parse_unknown_truncation() {
        let long = "x".repeat(200);
        let Err(Reply::Error(m)) = Command::parse(args(&[&long])) else {
            panic!()
        };
        assert_eq!(
            m,
            format!(
                "ERR unknown command '{}', with args beginning with: ",
                "x".repeat(128)
            )
        );

        let a = "a".repeat(100);
        let bb = "b".repeat(100);
        let Err(Reply::Error(m)) = Command::parse(args(&["FOO", &a, &bb, "c"])) else {
            panic!()
        };
        // First arg consumes 103 bytes of `rest` (quotes + space), so the
        // second is cut to 128 - 103 = 25 bytes; rest is then >= 128.
        assert_eq!(
            m,
            format!(
                "ERR unknown command 'FOO', with args beginning with: '{a}' '{}' ",
                "b".repeat(25)
            )
        );
    }

    fn reply(o: Outcome) -> Reply {
        match o {
            Outcome::Reply(r) => r,
            Outcome::Block(_) => panic!("unexpected Block"),
        }
    }

    fn run_outcome(cmd: &[&str], store: &Store, session: &mut Session) -> Outcome {
        let permit = session.begin_command();
        match Command::parse(args(cmd)) {
            Ok(c) => execute(c, permit, session, store),
            Err(r) => Outcome::Reply(r),
        }
    }

    fn run(cmd: &[&str], store: &Store, session: &mut Session) -> Reply {
        reply(run_outcome(cmd, store, session))
    }

    fn setup() -> (Store, Session) {
        (Store::new(), Session::new())
    }

    #[test]
    fn exec_set_get() {
        let (st, mut s) = setup();
        assert_eq!(run(&["SET", "k", "v"], &st, &mut s), Reply::Simple("OK"));
        assert_eq!(run(&["GET", "k"], &st, &mut s), Reply::Bulk(b("v")));
        assert_eq!(run(&["GET", "missing"], &st, &mut s), Reply::NullBulk);
    }

    #[test]
    fn exec_lists_and_wrongtype() {
        let (st, mut s) = setup();
        assert_eq!(
            run(&["RPUSH", "l", "a", "b"], &st, &mut s),
            Reply::Integer(2)
        );
        assert_eq!(run(&["LPUSH", "l", "c"], &st, &mut s), Reply::Integer(3));
        assert_eq!(run(&["GET", "l"], &st, &mut s), err(WrongType::MESSAGE));
        run(&["SET", "s", "v"], &st, &mut s);
        assert_eq!(
            run(&["LPUSH", "s", "x"], &st, &mut s),
            err(WrongType::MESSAGE)
        );
    }

    #[test]
    fn exec_exists() {
        let (st, mut s) = setup();
        run(&["SET", "k", "v"], &st, &mut s);
        run(&["RPUSH", "l", "a"], &st, &mut s);
        assert_eq!(
            run(&["EXISTS", "k", "l", "missing", "k"], &st, &mut s),
            Reply::Integer(3)
        );
    }

    #[test]
    fn exec_ping() {
        let (st, mut s) = setup();
        assert_eq!(run(&["PING"], &st, &mut s), Reply::Simple("PONG"));
        assert_eq!(run(&["PING", "hi"], &st, &mut s), Reply::Bulk(b("hi")));
    }

    #[test]
    fn exec_select_routes_to_db() {
        let (st, mut s) = setup();
        assert_eq!(run(&["SELECT", "2"], &st, &mut s), Reply::Simple("OK"));
        run(&["SET", "k", "v"], &st, &mut s);
        assert_eq!(st.lock(2).get(b"k"), Ok(Some(b("v"))));
        assert_eq!(st.lock(0).get(b"k"), Ok(None));
    }

    #[test]
    fn exec_select_after_ping_rejected() {
        let (st, mut s) = setup();
        run(&["PING"], &st, &mut s);
        assert_eq!(
            run(&["SELECT", "1"], &st, &mut s),
            err("ERR SELECT is only allowed as the first command of a session")
        );
    }

    #[test]
    fn parse_bpop() {
        assert_eq!(
            Command::parse(args(&["BLPOP", "q", "0"])),
            Ok(Command::BPop {
                keys: vec![b("q")],
                timeout: None,
                end: End::Left
            })
        );
        assert_eq!(
            Command::parse(args(&["brpop", "a", "b", "1.5"])),
            Ok(Command::BPop {
                keys: vec![b("a"), b("b")],
                timeout: Some(Duration::from_secs_f64(1.5)),
                end: End::Right
            })
        );
        assert!(matches!(
            Command::parse(args(&["BLPOP", "q", "0.0"])),
            Ok(Command::BPop { timeout: None, .. })
        ));
        assert_eq!(Command::parse(args(&["BLPOP", "q"])), Err(wrong("blpop")));
        assert_eq!(Command::parse(args(&["BRPOP", "q"])), Err(wrong("brpop")));
        for (name, label) in [("BLPOP", "blpop"), ("BRPOP", "brpop")] {
            assert_eq!(
                Command::parse(args(&[name, "1", "2", "3", "4", "5", "6", "0"])),
                Err(err(&format!(
                    "ERR at most 5 keys are allowed for '{label}' command"
                )))
            );
        }
        for bad in ["abc", "nan", "inf"] {
            assert_eq!(
                Command::parse(args(&["BLPOP", "q", bad])),
                Err(err("ERR timeout is not a float or out of range")),
                "{bad}"
            );
        }
        assert_eq!(
            Command::parse(args(&["BLPOP", "q", "-1"])),
            Err(err("ERR timeout is negative"))
        );
        assert_eq!(
            Command::parse(args(&["BLPOP", "q", "1e300"])),
            Err(err("ERR timeout is out of range"))
        );
    }

    #[test]
    fn exec_bpop() {
        let (st, mut s) = setup();
        run(&["RPUSH", "q", "a"], &st, &mut s);
        assert_eq!(
            run(&["BLPOP", "q", "0"], &st, &mut s),
            Reply::Array(vec![Reply::Bulk(b("q")), Reply::Bulk(b("a"))])
        );
        assert!(matches!(
            run_outcome(&["BLPOP", "empty", "0"], &st, &mut s),
            Outcome::Block(_)
        ));
        assert_eq!(st.lock(0).waiter_count(), 1);
        run(&["SET", "s", "x"], &st, &mut s);
        assert_eq!(
            run(&["BLPOP", "s", "0"], &st, &mut s),
            err(WrongType::MESSAGE)
        );
    }

    fn block_on_q(st: &Store, s: &mut Session) -> Blocked {
        match run_outcome(&["BLPOP", "q", "0"], st, s) {
            Outcome::Block(b) => b,
            Outcome::Reply(r) => panic!("expected Block, got {r:?}"),
        }
    }

    #[test]
    fn resolve_timeout_after_delivery_returns_value() {
        let (st, mut s) = setup();
        let mut blk = block_on_q(&st, &mut s);
        st.lock(0).push(b("q"), vec![b("x")], End::Right).unwrap();
        assert_eq!(
            resolve_timeout(&st, &mut blk),
            Reply::Array(vec![Reply::Bulk(b("q")), Reply::Bulk(b("x"))])
        );
        let db = st.lock(0);
        assert_eq!(db.waiter_count(), 0);
        assert_eq!(db.exists(&[b("q")]), 0);
    }

    #[test]
    fn resolve_timeout_after_set_returns_wrongtype() {
        let (st, mut s) = setup();
        let Outcome::Block(mut blk) = run_outcome(&["BLPOP", "a", "b", "0"], &st, &mut s) else {
            panic!("expected Block");
        };
        assert_eq!(run(&["SET", "a", "x"], &st, &mut s), Reply::Simple("OK"));
        assert_eq!(resolve_timeout(&st, &mut blk), err(WrongType::MESSAGE));
        assert_eq!(st.lock(0).waiter_count(), 0);
    }

    #[test]
    fn resolve_timeout_unserved_returns_null() {
        let (st, mut s) = setup();
        let mut blk = block_on_q(&st, &mut s);
        assert_eq!(resolve_timeout(&st, &mut blk), Reply::NullArray);
        let mut db = st.lock(0);
        assert_eq!(db.waiter_count(), 0);
        assert_eq!(db.queued_count(), 0);
        assert_eq!(db.push(b("q"), vec![b("x")], End::Right), Ok(1));
        assert_eq!(db.pop(b"q", End::Left), Ok(Some(b("x"))));
    }
}
