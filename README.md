# Micro-Redis

A small, linearizable, Redis-compatible server written in Rust on [Tokio](https://tokio.rs).
It speaks RESP2, keeps 16 independent in-memory databases, and supports `SELECT`, `GET`,
`SET`, `PING`, `EXISTS`, `LPUSH`, `RPUSH`, `BLPOP` and `BRPOP`.

- [Quick start](#quick-start)
- [Talking to it with redis-cli](#talking-to-it-with-redis-cli)
- [Supported commands](#supported-commands)
- [Architecture](#architecture)
- [How the service stays linearizable](#how-the-service-stays-linearizable)
- [Testing](#testing)
- [Known limitations](#known-limitations)

---

## Quick start

**Requirements:** Rust 1.85 or newer (the crate uses edition 2024), and `redis-cli` to talk to
the server. On macOS, `brew install redis` provides `redis-cli`. On Debian or Ubuntu, use
`sudo apt install redis-tools`.

1. Build the release binary:

   ```bash
   cargo build --release
   ```

2. Start the server. It listens on `127.0.0.1:6379` by default.

   ```bash
   ./target/release/micro_redis
   ```

   It prints `micro-redis listening on 127.0.0.1:6379` and keeps running in this terminal.

3. Optional flags:

   | Flag | Default | Meaning |
   |---|---|---|
   | `-p`, `--port <PORT>` | `6379` | TCP port to listen on |
   | `-b`, `--bind <ADDR>` | `127.0.0.1` | Address to bind to. Use `0.0.0.0` to accept clients from other machines |

   For example, `./target/release/micro_redis --port 6380`. If a real Redis already holds port
   6379, pick another port and pass the same `-p` to `redis-cli`. You can also build and run in one
   step with `cargo run --release -- --port 6380`.

4. Stop the server with **Ctrl-C**. It stops accepting connections, closes every client
   (including blocked ones), and exits. Nothing is persisted.

---

## Talking to it with redis-cli

Open a second terminal. Every command below was run against this server with redis-cli 8.10.3.

**One-shot commands:**

```bash
redis-cli PING
redis-cli SET greeting hello
redis-cli GET greeting
redis-cli EXISTS greeting missing
redis-cli RPUSH jobs a b c
redis-cli BLPOP jobs 0
```

The replies are `PONG`, `OK`, `"hello"`, `(integer) 1`, `(integer) 3`, then `"jobs"` and `"a"`.
Add `-p 6380` to each command if you started the server on another port.

**Interactive session:**

```bash
redis-cli
```

Then type commands at the `127.0.0.1:6379>` prompt, and `quit` to leave.

**Choosing a database (0–15).** `SELECT` is only accepted as the **first** command of a
connection (see [Supported commands](#supported-commands)). Choose the database when you start
redis-cli with `-n`, which makes redis-cli send `SELECT` before anything else:

```bash
redis-cli -n 3 SET greeting hola
redis-cli -n 3 GET greeting
redis-cli -n 3
```

The last line opens an interactive session on database 3, with the prompt `127.0.0.1:6379[3]>`.
Typing `SELECT 3` *inside* an interactive session does not work. When redis-cli starts interactively,
it sends `COMMAND DOCS`, `INFO SERVER` and `COMMAND` to fetch command hints, so `SELECT` is never
the first command. This server answers those three with an error, which redis-cli ignores.

**Seeing a blocking pop.** In terminal A, wait on a list with a 30-second timeout:

```bash
redis-cli BLPOP orders 30
```

In terminal B, push to it:

```bash
redis-cli RPUSH orders first
```

Terminal B prints `(integer) 1`. Terminal A immediately prints `"orders"` and `"first"`. If nobody
pushes within the timeout, terminal A prints `(nil)`. The timeout is a float (`BLPOP orders 0.5`
waits half a second), and `0` waits forever.

---

## Supported commands

Behavior follows the [official Redis command reference](https://redis.io/docs/latest/commands/)
except where the course spec, or linearizability, says otherwise. Names are case-insensitive.

| Command | Notes and differences from real Redis | Time complexity |
|---|---|---|
| `PING [message]` | As in Redis. Exempt from linearizability: it never touches a database. | O(1) |
| `SELECT index` | `0`–`15`. **Only allowed as the first command of a connection.** Any other first command, including a failed `SELECT`, closes that window. | O(1) |
| `GET key` | As in Redis. `WRONGTYPE` on a list. | O(1) |
| `SET key value` | Bare form only. Any option such as `EX` or `NX` gives `ERR syntax error`. Overwrites any type. **Blocked `BLPOP`/`BRPOP` callers waiting on `key` are woken with `WRONGTYPE`** (see [The SET case](#the-set-case)). | O(1), plus O(1) per woken waiter |
| `EXISTS key [key ...]` | As in Redis. A key named twice is counted twice. | O(N) keys |
| `LPUSH`/`RPUSH key value [value ...]` | As in Redis. The reply is the list length right after the push, before blocked clients take values from it. | O(1) per value, plus serving waiters |
| `BLPOP`/`BRPOP key [key ...] timeout` | At most **5** keys. The timeout is a double in seconds (`0` = forever). A negative, non-numeric, NaN or infinite timeout is an error. | O(N) keys |

Anything else gets `ERR unknown command '<name>', with args beginning with: ...`. Pipelining,
persistence, `MULTI`/`EXEC`, and RESP3 are not supported (none are required).

---

## Architecture

```
src/
  main.rs        start-up: parse flags, bind, Ctrl-C -> cancel token, run the server
  cli.rs         command-line flags (clap)
  server.rs      accept loop; one Tokio task per connection; graceful shutdown
  connection.rs  per-connection loop: read frame -> parse -> execute -> reply; blocking wait
  codec.rs       RESP2 decoder/encoder (multibulk and inline), with size limits
  session.rs     per-connection state: selected DB and the SELECT-first rule
  command.rs     Command::parse (pure) and execute (takes at most one lock)
  reply.rs       reply type
  store.rs       16 databases, each a Mutex<Db>; data plus blocked-client registry
```

- **Concurrency.** Tokio's multi-threaded runtime runs one task per connection. Each of the 16
  databases is a `std::sync::Mutex<Db>`, padded to its own cache line, so clients on different
  databases never contend. Critical sections are short and never `.await`.
- **Blocking.** A `BLPOP` that finds nothing registers a *waiter* (a `tokio::sync::oneshot`
  sender) in the same `Db` as the data, then the connection task awaits the receiver. It does
  this without holding any lock, and alongside its deadline, shutdown and the socket. A push hands
  a value **directly** to the oldest waiter inside the push's own critical section.
- **Protocol limits.** A line may be at most 64 KiB, a bulk string 512 MiB, and an array 1M
  elements. A protocol error gets an `ERR Protocol error: ...` reply, then the connection closes.

---

## How the service stays linearizable

**Goal:** every request/response interaction, except `PING`, appears to take effect atomically at
a single instant (its *linearization point*). That instant lies between the moment the server
receives the request and the moment it sends the reply. All operations, ordered by those instants,
form a legal sequential Redis execution.

### Rule 1: every effect happens inside one critical section

Every command runs, from start to finish, inside one `Store::lock(db)` critical section on the
client's database (`command::execute`). Its linearization point is any instant inside that critical
section, and the critical section lies inside the request/response window. Because the mutex
serializes critical sections, the linearization points are totally ordered, and each operation
sees exactly the effects of those ordered before it.

Supporting facts:

- **No `.await` while holding a lock.** `MutexGuard` is `!Send`, so a guard held across
  `.await` would not compile inside a spawned task. Clippy's `await_holding_lock` lint is also
  denied (`-D warnings`).
- **No deadlock.** No code path holds two locks, because a command touches exactly one database.
- **SELECT and PING take no lock.** `SELECT` only changes per-connection state.
- **Fail-stop.** If a panic ever poisoned a database lock, the next `Store::lock` aborts the
  process instead of serving possibly inconsistent data. That matches the spec: "If the service
  crashes, it stops and gives up."

### Linearization points

| Operation | Linearization point |
|---|---|
| `GET`, `SET`, `EXISTS`, `LPUSH`, `RPUSH` | Inside the command's own critical section |
| `BLPOP`/`BRPOP`, value available | Inside its own critical section, where `pop_first` takes the value |
| `BLPOP`/`BRPOP`, **served later** | Inside the critical section of the `LPUSH`/`RPUSH` that hands it the value, ordered right after that push. The push happens after the pop's request arrived (the pop was already registered) and before its reply is sent (the reply is sent only after the hand-off), so the point is inside the pop's window. |
| `BLPOP`/`BRPOP`, **times out** (`nil`) | Inside the critical section of `command::resolve_timeout`, at the moment `Db::unblock` finds the waiter still registered |
| `BLPOP`/`BRPOP`, **woken by `SET`** (`WRONGTYPE`) | Inside the `SET`'s critical section, ordered right after the `SET` |

### Two invariants (they hold whenever no lock is held)

- **I1: a waiter only waits on missing keys.** Every key of every registered waiter is absent
  from the database. This is why a `nil` after a timeout and the order of hand-offs are legal.
  - A waiter is registered (`Db::block`) only in the critical section where `pop_first` just
    found all its keys missing. A key holding a string gives `WRONGTYPE` immediately, and a
    non-empty list is popped instead.
  - A push keeps serving waiters on its key while the list is non-empty (`Db::serve`). So when the
    push ends, either the list is empty and deleted, or no waiter is left on that key.
  - `SET` removes and wakes every waiter on its key (`Db::wake_wrongtype`).
  - A pop that empties a list deletes the key.
- **I2: each waiter is resolved exactly once.** A waiter leaves the registry (`waiters` plus one
  queue per key) in exactly one critical section, by exactly one of four routes:
  1. served by a push
  2. woken by `SET`
  3. removed by its own timeout
  4. removed by its own disconnect or shutdown

  Its `oneshot` sender is consumed only on the first two routes, after it has been removed. So no
  waiter is served twice, and no value is handed to a waiter that already gave up.

### The four hazards for blocking pops, and how each is closed

**H1: lost wake-up.** This is the classic check-then-sleep race: the client sees the list empty,
a push lands, and then the client goes to sleep forever.
*Closed:* the "all keys empty?" check and the registration happen in **one** critical section
(`execute`, the `BPop` arm). A push either comes before it, so the pop takes the value
immediately, or after it, so the push sees the waiter and serves it.
Tests: `blpop_wakes_on_push`, `multi_key`, `store::concurrent_push_pop_conserves_elements`.

**H2: stealing.** A woken waiter goes back to read the list, and another client's immediate `BLPOP`
takes the value first.
*Closed:* there is no "wake up and retry". The push pops the value and sends it to the waiter
inside the push's own critical section, so the value is never visible in the list in between.
Waiters on a key are served in **FIFO** order of registration. A multi-key waiter is queued on each
of its keys and served once (I2).
Tests: `fifo_order`, `many_waiters_one_push`, `store::serve_is_fifo`, `store::one_push_serves_many`,
`store::multi_key_waiter_served_once`.

**H3: timeout versus delivery.** The timer fires at the same moment a push hands over a value. A
naive implementation either replies `nil` and loses the value, or delivers it twice.
*Closed:* the outcome is decided under the lock. `command::resolve_timeout` locks the database and
calls `unblock(id)`:
- `true`: the waiter was still registered, so it was never served. Its keys are all missing (I1),
  so `nil` is correct at this instant.
- `false`: a push already served it in an earlier critical section, so the value is in the
  channel. The client replies with that value, which is never lost.

The connection's `select!` is `biased;` toward the channel, so an already-delivered value also wins
in the common case.
Tests: `command::resolve_timeout_after_delivery_returns_value` (deterministic: serve first, then
time out), `command::resolve_timeout_unserved_returns_null`, and the stress test
`timeout_push_race_conserves_values`.

**H4: disconnect or shutdown while blocked.**
*Closed:* the connection task locks the database and calls `unblock(id)` before it exits, so a
departed client is never served later and no value goes to a dead socket. If the send fails anyway
(the receiver was dropped without `unblock`, for example by a panic), `serve` puts the value back at
the same end of the list in the same critical section.

The subtle case: **a client is served and then disconnects before its reply is written.** The pop
*has taken effect*: the push removed the value in its critical section, and other clients may
already have observed the shorter list. Only the response was lost. Linearizability allows an
operation whose response never arrives to have taken effect, so the server **does not** put the
value back. Doing so later would fabricate a write that no client issued, ordered after reads that
saw the list without it.
Tests: `disconnect_while_blocked_does_not_lose_value`, `shutdown_while_blocked`,
`store::unblock_deregisters`, `store::dropped_receiver_is_skipped_or_restored`.

### The SET case

Real Redis lets this happen:

1. Client A runs `BLPOP ka kb 0` and blocks.
2. Client B runs `SET ka s`.
3. Client C runs `RPUSH kb v`.
4. A receives `kb`, `v`.

No sequential order explains that reply. Before the `SET`, both lists are empty, so A cannot pop
anything. After the `SET`, a `BLPOP ka kb` must answer `WRONGTYPE`, because `ka` holds a string and
comes first. This server follows the course spec, which requires linearizability, over real Redis.
`SET` wakes every waiter on its key with `WRONGTYPE` inside its own critical section (`Db::set` →
`wake_wrongtype`). By I1, all of that waiter's other keys are missing at that instant, so
`WRONGTYPE` is exactly what a sequential `BLPOP` would answer right after the `SET`.
Tests: `set_wakes_blocked_multikey_pop_with_wrongtype`, `store::set_wakes_waiters_with_wrongtype`,
`command::resolve_timeout_after_set_returns_wrongtype`.

### What linearizability does *not* promise here

FIFO service among blocked clients, and the absence of stealing, are **fairness** properties. A
history where a later client takes a value an earlier waiter wanted is still linearizable. This
server provides FIFO anyway, as Redis does, and tests it separately (`fifo_order`,
`store::serve_is_fifo`). A lost wake-up with a finite timeout is likewise a **liveness** bug: the
waiter would just time out with `nil`. That is why H1 has its own tests.

### Other per-connection behavior

- Commands from one connection are executed strictly in order.
- While a client is blocked, the server keeps reading its socket so that a disconnect is noticed.
  Up to 16 commands that arrive meanwhile are kept and run in order after the block resolves. More
  than that is treated as a disconnect (`command_sent_while_blocked_runs_after`).

---

## Testing

```bash
cargo test
```

This runs **102 tests** (70 unit tests in `src/`, 32 integration tests in `tests/server.rs`) in a
few seconds. The integration tests start a real server on a random port and talk RESP over TCP.

| Area | What is covered |
|---|---|
| Protocol (`codec.rs`, integration) | Multibulk and inline commands, frames split at every byte boundary, binary-safe values, size limits, protocol errors reply then close |
| Commands (`command.rs`) | Every command's valid forms, arity errors, `SET` options rejected, case-insensitivity, unknown-command message, timeout parsing |
| SELECT rule (`session.rs`, integration) | `SELECT` first works; after any command, or after a failed `SELECT`, it is rejected; databases are isolated |
| Store (`store.rs`) | Types and `WRONGTYPE`, list order, deleting emptied lists, waiter registry, FIFO hand-off, multi-key and duplicate keys, failed-send restore, `SET` wake-up, multi-threaded atomicity and element conservation |
| Blocking (integration) | Immediate pop, timeout, wake-up, FIFO, multi-key, `BRPOP` tail, many waiters, disconnect while blocked, timeout/push race, per-DB isolation, commands sent while blocked, shutdown while blocked, `SET` wake-up |
| Server | 50 concurrent clients, disconnects, graceful shutdown (including a client that never reads), unique `RPUSH` lengths under contention |

Lint check:

```bash
cargo clippy --all-targets -- -D warnings
```

**How the tests were checked.** The key tests were *mutation-tested*: the guarded code was
deliberately broken, and the test was confirmed to fail, before the code was restored. For example,
replacing the H3 decision with an unconditional `nil` makes
`resolve_timeout_after_delivery_returns_value` fail. Removing the `SET` wake-up makes three tests
fail. Racing graceful shutdown against a client that never reads hangs without the `select!` on
writes. The randomized timeout/push stress test alone did *not* catch the H3 mutation, which is why
the deterministic unit tests exist.

---

## Known limitations

- **No pipelining, persistence, `MULTI`/`EXEC`, pub/sub, or RESP3** (not required by the spec).
  redis-cli's start-up probes (`COMMAND DOCS`, `INFO SERVER`, `COMMAND`) get "unknown command"
  errors, which redis-cli tolerates.
- **Choose the database with `redis-cli -n`.** `SELECT` cannot be typed mid-session (by design).
- **Serving many waiters on one key** costs O(W·Q) inside the critical section, because each
  served waiter is removed from the queues of its other keys by a linear scan. That is fine at this
  scale. An indexed queue would make it O(W).
- **A panic outside a critical section** ends only that client's connection. The databases stay
  consistent because no lock was held.
