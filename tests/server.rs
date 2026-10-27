use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use micro_redis::server;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

const T: Duration = Duration::from_secs(2);

async fn start() -> (
    SocketAddr,
    CancellationToken,
    JoinHandle<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let token = CancellationToken::new();
    let handle = tokio::spawn(server::run(listener, token.clone()));
    (addr, token, handle)
}

async fn ping(stream: &mut TcpStream) -> Vec<u8> {
    timeout(T, stream.write_all(b"PING\r\n"))
        .await
        .unwrap()
        .unwrap();
    let mut buf = [0u8; 256];
    let n = timeout(T, stream.read(&mut buf)).await.unwrap().unwrap();
    buf[..n].to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn accepts_and_replies() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    assert_eq!(ping(&mut c).await, b"+PONG\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn many_concurrent_clients() {
    let (addr, token, handle) = start().await;
    let tasks: Vec<_> = (0..50)
        .map(|_| {
            tokio::spawn(async move {
                let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
                ping(&mut c).await
            })
        })
        .collect();
    for t in tasks {
        assert_eq!(t.await.unwrap(), b"+PONG\r\n");
    }
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn client_disconnect_does_not_affect_server() {
    let (addr, token, handle) = start().await;
    drop(timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap());
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    assert_eq!(ping(&mut c).await, b"+PONG\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_closes_connections_and_returns() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    assert_eq!(ping(&mut c).await, b"+PONG\r\n");
    token.cancel();
    let res = timeout(T, handle).await;
    assert!(matches!(res, Ok(Ok(Ok(())))));
    let mut buf = [0u8; 16];
    let n = timeout(T, c.read(&mut buf)).await.unwrap().unwrap();
    assert_eq!(n, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_new_connections_after_shutdown() {
    let (addr, token, handle) = start().await;
    token.cancel();
    assert!(matches!(timeout(T, handle).await, Ok(Ok(Ok(())))));
    match timeout(T, TcpStream::connect(addr)).await.unwrap() {
        Err(_) => {}
        Ok(mut c) => {
            let _ = c.write_all(b"PING\r\n").await;
            let mut buf = [0u8; 16];
            match timeout(T, c.read(&mut buf)).await.unwrap() {
                Ok(0) | Err(_) => {}
                Ok(n) => panic!("unexpected {n} bytes after shutdown"),
            }
        }
    }
}

const PING_REPLY: &[u8] = b"+PONG\r\n";
const RESP_PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

async fn read_reply(stream: &mut TcpStream) -> Vec<u8> {
    let mut buf = [0u8; 256];
    let n = timeout(T, stream.read(&mut buf)).await.unwrap().unwrap();
    buf[..n].to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn resp_array_command() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    c.write_all(RESP_PING).await.unwrap();
    assert_eq!(read_reply(&mut c).await, PING_REPLY);
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fragmented_frame_waits_for_completion() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    c.write_all(b"*1\r\n$4\r\nPI").await.unwrap();
    let mut buf = [0u8; 256];
    assert!(
        timeout(Duration::from_millis(150), c.read(&mut buf))
            .await
            .is_err()
    );
    c.write_all(b"NG\r\n").await.unwrap();
    assert_eq!(read_reply(&mut c).await, PING_REPLY);
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn protocol_error_replies_then_closes() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    c.write_all(b"*1\r\n:5\r\n").await.unwrap();
    let reply = read_reply(&mut c).await;
    assert!(reply.starts_with(b"-ERR Protocol error: expected '$', got ':'"));
    let mut buf = [0u8; 16];
    let n = timeout(T, c.read(&mut buf)).await.unwrap().unwrap();
    assert_eq!(n, 0);
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn binary_safe_argument() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    c.write_all(b"*1\r\n$5\r\na\r\nbc\r\n").await.unwrap();
    assert_eq!(read_reply(&mut c).await, b"-ERR unknown command 'a  bc', with args beginning with: \r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sequential_commands_one_connection() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    for _ in 0..10 {
        c.write_all(RESP_PING).await.unwrap();
        assert_eq!(read_reply(&mut c).await, PING_REPLY);
    }
    token.cancel();
    let _ = timeout(T, handle).await;
}

async fn cmd(stream: &mut TcpStream, parts: &[&[u8]]) -> Vec<u8> {
    let mut req = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        req.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        req.extend_from_slice(p);
        req.extend_from_slice(b"\r\n");
    }
    timeout(T, stream.write_all(&req)).await.unwrap().unwrap();
    let mut buf = Vec::new();
    loop {
        let mut chunk = [0u8; 4096];
        let n = timeout(T, stream.read(&mut chunk)).await.unwrap().unwrap();
        assert!(n > 0, "connection closed mid-reply");
        buf.extend_from_slice(&chunk[..n]);
        if !buf.ends_with(b"\r\n") {
            continue;
        }
        if buf[0] == b'$' {
            let eol = buf.windows(2).position(|w| w == b"\r\n").unwrap();
            let len: i64 = std::str::from_utf8(&buf[1..eol]).unwrap().parse().unwrap();
            if len >= 0 && buf.len() < eol + 2 + len as usize + 2 {
                continue;
            }
        }
        return buf;
    }
}

async fn connect(addr: SocketAddr) -> TcpStream {
    timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap()
}

const NOT_AT_START: &[u8] = b"-ERR SELECT is only allowed as the first command of a session\r\n";

#[tokio::test(flavor = "multi_thread")]
async fn set_get_roundtrip() {
    let (addr, token, handle) = start().await;
    let mut c = connect(addr).await;
    assert_eq!(cmd(&mut c, &[b"SET", b"k", b"v"]).await, b"+OK\r\n");
    assert_eq!(cmd(&mut c, &[b"GET", b"k"]).await, b"$1\r\nv\r\n");
    assert_eq!(cmd(&mut c, &[b"GET", b"nope"]).await, b"$-1\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_and_wrongtype() {
    let (addr, token, handle) = start().await;
    let mut c = connect(addr).await;
    assert_eq!(cmd(&mut c, &[b"RPUSH", b"l", b"a", b"b"]).await, b":2\r\n");
    assert_eq!(cmd(&mut c, &[b"LPUSH", b"l", b"c"]).await, b":3\r\n");
    assert_eq!(
        cmd(&mut c, &[b"GET", b"l"]).await,
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
    );
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn exists_counts_duplicates() {
    let (addr, token, handle) = start().await;
    let mut c = connect(addr).await;
    assert_eq!(cmd(&mut c, &[b"SET", b"a", b"1"]).await, b"+OK\r\n");
    assert_eq!(cmd(&mut c, &[b"EXISTS", b"a", b"a", b"b"]).await, b":2\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn select_isolates_databases() {
    let (addr, token, handle) = start().await;
    let mut c1 = connect(addr).await;
    assert_eq!(cmd(&mut c1, &[b"SELECT", b"1"]).await, b"+OK\r\n");
    assert_eq!(cmd(&mut c1, &[b"SET", b"k", b"one"]).await, b"+OK\r\n");
    let mut c2 = connect(addr).await;
    assert_eq!(cmd(&mut c2, &[b"GET", b"k"]).await, b"$-1\r\n");
    let mut c3 = connect(addr).await;
    assert_eq!(cmd(&mut c3, &[b"SELECT", b"1"]).await, b"+OK\r\n");
    assert_eq!(cmd(&mut c3, &[b"GET", b"k"]).await, b"$3\r\none\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn select_only_first() {
    let (addr, token, handle) = start().await;
    let mut c = connect(addr).await;
    assert_eq!(cmd(&mut c, &[b"PING"]).await, b"+PONG\r\n");
    assert_eq!(cmd(&mut c, &[b"SELECT", b"1"]).await, NOT_AT_START);
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_select_closes_window() {
    let (addr, token, handle) = start().await;
    let mut c = connect(addr).await;
    assert_eq!(
        cmd(&mut c, &[b"SELECT", b"99"]).await,
        b"-ERR DB index is out of range\r\n"
    );
    assert_eq!(cmd(&mut c, &[b"SELECT", b"1"]).await, NOT_AT_START);
    assert_eq!(cmd(&mut c, &[b"SET", b"k", b"v"]).await, b"+OK\r\n");
    let mut c2 = connect(addr).await;
    assert_eq!(cmd(&mut c2, &[b"GET", b"k"]).await, b"$1\r\nv\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_rpush_lengths_are_unique() {
    let (addr, token, handle) = start().await;
    let tasks: Vec<_> = (0..20)
        .map(|client| {
            tokio::spawn(async move {
                let mut c = connect(addr).await;
                let mut lens = Vec::new();
                for i in 0..100 {
                    let v = format!("{client}-{i}");
                    let r = cmd(&mut c, &[b"RPUSH", b"q", v.as_bytes()]).await;
                    let s = std::str::from_utf8(&r).unwrap();
                    lens.push(s.trim_start_matches(':').trim_end().parse::<i64>().unwrap());
                }
                lens
            })
        })
        .collect();
    let mut seen = HashSet::new();
    for t in tasks {
        for n in t.await.unwrap() {
            assert!(seen.insert(n), "duplicate length {n}");
        }
    }
    assert_eq!(seen, (1..=2000).collect::<HashSet<i64>>());
    let mut c = connect(addr).await;
    assert_eq!(cmd(&mut c, &[b"EXISTS", b"q"]).await, b":1\r\n");
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_with_non_reading_client() {
    let (addr, token, handle) = start().await;
    let mut c = connect(addr).await;
    let big = vec![b'x'; 1024 * 1024];
    assert_eq!(cmd(&mut c, &[b"SET", b"big", &big]).await, b"+OK\r\n");
    let mut c2 = connect(addr).await;
    let writer = tokio::spawn(async move {
        for _ in 0..64 {
            if c2.write_all(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n").await.is_err() {
                break;
            }
        }
        // Keep the socket open and unread until the test ends.
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    token.cancel();
    assert!(matches!(timeout(T, handle).await, Ok(Ok(Ok(())))));
    writer.abort();
}
