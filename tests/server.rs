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
    assert!(ping(&mut c).await.starts_with(b"-ERR"));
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
        assert!(t.await.unwrap().starts_with(b"-ERR"));
    }
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn client_disconnect_does_not_affect_server() {
    let (addr, token, handle) = start().await;
    drop(timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap());
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    assert!(ping(&mut c).await.starts_with(b"-ERR"));
    token.cancel();
    let _ = timeout(T, handle).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_closes_connections_and_returns() {
    let (addr, token, handle) = start().await;
    let mut c = timeout(T, TcpStream::connect(addr)).await.unwrap().unwrap();
    assert!(ping(&mut c).await.starts_with(b"-ERR"));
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

const PING_REPLY: &[u8] = b"-ERR unknown command 'PING'\r\n";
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
    assert_eq!(read_reply(&mut c).await, b"-ERR unknown command 'a  bc'\r\n");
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
