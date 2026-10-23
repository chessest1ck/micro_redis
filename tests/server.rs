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
