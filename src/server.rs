use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::connection::Connection;
use crate::store::Store;

fn log_result(res: Result<std::io::Result<()>, JoinError>) {
    match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("connection error: {e}"),
        Err(e) => eprintln!("connection task failed: {e}"),
    }
}

/// Accept connections on `listener` until `shutdown` is cancelled, then stop
/// accepting, signal every connection, and wait for all of them to finish.
pub async fn run(listener: TcpListener, shutdown: CancellationToken) -> std::io::Result<()> {
    let store = Arc::new(Store::new());
    let mut connections: JoinSet<std::io::Result<()>> = JoinSet::new();

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _peer)) => {
                    let _ = stream.set_nodelay(true);
                    connections.spawn(
                        Connection::new(stream, Arc::clone(&store)).run(shutdown.child_token()),
                    );
                }
                Err(e) => {
                    eprintln!("accept error: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some(res) = connections.join_next(), if !connections.is_empty() => log_result(res),
        }
    }

    drop(listener);
    while let Some(res) = connections.join_next().await {
        log_result(res);
    }
    Ok(())
}
