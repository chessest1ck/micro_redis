use std::sync::Arc;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

use crate::codec::{CodecError, RespCodec};
use crate::reply::Reply;
use crate::session::Session;
use crate::store::Store;

/// One client connection.
///
/// The task exclusively owns its socket and `Session`, so this layer needs no
/// locks; a reply is written only after the request is fully handled, which
/// places each operation's linearization point inside its request/response
/// window. Commands are dispatched only once a complete frame has been
/// decoded, so a partially received request can never take effect.
pub struct Connection {
    framed: Framed<TcpStream, RespCodec>,
    #[allow(dead_code)] // wired in Phase 4
    session: Session,
    #[allow(dead_code)] // wired in Phase 4
    store: Arc<Store>,
}

impl Connection {
    pub fn new(stream: TcpStream, store: Arc<Store>) -> Self {
        Connection {
            framed: Framed::new(stream, RespCodec::new()),
            session: Session::new(),
            store,
        }
    }

    /// Serve one client until it disconnects, an I/O error occurs, or
    /// `shutdown` is cancelled. Returns Ok(()) on clean EOF or shutdown.
    pub async fn run(mut self, shutdown: CancellationToken) -> std::io::Result<()> {
        loop {
            let args = tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                next = self.framed.next() => match next {
                    None => return Ok(()),
                    Some(Ok(args)) => args,
                    Some(Err(CodecError::Protocol(e))) => {
                        // Best effort: tell the client why, then close.
                        let reply = Reply::Error(e.message());
                        tokio::select! {
                            _ = shutdown.cancelled() => {}
                            _ = self.framed.send(reply) => {}
                        }
                        return Ok(());
                    }
                    Some(Err(CodecError::Io(e))) => return Err(e),
                },
            };

            let reply = dispatch(args);

            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                res = self.framed.send(reply) => res.map_err(into_io)?,
            }
        }
    }
}

fn into_io(e: CodecError) -> std::io::Error {
    match e {
        CodecError::Io(e) => e,
        CodecError::Protocol(p) => std::io::Error::other(p.message()),
    }
}

/// PHASE 2 PLACEHOLDER — replaced by command dispatch in Phase 4.
fn dispatch(args: Vec<Bytes>) -> Reply {
    let name = String::from_utf8_lossy(&args[0]);
    Reply::Error(format!(
        "ERR unknown command '{}'",
        name.chars().take(128).collect::<String>()
    ))
}
