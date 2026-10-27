use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::time::sleep_until;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

use crate::codec::{CodecError, RespCodec};
use crate::command::{self, Blocked, Command, Outcome};
use crate::reply::Reply;
use crate::session::Session;
use crate::store::Store;

/// Most frames stashed while blocked; beyond this the client is dropped.
const MAX_PENDING: usize = 16;

/// One client connection.
///
/// The task exclusively owns its socket and `Session`, so this layer needs no
/// locks; a reply is written only after the request is fully handled, which
/// places each operation's linearization point inside its request/response
/// window. Commands are dispatched only once a complete frame has been
/// decoded, so a partially received request can never take effect.
pub struct Connection {
    framed: Framed<TcpStream, RespCodec>,
    session: Session,
    store: Arc<Store>,
    pending: VecDeque<Vec<Bytes>>,
}

impl Connection {
    pub fn new(stream: TcpStream, store: Arc<Store>) -> Self {
        Connection {
            framed: Framed::new(stream, RespCodec::new()),
            session: Session::new(),
            store,
            pending: VecDeque::new(),
        }
    }

    /// Serve one client until it disconnects, an I/O error occurs, or
    /// `shutdown` is cancelled. Returns Ok(()) on clean EOF or shutdown.
    pub async fn run(mut self, shutdown: CancellationToken) -> std::io::Result<()> {
        loop {
            let args = if let Some(args) = self.pending.pop_front() {
                args
            } else {
                tokio::select! {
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
                }
            };

            let permit = self.session.begin_command();
            let outcome = match Command::parse(args) {
                Ok(cmd) => command::execute(cmd, permit, &mut self.session, &self.store),
                Err(reply) => Outcome::Reply(reply),
            };
            let reply = match outcome {
                Outcome::Reply(r) => r,
                Outcome::Block(b) => match self.wait(b, &shutdown).await {
                    Some(r) => r,
                    None => return Ok(()),
                },
            };

            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                res = self.framed.send(reply) => res.map_err(into_io)?,
            }
        }
    }

    /// Wait for a hand-off, the deadline, shutdown, or the client vanishing.
    /// The served/timed-out decision is made under the DB lock; if the client
    /// vanishes after being served, the pop has taken effect and its response
    /// is lost — the value is deliberately not reinserted, since other clients
    /// may already have observed the list without it.
    async fn wait(&mut self, mut b: Blocked, shutdown: &CancellationToken) -> Option<Reply> {
        loop {
            tokio::select! {
                biased;
                res = &mut b.rx => return Some(match res {
                    Ok(d) => delivery_reply(d),
                    Err(_) => Reply::NullArray,
                }),
                _ = sleep_until_opt(b.deadline) => return Some(command::resolve_timeout(&self.store, &mut b)),
                _ = shutdown.cancelled() => {
                    self.store.lock(b.db).unblock(b.id);
                    return None;
                }
                next = self.framed.next() => match next {
                    Some(Ok(args)) if self.pending.len() < MAX_PENDING => {
                        self.pending.push_back(args);
                    }
                    _ => {
                        self.store.lock(b.db).unblock(b.id);
                        return None;
                    }
                },
            }
        }
    }
}

async fn sleep_until_opt(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(t) => sleep_until(t).await,
        None => std::future::pending().await,
    }
}

fn delivery_reply((k, v): (Bytes, Bytes)) -> Reply {
    Reply::Array(vec![Reply::Bulk(k), Reply::Bulk(v)])
}

fn into_io(e: CodecError) -> std::io::Error {
    match e {
        CodecError::Io(e) => e,
        CodecError::Protocol(p) => std::io::Error::other(p.message()),
    }
}
