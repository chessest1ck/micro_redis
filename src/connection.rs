use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

use crate::session::Session;

/// One client connection.
///
/// The task exclusively owns its socket and `Session`, so this layer needs no
/// locks; a reply is written only after the request is fully handled, which
/// places each operation's linearization point inside its request/response
/// window.
pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
    #[allow(dead_code)] // wired in Phase 4
    session: Session,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Connection {
            stream,
            buffer: BytesMut::with_capacity(4096),
            session: Session::new(),
        }
    }

    /// Serve one client until it disconnects, an I/O error occurs, or
    /// `shutdown` is cancelled. Returns Ok(()) on clean EOF or shutdown.
    pub async fn run(mut self, shutdown: CancellationToken) -> std::io::Result<()> {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                n = self.stream.read_buf(&mut self.buffer) => {
                    if n? == 0 {
                        return Ok(());
                    }
                    // PHASE 1 PLACEHOLDER: replaced by RESP framing in Phase 2.
                    self.buffer.clear();
                    self.stream.write_all(b"-ERR protocol not implemented yet\r\n").await?;
                }
            }
        }
    }
}
