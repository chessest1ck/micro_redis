use bytes::Bytes;

/// A server-to-client RESP2 value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// `+OK\r\n`. Server simple strings are fixed literals ("OK", "PONG").
    Simple(&'static str),
    /// `-ERR ...\r\n`. Text excludes the leading '-' and the CRLF.
    Error(String),
    /// `:42\r\n`
    Integer(i64),
    /// `$3\r\nfoo\r\n` (binary-safe)
    Bulk(Bytes),
    /// `$-1\r\n` — e.g. GET on a missing key.
    NullBulk,
    /// `*-1\r\n` — e.g. BLPOP timeout.
    NullArray,
    /// `*N\r\n` followed by N encoded replies.
    Array(Vec<Reply>),
}
