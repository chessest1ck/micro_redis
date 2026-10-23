use std::fmt::Write as _;

use bytes::{BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::reply::Reply;

/// Longest line we will buffer while looking for CRLF (Redis PROTO_INLINE_MAX_SIZE).
pub const MAX_LINE: usize = 64 * 1024;
pub const DEFAULT_MAX_BULK_LEN: usize = 512 * 1024 * 1024;
pub const DEFAULT_MAX_ARRAY_LEN: usize = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct RespCodec {
    max_bulk_len: usize,
    max_array_len: usize,
}

impl RespCodec {
    pub fn new() -> Self {
        Self::with_limits(DEFAULT_MAX_BULK_LEN, DEFAULT_MAX_ARRAY_LEN)
    }

    pub fn with_limits(max_bulk_len: usize, max_array_len: usize) -> Self {
        RespCodec {
            max_bulk_len,
            max_array_len,
        }
    }
}

impl Default for RespCodec {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    InvalidMultibulkLength,
    InvalidBulkLength,
    ExpectedBulk(u8),
    MissingCrlf,
    LineTooLong,
}

impl ProtocolError {
    /// RESP error text (no '-' / CRLF).
    pub fn message(&self) -> String {
        match self {
            ProtocolError::InvalidMultibulkLength => {
                "ERR Protocol error: invalid multibulk length".into()
            }
            ProtocolError::InvalidBulkLength => "ERR Protocol error: invalid bulk length".into(),
            ProtocolError::ExpectedBulk(b) => {
                format!("ERR Protocol error: expected '$', got '{}'", b.escape_ascii())
            }
            ProtocolError::MissingCrlf => {
                "ERR Protocol error: expected CRLF after bulk string".into()
            }
            ProtocolError::LineTooLong => "ERR Protocol error: line too long".into(),
        }
    }
}

#[derive(Debug)]
pub enum CodecError {
    Io(std::io::Error),
    Protocol(ProtocolError),
}

impl From<std::io::Error> for CodecError {
    fn from(e: std::io::Error) -> Self {
        CodecError::Io(e)
    }
}

impl From<ProtocolError> for CodecError {
    fn from(e: ProtocolError) -> Self {
        CodecError::Protocol(e)
    }
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CodecError::Io(e) => write!(f, "io error: {e}"),
            CodecError::Protocol(p) => f.write_str(&p.message()),
        }
    }
}

impl std::error::Error for CodecError {}

/// Index of the `\r` of the first CRLF at or after `start`.
fn find_crlf(src: &[u8], start: usize) -> Option<usize> {
    src.get(start..)?
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|i| start + i)
}

fn parse_i64(line: &[u8]) -> Option<i64> {
    std::str::from_utf8(line).ok()?.parse().ok()
}

/// Result of scanning for a line terminator.
enum Line {
    /// `\r` index of the CRLF.
    At(usize),
    NeedMore,
}

fn header_line(src: &[u8], start: usize) -> Result<Line, ProtocolError> {
    match find_crlf(src, start) {
        Some(cr) => Ok(Line::At(cr)),
        None if src.len() - start > MAX_LINE => Err(ProtocolError::LineTooLong),
        None => Ok(Line::NeedMore),
    }
}

impl RespCodec {
    /// One multibulk attempt. `Ok(None)` means more bytes are needed; `src`
    /// is only consumed when the whole command (or an ignorable `*0`/`*-1`
    /// header, reported as `Some(vec![])`) is present.
    fn decode_multibulk(&self, src: &mut BytesMut) -> Result<Option<Vec<Bytes>>, ProtocolError> {
        let cr = match header_line(src, 0)? {
            Line::At(cr) => cr,
            Line::NeedMore => return Ok(None),
        };
        let count = parse_i64(&src[1..cr])
            .filter(|&c| c <= self.max_array_len as i64)
            .ok_or(ProtocolError::InvalidMultibulkLength)?;
        let mut pos = cr + 2;
        if count <= 0 {
            let _ = src.split_to(pos);
            return Ok(Some(Vec::new()));
        }

        let mut ranges = Vec::new();
        for _ in 0..count {
            if pos == src.len() {
                return Ok(None);
            }
            if src[pos] != b'$' {
                return Err(ProtocolError::ExpectedBulk(src[pos]));
            }
            let cr = match header_line(src, pos)? {
                Line::At(cr) => cr,
                Line::NeedMore => return Ok(None),
            };
            let len = parse_i64(&src[pos + 1..cr])
                .filter(|&l| l >= 0 && l as u64 <= self.max_bulk_len as u64)
                .ok_or(ProtocolError::InvalidBulkLength)? as usize;
            let start = cr + 2;
            if src.len() < start + len + 2 {
                return Ok(None);
            }
            if &src[start + len..start + len + 2] != b"\r\n" {
                return Err(ProtocolError::MissingCrlf);
            }
            ranges.push(start..start + len);
            pos = start + len + 2;
        }

        let frame = src.split_to(pos).freeze();
        Ok(Some(ranges.into_iter().map(|r| frame.slice(r)).collect()))
    }

    fn decode_inline(&self, src: &mut BytesMut) -> Result<Option<Vec<Bytes>>, ProtocolError> {
        let Some(idx) = src.iter().position(|&b| b == b'\n') else {
            if src.len() > MAX_LINE {
                return Err(ProtocolError::LineTooLong);
            }
            return Ok(None);
        };
        let line = src.split_to(idx + 1).freeze();
        let mut end = line.len() - 1;
        if end > 0 && line[end - 1] == b'\r' {
            end -= 1;
        }
        let mut args = Vec::new();
        let mut i = 0;
        while i < end {
            if line[i] == b' ' || line[i] == b'\t' {
                i += 1;
                continue;
            }
            let s = i;
            while i < end && line[i] != b' ' && line[i] != b'\t' {
                i += 1;
            }
            args.push(line.slice(s..i));
        }
        Ok(Some(args))
    }
}

/// Never yields an empty command: `args[0]` always exists for dispatch.
impl Decoder for RespCodec {
    type Item = Vec<Bytes>;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        loop {
            if src.is_empty() {
                return Ok(None);
            }
            let parsed = if src[0] == b'*' {
                self.decode_multibulk(src)?
            } else {
                self.decode_inline(src)?
            };
            match parsed {
                None => return Ok(None),
                Some(args) if args.is_empty() => continue,
                Some(args) => return Ok(Some(args)),
            }
        }
    }

    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.decode(buf)? {
            Some(f) => Ok(Some(f)),
            None => {
                buf.clear();
                Ok(None)
            }
        }
    }
}

fn encode_reply(reply: &Reply, dst: &mut BytesMut) {
    match reply {
        Reply::Simple(s) => {
            debug_assert!(!s.contains(['\r', '\n']));
            dst.put_u8(b'+');
            dst.extend_from_slice(s.as_bytes());
            dst.extend_from_slice(b"\r\n");
        }
        Reply::Error(s) => {
            dst.put_u8(b'-');
            for &b in s.as_bytes() {
                dst.put_u8(if b == b'\r' || b == b'\n' { b' ' } else { b });
            }
            dst.extend_from_slice(b"\r\n");
        }
        Reply::Integer(n) => {
            let _ = write!(dst, ":{n}\r\n");
        }
        Reply::Bulk(b) => {
            let _ = write!(dst, "${}\r\n", b.len());
            dst.extend_from_slice(b);
            dst.extend_from_slice(b"\r\n");
        }
        Reply::NullBulk => dst.extend_from_slice(b"$-1\r\n"),
        Reply::NullArray => dst.extend_from_slice(b"*-1\r\n"),
        Reply::Array(v) => {
            let _ = write!(dst, "*{}\r\n", v.len());
            for r in v {
                encode_reply(r, dst);
            }
        }
    }
}

impl Encoder<Reply> for RespCodec {
    type Error = CodecError;

    fn encode(&mut self, item: Reply, dst: &mut BytesMut) -> Result<(), Self::Error> {
        encode_reply(&item, dst);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn dec(codec: &mut RespCodec, buf: &mut BytesMut) -> Option<Vec<Bytes>> {
        codec.decode(buf).unwrap()
    }

    fn err(codec: &mut RespCodec, input: &[u8]) -> ProtocolError {
        let mut buf = BytesMut::from(input);
        match codec.decode(&mut buf) {
            Err(CodecError::Protocol(p)) => p,
            other => panic!("expected protocol error, got {other:?}"),
        }
    }

    fn enc(r: Reply) -> Vec<u8> {
        let mut dst = BytesMut::new();
        RespCodec::new().encode(r, &mut dst).unwrap();
        dst.to_vec()
    }

    #[test]
    fn decodes_simple_array() {
        let mut c = RespCodec::new();
        let mut buf = BytesMut::from(&b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"[..]);
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("GET"), b("k")]));
        assert!(buf.is_empty());
    }

    #[test]
    fn every_split_point() {
        let frame = b"*3\r\n$3\r\nSET\r\n$0\r\n\r\n$4\r\na\r\nb\r\n";
        let mut c = RespCodec::new();
        for i in 0..frame.len() {
            let mut buf = BytesMut::from(&frame[..i]);
            assert_eq!(dec(&mut c, &mut buf), None, "split at {i}");
            assert_eq!(buf.len(), i, "split at {i}");
        }
        let mut buf = BytesMut::from(&frame[..]);
        assert_eq!(
            dec(&mut c, &mut buf),
            Some(vec![b("SET"), b(""), b("a\r\nb")])
        );
    }

    #[test]
    fn back_to_back_commands() {
        let mut c = RespCodec::new();
        let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"[..]);
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("PING")]));
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("GET"), b("k")]));
        assert_eq!(dec(&mut c, &mut buf), None);
    }

    #[test]
    fn inline_commands() {
        let mut c = RespCodec::new();
        let mut buf = BytesMut::from(&b"PING\r\n"[..]);
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("PING")]));
        let mut buf = BytesMut::from(&b"  SET  a\tb \n"[..]);
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("SET"), b("a"), b("b")]));
    }

    #[test]
    fn blank_line_skipped() {
        let mut c = RespCodec::new();
        let mut buf = BytesMut::from(&b"\r\nPING\r\n"[..]);
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("PING")]));
    }

    #[test]
    fn empty_multibulk_ignored() {
        let mut c = RespCodec::new();
        let mut buf = BytesMut::from(&b"*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n"[..]);
        assert_eq!(dec(&mut c, &mut buf), Some(vec![b("PING")]));
    }

    #[test]
    fn protocol_errors() {
        let mut c = RespCodec::new();
        assert_eq!(err(&mut c, b"*abc\r\n"), ProtocolError::InvalidMultibulkLength);
        assert_eq!(err(&mut c, b"*1\r\n$x\r\n"), ProtocolError::InvalidBulkLength);
        assert_eq!(err(&mut c, b"*1\r\n$-1\r\n"), ProtocolError::InvalidBulkLength);
        assert_eq!(err(&mut c, b"*1\r\n:1\r\n"), ProtocolError::ExpectedBulk(b':'));
        assert_eq!(err(&mut c, b"*1\r\n$3\r\nabcXY"), ProtocolError::MissingCrlf);
    }

    #[test]
    fn limits_checked_before_payload() {
        let mut c = RespCodec::with_limits(8, 4);
        assert_eq!(err(&mut c, b"*5\r\n"), ProtocolError::InvalidMultibulkLength);
        assert_eq!(err(&mut c, b"*1\r\n$9\r\n"), ProtocolError::InvalidBulkLength);
    }

    #[test]
    fn line_too_long() {
        let mut c = RespCodec::new();
        let inline = vec![b'a'; MAX_LINE + 1];
        assert_eq!(err(&mut c, &inline), ProtocolError::LineTooLong);
        let mut header = vec![b'*'];
        header.extend(std::iter::repeat_n(b'1', MAX_LINE + 1));
        assert_eq!(err(&mut c, &header), ProtocolError::LineTooLong);
    }

    #[test]
    fn decode_eof_discards_partial() {
        let mut c = RespCodec::new();
        let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPI"[..]);
        assert!(c.decode_eof(&mut buf).unwrap().is_none());
        assert!(buf.is_empty());
    }

    #[test]
    fn encodes_each_variant() {
        assert_eq!(enc(Reply::Simple("OK")), b"+OK\r\n");
        assert_eq!(enc(Reply::Error("ERR x".into())), b"-ERR x\r\n");
        assert_eq!(enc(Reply::Integer(42)), b":42\r\n");
        assert_eq!(enc(Reply::Integer(-7)), b":-7\r\n");
        assert_eq!(enc(Reply::Bulk(b("foo"))), b"$3\r\nfoo\r\n");
        assert_eq!(enc(Reply::NullBulk), b"$-1\r\n");
        assert_eq!(enc(Reply::NullArray), b"*-1\r\n");
        assert_eq!(
            enc(Reply::Array(vec![Reply::Integer(1), Reply::NullBulk])),
            b"*2\r\n:1\r\n$-1\r\n"
        );
    }

    #[test]
    fn encoder_edge_cases() {
        assert_eq!(enc(Reply::Error("a\r\nb".into())), b"-a  b\r\n");
        assert_eq!(enc(Reply::Bulk(Bytes::new())), b"$0\r\n\r\n");
        assert_eq!(enc(Reply::Array(vec![])), b"*0\r\n");
        assert_eq!(
            enc(Reply::Array(vec![
                Reply::Bulk(b("k")),
                Reply::Array(vec![Reply::Integer(1)])
            ])),
            b"*2\r\n$1\r\nk\r\n*1\r\n:1\r\n"
        );
    }
}
