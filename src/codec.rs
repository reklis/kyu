//! tokio-util codec for the STOMP 1.2 wire format.

use std::ops::Range;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use memchr::{memchr, memchr2};
use smallvec::SmallVec;
use tokio_util::codec::{Decoder, Encoder};

use crate::frame::{Command, Frame, Str};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    Frame(Frame),
    Heartbeat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_frame_size: usize,
    pub max_headers: usize,
    pub max_header_length: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_frame_size: 16 * 1024 * 1024,
            max_headers: 1000,
            max_header_length: 64 * 1024,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("malformed header: {0}")]
    MalformedHeader(String),
    #[error("invalid escape sequence in header")]
    InvalidEscape,
    #[error("headers are not valid UTF-8")]
    InvalidUtf8,
    #[error("invalid content-length header")]
    InvalidContentLength,
    #[error("frame body not terminated by NULL")]
    MissingNull,
    #[error("frame too large")]
    FrameTooLarge,
    #[error("too many headers")]
    TooManyHeaders,
    #[error("header line too long")]
    HeaderTooLong,
    #[error("{0:?} frames must not have a body")]
    BodyNotAllowed(Command),
    #[error("header cannot be encoded: {0}")]
    UnencodableHeader(String),
}

#[derive(Debug, Clone, Default)]
pub struct StompCodec {
    limits: Limits,
    pending: PendingFrame,
}

impl StompCodec {
    #[must_use]
    pub fn new() -> StompCodec {
        StompCodec::default()
    }

    #[must_use]
    pub fn with_limits(limits: Limits) -> StompCodec {
        StompCodec {
            limits,
            pending: PendingFrame::default(),
        }
    }
}

impl Decoder for StompCodec {
    type Item = Item;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Item>, CodecError> {
        if src.len() < self.pending.scanned_to {
            self.pending.clear();
        }
        if self.pending.scanned_to == 0
            && let Some(eol) = decode_eol(src)
        {
            return eol;
        }
        let result = self.pending.decode(src, &self.limits);
        if !matches!(result, Ok(None)) {
            self.pending.clear();
        }
        result
    }
}

/// An EOL outside a frame is a heart-beat (this also covers the optional
/// EOLs that may follow a frame's NULL octet). Returns `None` if `src`
/// starts with a frame instead.
fn decode_eol(src: &mut BytesMut) -> Option<Result<Option<Item>, CodecError>> {
    let len = match (src.first(), src.get(1)) {
        (None, _) | (Some(b'\r'), None) => return Some(Ok(None)),
        (Some(b'\n'), _) => 1,
        (Some(b'\r'), Some(b'\n')) => 2,
        (Some(b'\r'), Some(_)) => {
            return Some(Err(CodecError::MalformedHeader(
                "bare carriage return".into(),
            )));
        }
        _ => return None,
    };
    src.advance(len);
    Some(Ok(Some(Item::Heartbeat)))
}

#[derive(Debug, Clone, Copy)]
struct HeaderLine {
    colon: usize,
    newline: usize,
}

/// Offsets into the unconsumed read buffer. Both the header and body scans
/// resume where they stopped, even when a single line spans several reads.
#[derive(Debug, Clone, Default)]
struct PendingFrame {
    command_end: usize,
    /// Start of the current line, or start of the body once the head is complete.
    line_start: usize,
    scanned_to: usize,
    head_complete: bool,
    /// Typical SEND, MESSAGE and ACK frames fit inline; reuse spill capacity
    /// if this connection regularly sends more headers.
    lines: SmallVec<[HeaderLine; 6]>,
    content_length: Option<usize>,
}

enum Body {
    Complete(usize),
    /// Additional buffer capacity to reserve while waiting for the body.
    More(usize),
}

impl PendingFrame {
    fn clear(&mut self) {
        self.command_end = 0;
        self.line_start = 0;
        self.scanned_to = 0;
        self.head_complete = false;
        self.lines.clear();
        self.content_length = None;
    }

    fn decode(&mut self, src: &mut BytesMut, limits: &Limits) -> Result<Option<Item>, CodecError> {
        let new_head = !self.head_complete;
        if new_head && !self.scan_head(src, limits)? {
            return Ok(None);
        }
        let body = self.find_body_end(src, limits);
        if let Ok(Body::Complete(end)) = body {
            return self.take_frame(src, end).map(Some);
        }
        // Reject invalid UTF-8 as soon as the head arrives, before reserving
        // space for a body. Complete frames validate UTF-8 in take_frame.
        if new_head {
            utf8(&src[..self.line_start])?;
        }
        if let Body::More(additional) = body?
            && additional > 0
        {
            src.reserve(additional);
        }
        Ok(None)
    }

    fn scan_head(&mut self, src: &[u8], limits: &Limits) -> Result<bool, CodecError> {
        while let Some(nl) = memchr(b'\n', &src[self.scanned_to..]) {
            let newline = self.scanned_to + nl;
            let start = self.line_start;
            let line = trim_cr(&src[start..newline]);
            self.line_start = newline + 1;
            self.scanned_to = self.line_start;
            if line.is_empty() {
                self.head_complete = true;
                return Ok(true);
            }
            if self.line_start > limits.max_frame_size {
                return Err(CodecError::FrameTooLarge);
            }
            if start == 0 {
                self.command_end = self.line_start;
            } else {
                let colon = self.header_colon(line, limits)? + start;
                self.lines.push(HeaderLine { colon, newline });
            }
        }
        self.scanned_to = src.len();
        self.check_partial_line(src, limits)?;
        Ok(false)
    }

    fn check_partial_line(&self, src: &[u8], limits: &Limits) -> Result<(), CodecError> {
        // A trailing CR might be the first byte of CRLF, not part of the header.
        if self.line_start > 0 && trim_cr(&src[self.line_start..]).len() > limits.max_header_length
        {
            Err(CodecError::HeaderTooLong)
        } else if src.len() > limits.max_frame_size {
            Err(CodecError::FrameTooLarge)
        } else {
            Ok(())
        }
    }

    /// Validates a complete header line (EOL removed), returning its colon offset.
    fn header_colon(&mut self, line: &[u8], limits: &Limits) -> Result<usize, CodecError> {
        if line.len() > limits.max_header_length {
            return Err(CodecError::HeaderTooLong);
        }
        if self.lines.len() >= limits.max_headers {
            return Err(CodecError::TooManyHeaders);
        }
        let colon = match memchr2(b':', b'\r', line) {
            Some(0) if line[0] == b':' => {
                return Err(CodecError::MalformedHeader("empty header name".into()));
            }
            Some(i) if line[i] == b'\r' => {
                return Err(CodecError::MalformedHeader("bare carriage return".into()));
            }
            Some(colon) => {
                if memchr(b'\r', &line[colon + 1..]).is_some() {
                    return Err(CodecError::MalformedHeader("bare carriage return".into()));
                }
                colon
            }
            None => {
                let line = String::from_utf8_lossy(line).into();
                return Err(CodecError::MalformedHeader(line));
            }
        };
        // The first content-length wins, like every repeated header.
        if self.content_length.is_none() && &line[..colon] == b"content-length" {
            self.content_length = Some(parse_content_length(&line[colon + 1..])?);
        }
        Ok(colon)
    }

    fn find_body_end(&mut self, src: &[u8], limits: &Limits) -> Result<Body, CodecError> {
        if let Some(len) = self.content_length {
            let end = self
                .line_start
                .checked_add(len)
                .ok_or(CodecError::FrameTooLarge)?;
            if end >= limits.max_frame_size {
                return Err(CodecError::FrameTooLarge);
            }
            return match src.get(end) {
                None => Ok(Body::More(end + 1 - src.len())),
                Some(0) => Ok(Body::Complete(end)),
                Some(_) => Err(CodecError::MissingNull),
            };
        }
        match memchr(0, &src[self.scanned_to..]) {
            Some(i) if self.scanned_to + i < limits.max_frame_size => {
                Ok(Body::Complete(self.scanned_to + i))
            }
            _ if src.len() > limits.max_frame_size => Err(CodecError::FrameTooLarge),
            _ => {
                self.scanned_to = src.len();
                Ok(Body::More(0))
            }
        }
    }

    fn take_frame(&self, src: &mut BytesMut, body_end: usize) -> Result<Item, CodecError> {
        // Take the complete frame as one allocation for zero-copy slices.
        let mut raw = src.split_to(body_end + 1).freeze();
        let head = utf8(&raw[..self.line_start])?;
        let line = head
            .get(..self.command_end - 1)
            .ok_or(CodecError::InvalidUtf8)?;
        let command = Command::parse(line.strip_suffix('\r').unwrap_or(line));
        let has_escape = command.escapes_headers()
            && memchr(b'\\', &raw[self.command_end..self.line_start]).is_some();
        let headers = self.slice_headers(&raw, has_escape)?;
        // Transfer the remaining ownership to the body instead of cloning a
        // slice and immediately dropping raw (two atomic refcount updates).
        raw.advance(self.line_start);
        raw.truncate(body_end - self.line_start);
        Ok(Item::Frame(Frame {
            command,
            headers,
            body: raw,
        }))
    }

    fn slice_headers(&self, raw: &Bytes, has_escape: bool) -> Result<Vec<(Str, Str)>, CodecError> {
        let mut headers = Vec::with_capacity(self.lines.len());
        let mut start = self.command_end;
        for &HeaderLine { colon, newline } in &self.lines {
            let end = newline - usize::from(raw[newline - 1] == b'\r');
            headers.push((
                header_name(raw, start..colon, has_escape)?,
                header_field(raw, colon + 1..end, has_escape)?,
            ));
            start = newline + 1;
        }
        Ok(headers)
    }
}

/// Common names need no ownership of the read buffer, avoiding atomic
/// reference-count updates when these strings are cloned or dropped.
fn header_name(raw: &Bytes, range: Range<usize>, has_escape: bool) -> Result<Str, CodecError> {
    let common = match &raw[range.clone()] {
        b"destination" => Some("destination"),
        b"content-length" => Some("content-length"),
        b"subscription" => Some("subscription"),
        b"message-id" => Some("message-id"),
        b"content-type" => Some("content-type"),
        b"ack" => Some("ack"),
        b"id" => Some("id"),
        b"receipt" => Some("receipt"),
        b"receipt-id" => Some("receipt-id"),
        _ => None,
    };
    if let Some(s) = common {
        return Ok(Str::from_static(s));
    }
    header_field(raw, range, has_escape)
}

/// A custom header name or a value: a shared slice, or unescaped text.
fn header_field(raw: &Bytes, range: Range<usize>, has_escape: bool) -> Result<Str, CodecError> {
    // Caller validated UTF-8 on the whole head, and every range boundary is an
    // ASCII delimiter (`\n`, `:`, `\r`), so `range` is on UTF-8 char boundaries.
    if has_escape {
        let bytes = &raw[range.clone()];
        if memchr(b'\\', bytes).is_some() {
            return unescape(bytes).map(Str::from);
        }
    }
    // SAFETY: head is valid UTF-8 and range boundaries are ASCII delimiters.
    Ok(unsafe { Str::from_utf8_unchecked(raw.slice(range)) })
}

fn parse_content_length(v: &[u8]) -> Result<usize, CodecError> {
    if v.is_empty() {
        return Err(CodecError::InvalidContentLength);
    }
    let mut n: usize = 0;
    for &b in v {
        if !b.is_ascii_digit() {
            return Err(CodecError::InvalidContentLength);
        }
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(usize::from(b - b'0')))
            .ok_or(CodecError::InvalidContentLength)?;
    }
    Ok(n)
}

fn trim_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

fn utf8(bytes: &[u8]) -> Result<&str, CodecError> {
    std::str::from_utf8(bytes).map_err(|_| CodecError::InvalidUtf8)
}

fn unescape(bytes: &[u8]) -> Result<String, CodecError> {
    if !bytes.contains(&b'\\') {
        return utf8(bytes).map(str::to_owned);
    }
    let mut out = Vec::with_capacity(bytes.len());
    let mut iter = bytes.iter();
    while let Some(&b) = iter.next() {
        if b != b'\\' {
            out.push(b);
            continue;
        }
        out.push(match iter.next() {
            Some(b'r') => b'\r',
            Some(b'n') => b'\n',
            Some(b'c') => b':',
            Some(b'\\') => b'\\',
            _ => return Err(CodecError::InvalidEscape),
        });
    }
    String::from_utf8(out).map_err(|_| CodecError::InvalidUtf8)
}

/// Writes an unsigned integer in decimal ASCII without going through `core::fmt`.
pub(crate) fn put_u64(dst: &mut BytesMut, mut n: u64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + u8::try_from(n % 10).unwrap();
        n /= 10;
        if n == 0 {
            break;
        }
    }
    dst.put_slice(&buf[i..]);
}

pub(crate) fn put_usize(dst: &mut BytesMut, n: usize) {
    put_u64(dst, u64::try_from(n).unwrap_or(u64::MAX));
}

const ESCAPE_LUT: [u8; 256] = {
    let mut t = [0u8; 256];
    t[b'\\' as usize] = b'\\';
    t[b'\r' as usize] = b'r';
    t[b'\n' as usize] = b'n';
    t[b':' as usize] = b'c';
    t
};

pub(crate) fn escape_into(s: &str, dst: &mut BytesMut) {
    let bytes = s.as_bytes();
    let Some(first) = bytes.iter().position(|&b| ESCAPE_LUT[usize::from(b)] != 0) else {
        dst.put_slice(bytes);
        return;
    };
    dst.put_slice(&bytes[..first]);
    for &b in &bytes[first..] {
        let esc = ESCAPE_LUT[usize::from(b)];
        if esc == 0 {
            dst.put_u8(b);
        } else {
            dst.put_slice(&[b'\\', esc]);
        }
    }
}

/// CONNECT/CONNECTED headers cannot be escaped, so they must not contain
/// characters that would need it.
fn check_unescaped(headers: &[(Str, Str)]) -> Result<(), CodecError> {
    match headers
        .iter()
        .find(|(k, v)| k.contains(['\r', '\n', ':']) || v.contains(['\r', '\n']))
    {
        Some((k, _)) => Err(CodecError::UnencodableHeader(k.to_string())),
        None => Ok(()),
    }
}

fn put_header(dst: &mut BytesMut, name: &str, value: &str, escaped: bool) {
    if escaped {
        escape_into(name, dst);
        dst.put_u8(b':');
        escape_into(value, dst);
    } else {
        dst.put_slice(name.as_bytes());
        dst.put_u8(b':');
        dst.put_slice(value.as_bytes());
    }
    dst.put_u8(b'\n');
}

impl Encoder<Frame> for StompCodec {
    type Error = CodecError;

    fn encode(&mut self, frame: Frame, dst: &mut BytesMut) -> Result<(), CodecError> {
        if !frame.body.is_empty() && !frame.command.allows_body() {
            return Err(CodecError::BodyNotAllowed(frame.command));
        }
        let escaped = frame.command.escapes_headers();
        if !escaped {
            check_unescaped(&frame.headers)?;
        }
        let headers_len: usize = frame
            .headers
            .iter()
            .map(|(k, v)| k.len() + v.len() + 2)
            .sum();
        dst.reserve(frame.command.as_str().len() + headers_len + frame.body.len() + 40);
        dst.put_slice(frame.command.as_str().as_bytes());
        dst.put_u8(b'\n');
        // We always write the correct content-length ourselves.
        for (k, v) in frame.headers.iter().filter(|(k, _)| k != "content-length") {
            put_header(dst, k, v, escaped);
        }
        if !frame.body.is_empty() {
            dst.put_slice(b"content-length:");
            put_usize(dst, frame.body.len());
            dst.put_u8(b'\n');
        }
        dst.put_u8(b'\n');
        dst.put_slice(&frame.body);
        dst.put_u8(0);
        Ok(())
    }
}

impl Encoder<Item> for StompCodec {
    type Error = CodecError;

    fn encode(&mut self, item: Item, dst: &mut BytesMut) -> Result<(), CodecError> {
        match item {
            Item::Frame(frame) => self.encode(frame, dst),
            Item::Heartbeat => {
                dst.put_u8(b'\n');
                Ok(())
            }
        }
    }
}
