//! STOMP over WebSocket (`ws://`) transport adapter.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Buf, Bytes};
use futures::{Sink, Stream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// Subprotocols advertised/accepted for STOMP 1.2 over WebSocket.
const SUBPROTOCOLS: &[&str] = &["v12.stomp", "stomp"];

/// Peeks the start of an accepted TCP stream to detect an HTTP WebSocket
/// upgrade (`GET `). Returns `false` immediately on the first byte for normal
/// STOMP traffic (`CONNECT`, `STOMP`, or heart-beat EOLs).
pub async fn is_websocket_upgrade(stream: &TcpStream) -> io::Result<bool> {
    let mut buf = [0u8; 4];
    for _ in 0..50 {
        let n = stream.peek(&mut buf).await?;
        if n == 0 {
            return Ok(false);
        }
        if buf[..n] != b"GET "[..n] {
            return Ok(false);
        }
        if n == 4 {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(false)
}

/// Upgrades an accepted TCP connection to a WebSocket, negotiating the
/// `v12.stomp` (or `stomp`) subprotocol when offered by the client.
pub async fn accept(stream: TcpStream) -> Result<WsStream<TcpStream>, WsError> {
    let ws = tokio_tungstenite::accept_hdr_async(stream, |req: &Request, mut resp: Response| {
        if let Some(chosen) = negotiate_subprotocol(req) {
            resp.headers_mut().insert("sec-websocket-protocol", chosen);
        }
        Ok(resp)
    })
    .await?;
    Ok(WsStream::new(ws))
}

/// Connects to a STOMP-over-WebSocket endpoint (`ws://host:port/path`).
pub async fn connect(url: &str) -> Result<WsStream<MaybeTlsStream<TcpStream>>, WsError> {
    let mut req = url.into_client_request()?;
    req.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_static("v12.stomp, stomp"),
    );
    let (ws, _) = tokio_tungstenite::connect_async_with_config(req, None, true).await?;
    Ok(WsStream::new(ws))
}

fn negotiate_subprotocol(req: &Request) -> Option<HeaderValue> {
    let offered = req.headers().get("sec-websocket-protocol")?.to_str().ok()?;
    for preferred in SUBPROTOCOLS {
        if offered.split(',').any(|p| p.trim() == *preferred) {
            return Some(HeaderValue::from_static(preferred));
        }
    }
    None
}

/// Adapts a `WebSocketStream` to `AsyncRead + AsyncWrite` so the standard STOMP
/// codec, heart-beat tracker, client, and server sessions work unchanged.
pub struct WsStream<S> {
    inner: WebSocketStream<S>,
    read_buf: Bytes,
    eof: bool,
}

impl<S> WsStream<S> {
    fn new(inner: WebSocketStream<S>) -> Self {
        WsStream {
            inner,
            read_buf: Bytes::new(),
            eof: false,
        }
    }
}

fn ws_err(e: WsError) -> io::Error {
    match e {
        WsError::Io(e) => e,
        other => io::Error::other(other),
    }
}

fn copy_to_read_buf(src: &mut Bytes, dst: &mut ReadBuf<'_>) {
    let n = src.len().min(dst.remaining());
    dst.put_slice(&src[..n]);
    src.advance(n);
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for WsStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.read_buf.is_empty() {
            copy_to_read_buf(&mut this.read_buf, buf);
            return Poll::Ready(Ok(()));
        }
        if this.eof {
            return Poll::Ready(Ok(()));
        }
        loop {
            match ready!(Pin::new(&mut this.inner).poll_next(cx)) {
                None | Some(Ok(Message::Close(_))) => {
                    this.eof = true;
                    return Poll::Ready(Ok(()));
                }
                Some(Ok(Message::Text(t))) => {
                    let bytes = Bytes::from(t);
                    if !bytes.is_empty() {
                        this.read_buf = bytes;
                        copy_to_read_buf(&mut this.read_buf, buf);
                        return Poll::Ready(Ok(()));
                    }
                }
                Some(Ok(Message::Binary(bytes))) => {
                    if !bytes.is_empty() {
                        this.read_buf = bytes;
                        copy_to_read_buf(&mut this.read_buf, buf);
                        return Poll::Ready(Ok(()));
                    }
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
                Some(Err(e)) => return Poll::Ready(Err(ws_err(e))),
            }
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for WsStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        ready!(Pin::new(&mut this.inner).poll_ready(cx)).map_err(ws_err)?;
        // Send UTF-8 frames as Text for compatibility with browser STOMP
        // clients, and fall back to Binary for non-UTF-8 payloads.
        let msg = match std::str::from_utf8(buf) {
            Ok(s) => Message::Text(Utf8Bytes::from(s)),
            Err(_) => Message::Binary(Bytes::copy_from_slice(buf)),
        };
        Pin::new(&mut this.inner).start_send(msg).map_err(ws_err)?;
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner)
            .poll_flush(cx)
            .map_err(ws_err)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner)
            .poll_close(cx)
            .map_err(ws_err)
    }
}
