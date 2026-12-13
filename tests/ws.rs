#![cfg(feature = "ws")]

use std::time::Duration;

use kyu::client::{AckMode, Client, ConnectOptions, Error, OutgoingMessage};
use kyu::server::{Server, ServerConfig};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

async fn start(config: ServerConfig) -> std::net::SocketAddr {
    let server = Server::bind("127.0.0.1:0", config).await.unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(server.run());
    addr
}

#[tokio::test]
async fn ws_connect_publish_subscribe_and_ack() {
    let addr = start(ServerConfig::default()).await;
    let url = format!("ws://{addr}/stomp");

    let client = Client::connect_ws(&url, ConnectOptions::new("localhost"))
        .await
        .unwrap();
    assert_eq!(client.connected().version, "1.2");

    let mut sub = client
        .subscribe("/queue/ws-basic", AckMode::ClientIndividual)
        .await
        .unwrap();
    client
        .send_confirmed(
            OutgoingMessage::new("/queue/ws-basic")
                .content_type("text/plain")
                .body("hello over websocket"),
        )
        .await
        .unwrap();

    let msg = timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msg.body(), &b"hello over websocket"[..]);
    assert_eq!(msg.header("content-type"), Some("text/plain"));
    client.ack(&msg).await.unwrap();
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn ws_and_tcp_interop_on_same_port() {
    let addr = start(ServerConfig::default()).await;
    let url = format!("ws://{addr}/");

    let tcp = Client::connect(addr, ConnectOptions::new("localhost"))
        .await
        .unwrap();
    let ws = Client::connect_ws(&url, ConnectOptions::new("localhost"))
        .await
        .unwrap();

    let mut ws_topic = ws.subscribe("/topic/chat", AckMode::Auto).await.unwrap();
    let mut tcp_queue = tcp.subscribe("/queue/reply", AckMode::Auto).await.unwrap();

    // TCP -> WebSocket over topic
    tcp.send_confirmed(OutgoingMessage::new("/topic/chat").body("from-tcp"))
        .await
        .unwrap();
    let m1 = timeout(Duration::from_secs(2), ws_topic.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m1.body(), &b"from-tcp"[..]);

    // WebSocket -> TCP over queue
    ws.send_confirmed(OutgoingMessage::new("/queue/reply").body("from-ws"))
        .await
        .unwrap();
    let m2 = timeout(Duration::from_secs(2), tcp_queue.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m2.body(), &b"from-ws"[..]);

    tcp.disconnect().await.unwrap();
    ws.disconnect().await.unwrap();
}

#[tokio::test]
async fn ws_binary_body_with_nulls_and_non_utf8() {
    let addr = start(ServerConfig::default()).await;
    let url = format!("ws://{addr}/ws");

    let client = Client::connect_ws(&url, ConnectOptions::new("localhost"))
        .await
        .unwrap();
    let mut sub = client
        .subscribe("/queue/ws-bin", AckMode::Auto)
        .await
        .unwrap();

    let payload = vec![0x00, 0xFF, 0xFE, 0x01, 0x00, 0x80, 0x42];
    client
        .send_confirmed(
            OutgoingMessage::new("/queue/ws-bin")
                .content_type("application/octet-stream")
                .body(payload.clone()),
        )
        .await
        .unwrap();

    let msg = timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msg.body().as_ref(), payload.as_slice());
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn ws_large_payload_over_4kib() {
    let addr = start(ServerConfig::default()).await;
    let url = format!("ws://{addr}/ws");

    let client = Client::connect_ws(&url, ConnectOptions::new("localhost"))
        .await
        .unwrap();
    let mut sub = client
        .subscribe("/queue/ws-large", AckMode::Auto)
        .await
        .unwrap();

    let payload = vec![b'a'; 64 * 1024];
    client
        .send_confirmed(OutgoingMessage::new("/queue/ws-large").body(payload.clone()))
        .await
        .unwrap();

    let msg = timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msg.body().len(), payload.len());
    assert_eq!(msg.body().as_ref(), payload.as_slice());
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn ws_heartbeats_keep_connection_alive() {
    let addr = start(ServerConfig {
        heartbeat: (50, 50),
        ..ServerConfig::default()
    })
    .await;
    let url = format!("ws://{addr}/ws");

    let client = Client::connect_ws(&url, ConnectOptions::new("localhost").heartbeat(50, 50))
        .await
        .unwrap();
    assert_eq!(client.connected().heartbeat, (50, 50));

    // Wait longer than the read deadline (2 * 50ms + 20ms = 120ms).
    tokio::time::sleep(Duration::from_millis(220)).await;
    client
        .send_confirmed(OutgoingMessage::new("/queue/hb").body("still alive"))
        .await
        .unwrap();
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn ws_negotiates_stomp_subprotocol() {
    let addr = start(ServerConfig::default()).await;
    let url = format!("ws://{addr}/ws");

    // Client offering multiple STOMP versions gets v12.stomp.
    let mut req = url.as_str().into_client_request().unwrap();
    req.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_static("v10.stomp, v11.stomp, v12.stomp"),
    );
    let (_ws, resp) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(
        resp.headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("v12.stomp")
    );

    // Client offering no subprotocol is also accepted without the header.
    let (_ws2, resp2) = tokio_tungstenite::connect_async(url).await.unwrap();
    assert!(resp2.headers().get("sec-websocket-protocol").is_none());
}

#[tokio::test]
async fn ws_rejects_bad_credentials() {
    let addr = start(ServerConfig {
        credentials: Some(("alice".into(), "secret".into())),
        ..ServerConfig::default()
    })
    .await;
    let url = format!("ws://{addr}/ws");

    let Err(err) = Client::connect_ws(
        &url,
        ConnectOptions::new("localhost").credentials("alice", "wrong"),
    )
    .await
    else {
        panic!("expected authentication failure");
    };
    assert!(matches!(err, Error::Server { .. }));
}
