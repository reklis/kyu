//! End-to-end load test for kyu.
//!
//!   cargo run --release --example loadtest                 # all scenarios, in-process server
//!   cargo run --release --example loadtest -- queue fanout # pick scenarios
//!   cargo run --release --example loadtest -- --ws         # STOMP over WebSocket
//!   cargo run --release --example loadtest -- --addr 127.0.0.1:61613
//!   cargo run --release --example loadtest -- --addr 127.0.0.1:15674 --ws --ws-path /ws
//!   cargo run --release --example loadtest -- --addr 127.0.0.1:61613 \
//!       --host / --login guest --passcode guest       # external broker
//!       --server-pid PID     # measure the broker's CPU/RSS (idle, slowconsumer)
//!
//! Scenarios: rtt, paced, queue, large, parallel, pipeline, destinations, ack, fanout, fanout-pipeline, idle,
//!            slowconsumer, connections
//! Latency is measured from just before SEND to MESSAGE arrival, using a
//! timestamp header (so producers and consumers must share a process).

// Timestamps and rates are measurements: nanosecond counts as u64 and f64
// arithmetic for rates and percentiles lose nothing that matters here.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use kyu::client::{AckMode, Client, ConnectOptions, OutgoingMessage};

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
use kyu::server::{Server, ServerConfig};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinSet;

static RUN: AtomicU64 = AtomicU64::new(0);

/// Destination names unique across runs, so state a long-lived broker kept
/// from an earlier run (e.g. a slow-consumer backlog) cannot skew this one.
fn unique(prefix: &str) -> String {
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        RUN.fetch_add(1, Ordering::Relaxed)
    )
}

/// CONNECT settings for external brokers: `--host`, `--login`, `--passcode`.
static CONNECT: OnceLock<(String, Option<(String, String)>)> = OnceLock::new();

/// When set (`--ws`), connect over WebSocket using this path (default `/stomp`).
static WS_PATH: OnceLock<String> = OnceLock::new();

async fn connect(addr: SocketAddr, options: ConnectOptions) -> Result<Client, kyu::client::Error> {
    #[cfg(feature = "ws")]
    if let Some(path) = WS_PATH.get() {
        return Client::connect_ws(&format!("ws://{addr}{path}"), options).await;
    }
    Client::connect(addr, options).await
}

fn opts() -> ConnectOptions {
    let (host, creds) = CONNECT.get_or_init(|| ("localhost".into(), None));
    let o = ConnectOptions::new(host);
    match creds {
        Some((l, p)) => o.credentials(l, p),
        None => o,
    }
}

/// Removes `--name value` from `args`, returning the value.
fn take_flag(args: &mut Vec<String>, name: &str) -> Option<String> {
    let i = args.iter().position(|a| a == name)?;
    let v = args
        .get(i + 1)
        .cloned()
        .unwrap_or_else(|| panic!("{name} needs a value"));
    args.drain(i..=i + 1);
    Some(v)
}

#[derive(Default)]
struct Latencies(Vec<u64>);

impl Latencies {
    fn report(&mut self) -> String {
        if self.0.is_empty() {
            return String::new();
        }
        self.0.sort_unstable();
        let pct = |p: f64| {
            let i = ((self.0.len() as f64 * p) as usize).min(self.0.len() - 1);
            Duration::from_nanos(self.0[i])
        };
        format!(
            "p50 {:>9.2?}  p99 {:>9.2?}  max {:>9.2?}",
            pct(0.50),
            pct(0.99),
            pct(1.0)
        )
    }
}

fn rate(n: u64, elapsed: Duration) -> f64 {
    n as f64 / elapsed.as_secs_f64()
}

fn human(n: f64) -> String {
    if n >= 1e6 {
        format!("{:.2}M", n / 1e6)
    } else if n >= 1e3 {
        format!("{:.1}k", n / 1e3)
    } else {
        format!("{n:.0}")
    }
}

/// P producers -> one queue -> C consumers.
async fn queue(
    addr: SocketAddr,
    producers: usize,
    consumers: usize,
    size: usize,
    total: u64,
    ack: AckMode,
) {
    let dest = format!("/queue/{}", unique("bench"));
    let epoch = Instant::now();
    let received = Arc::new(AtomicU64::new(0));
    let finished = Arc::new(Notify::new());
    let per = total / producers as u64;
    let n = per * producers as u64;

    let mut cons = JoinSet::new();
    let mut subs = Vec::new();
    for _ in 0..consumers {
        let c = connect(addr, opts()).await.unwrap();
        let sub = c.subscribe(&dest, ack).await.unwrap();
        subs.push((c, sub));
    }
    let body = bytes::Bytes::from(vec![b'x'; size]);
    let start = Instant::now();
    for (c, mut sub) in subs {
        let received = received.clone();
        let finished = finished.clone();
        // Register before spawning: even a late consumer sees notify_waiters.
        let done = finished.clone().notified_owned();
        cons.spawn(async move {
            let mut local = Vec::new();
            let elapsed = tokio::select! {
                () = done => None,
                elapsed = async {
                    loop {
                        let m = sub.recv().await.expect("subscription closed during load test");
                        let sent: u64 = m.header("x-t").unwrap().parse().unwrap();
                        local.push(epoch.elapsed().as_nanos() as u64 - sent);
                        if ack != AckMode::Auto {
                            c.ack(&m).await.unwrap();
                        }
                        if received.fetch_add(1, Ordering::Relaxed) + 1 == n {
                            return start.elapsed();
                        }
                    }
                } => {
                    finished.notify_waiters();
                    Some(elapsed)
                }
            };
            c.disconnect().await.ok();
            (local, elapsed)
        });
    }
    let mut prods = JoinSet::new();
    for _ in 0..producers {
        let dest = dest.clone();
        let body = body.clone();
        prods.spawn(async move {
            let c = connect(addr, opts()).await.unwrap();
            for _ in 0..per {
                let t = epoch.elapsed().as_nanos() as u64;
                c.send(
                    OutgoingMessage::new(&dest)
                        .header("x-t", t.to_string())
                        .body(body.clone()),
                )
                .await
                .unwrap();
            }
            c.disconnect().await.ok();
        });
    }
    prods.join_all().await;
    let sent_in = start.elapsed();
    let mut lat = Latencies::default();
    let mut elapsed = None;
    for (local, completed) in cons.join_all().await {
        lat.0.extend(local);
        elapsed = elapsed.or(completed);
    }
    let elapsed = elapsed.expect("not all messages were delivered");

    println!(
        "  {producers:>3}P x {consumers:>3}C  {size:>6}B  {:<17}  send {:>7}/s  deliver {:>7}/s  {:>8.1} MB/s   {}",
        format!("{ack:?}"),
        human(rate(n, sent_in)),
        human(rate(n, elapsed)),
        rate(n * size as u64, elapsed) / 1e6,
        lat.report()
    );
}

/// N independent producer/consumer pairs, each on its own queue: shows how
/// throughput scales when destinations don't contend with each other.
async fn parallel(addr: SocketAddr, pairs: usize, per_pair: u64, window: usize) {
    let mut ready = Vec::new();
    for _ in 0..pairs {
        let dest = format!("/queue/{}", unique("par"));
        let c = connect(addr, opts()).await.unwrap();
        let sub = c.subscribe(&dest, AckMode::Auto).await.unwrap();
        let p = connect(addr, opts()).await.unwrap();
        ready.push((dest, c, sub, p));
    }
    let body = bytes::Bytes::from(vec![b'x'; 128]);
    let start = Instant::now();
    let mut set = JoinSet::new();
    for (dest, c, mut sub, p) in ready {
        let body = body.clone();
        set.spawn(async move {
            for _ in 0..per_pair {
                sub.recv().await.unwrap();
            }
            c.disconnect().await.ok();
        });
        set.spawn(async move {
            if window == 1 {
                for _ in 0..per_pair {
                    p.send(OutgoingMessage::new(&dest).body(body.clone()))
                        .await
                        .unwrap();
                }
            } else {
                for offset in (0..per_pair).step_by(window) {
                    let count = (per_pair - offset).min(window as u64);
                    futures::future::try_join_all(
                        (0..count).map(|_| p.send(OutgoingMessage::new(&dest).body(body.clone()))),
                    )
                    .await
                    .unwrap();
                }
            }
            p.disconnect().await.ok();
        });
    }
    set.join_all().await;
    let n = per_pair * pairs as u64;
    println!(
        "  {pairs:>3} pairs x {per_pair} msgs   deliver {:>7}/s",
        human(rate(n, start.elapsed()))
    );
}

/// D queues with one consumer each; P producers spray messages round-robin
/// across all of them. Stresses cross-destination contention in the broker.
async fn destinations(addr: SocketAddr, dests: usize, producers: usize, total: u64) {
    let prefix = unique("dest");
    let mut set = JoinSet::new();
    let per_dest = total / dests as u64;
    let mut consumers = Vec::new();
    for d in 0..dests {
        let c = connect(addr, opts()).await.unwrap();
        let sub = c
            .subscribe(&format!("/queue/{prefix}-{d}"), AckMode::Auto)
            .await
            .unwrap();
        consumers.push((c, sub));
    }
    let start = Instant::now();
    for (c, mut sub) in consumers {
        set.spawn(async move {
            for _ in 0..per_dest {
                sub.recv().await.unwrap();
            }
            c.disconnect().await.ok();
        });
    }
    let per_producer = per_dest * dests as u64 / producers as u64;
    for p in 0..producers {
        let prefix = prefix.clone();
        set.spawn(async move {
            let c = connect(addr, opts()).await.unwrap();
            for i in 0..per_producer {
                let d = (p as u64 * per_producer + i) % dests as u64;
                c.send(OutgoingMessage::new(format!("/queue/{prefix}-{d}")).body("x".repeat(128)))
                    .await
                    .unwrap();
            }
            c.disconnect().await.ok();
        });
    }
    set.join_all().await;
    let n = per_dest * dests as u64;
    println!(
        "  {dests:>5} queues  {producers:>3} producers   deliver {:>7}/s",
        human(rate(n, start.elapsed()))
    );
}

/// Process whose CPU and memory are measured: this one (in-process server)
/// or the broker given by `--server-pid`.
static MEASURED: OnceLock<String> = OnceLock::new();

fn proc_file(name: &str) -> String {
    let pid = MEASURED.get().map_or("self", String::as_str);
    std::fs::read_to_string(format!("/proc/{pid}/{name}")).unwrap_or_default()
}

/// CPU seconds (user + system) used by the measured process so far.
fn cpu_seconds() -> f64 {
    let stat = proc_file("stat");
    let fields: Vec<&str> = stat
        .rsplit(')')
        .next()
        .unwrap_or("")
        .split_whitespace()
        .collect();
    let ticks: f64 = fields
        .get(11)
        .and_then(|u| u.parse::<f64>().ok())
        .unwrap_or(0.0)
        + fields
            .get(12)
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(0.0);
    ticks / 100.0
}

fn rss_mb() -> f64 {
    let status = proc_file("status");
    status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|kb| kb.parse::<f64>().ok())
        .map_or(0.0, |kb| kb / 1024.0)
}

/// N idle connections heart-beating both ways every `ms`: none should be
/// dropped, and the CPU cost of keeping them alive should be small.
async fn idle(addr: SocketAddr, clients: usize, ms: u32, hold: Duration) {
    let mut set = JoinSet::new();
    for _ in 0..clients {
        set.spawn(async move { connect(addr, opts().heartbeat(ms, ms)).await.unwrap() });
    }
    let cs: Vec<Client> = set.join_all().await;
    // The rate actually agreed: each direction uses the larger of the two
    // sides' settings (servers may insist on a slower rate than we ask for).
    let (sx, sy) = cs[0].connected().heartbeat;
    let agreed = |server: u32| {
        if server == 0 {
            "off".to_string()
        } else {
            format!("{}ms", server.max(ms))
        }
    };
    let (send, recv) = (agreed(sx), agreed(sy));
    let cpu0 = cpu_seconds();
    tokio::time::sleep(hold).await;
    let cpu = cpu_seconds() - cpu0;
    let mut alive = 0;
    for c in &cs {
        if tokio::time::timeout(Duration::from_millis(1), c.closed())
            .await
            .is_err()
        {
            alive += 1;
        }
    }
    println!(
        "  {clients:>5} idle clients, heart-beats asked {ms}ms, agreed server->client {send} client->server {recv}, {hold:?}: {alive} alive, {:.1}% of one core",
        100.0 * cpu / hold.as_secs_f64()
    );
    let mut set = JoinSet::new();
    for c in cs {
        set.spawn(async move { c.disconnect().await.ok() });
    }
    set.join_all().await;
}

/// A producer at full speed against a consumer limited to `rate_per_sec`:
/// shows how much the broker buffers when consumers fall behind.
async fn slow_consumer(addr: SocketAddr, rate_per_sec: u64, run: Duration, ack: AckMode) {
    let dest = format!("/queue/{}", unique("slow"));
    let c = connect(addr, opts()).await.unwrap();
    let mut sub = c.subscribe(&dest, ack).await.unwrap();
    let rss0 = rss_mb();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    let producer = {
        let (stop, sent, dest) = (stop.clone(), sent.clone(), dest.clone());
        tokio::spawn(async move {
            let p = connect(addr, opts()).await.unwrap();
            let body = bytes::Bytes::from(vec![b'x'; 1024]);
            while !stop.load(Ordering::Relaxed) {
                p.send(OutgoingMessage::new(&dest).body(body.clone()))
                    .await
                    .unwrap();
                sent.fetch_add(1, Ordering::Relaxed);
            }
            p.disconnect().await.ok();
        })
    };
    let start = Instant::now();
    let mut got = 0u64;
    let mut peak = rss0;
    while start.elapsed() < run {
        if let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(100), sub.recv()).await {
            if ack != AckMode::Auto {
                c.ack(&m).await.unwrap();
            }
            got += 1;
            let behind = start.elapsed().as_secs_f64() * rate_per_sec as f64 - got as f64;
            if behind < 0.0 {
                tokio::time::sleep(Duration::from_secs_f64(-behind / rate_per_sec as f64)).await;
            }
        }
        peak = peak.max(rss_mb());
    }
    stop.store(true, Ordering::Relaxed);
    // A throttled producer may be blocked in send(); drop it.
    producer.abort();
    let _ = producer.await;
    let total_sent = sent.load(Ordering::Relaxed);
    println!(
        "  {:<17} produced {:>8}  consumed {:>7}  backlog {:>8}  RSS +{:.0} MB (peak)",
        format!("{ack:?}"),
        total_sent,
        got,
        total_sent.saturating_sub(got),
        peak - rss0
    );
    drop(sub);
    c.disconnect().await.ok();
}

/// One producer -> topic with N subscribers (each on its own connection).
async fn fanout(addr: SocketAddr, subscribers: usize, messages: u64, window: usize) {
    let dest = format!("/topic/{}", unique("fan"));
    let epoch = Instant::now();
    let lat = Arc::new(Mutex::new(Latencies::default()));
    let mut set = JoinSet::new();
    let mut subs = Vec::new();
    for _ in 0..subscribers {
        let c = connect(addr, opts()).await.unwrap();
        let sub = c.subscribe(&dest, AckMode::Auto).await.unwrap();
        subs.push((c, sub));
    }
    for (c, mut sub) in subs {
        let lat = lat.clone();
        set.spawn(async move {
            let mut local = Vec::with_capacity(messages as usize);
            for _ in 0..messages {
                let m = sub.recv().await.unwrap();
                let sent_at: u64 = m.header("x-t").unwrap().parse().unwrap();
                local.push(epoch.elapsed().as_nanos() as u64 - sent_at);
            }
            lat.lock().await.0.extend(local);
            c.disconnect().await.ok();
        });
    }
    let p = connect(addr, opts()).await.unwrap();
    let start = Instant::now();
    let publish = || {
        let t = epoch.elapsed().as_nanos() as u64;
        p.send(
            OutgoingMessage::new(&dest)
                .header("x-t", t.to_string())
                .body("x".repeat(128)),
        )
    };
    if window == 1 {
        for _ in 0..messages {
            publish().await.unwrap();
        }
    } else {
        for offset in (0..messages).step_by(window) {
            let count = (messages - offset).min(window as u64);
            futures::future::try_join_all((0..count).map(|_| publish()))
                .await
                .unwrap();
        }
    }
    set.join_all().await;
    let elapsed = start.elapsed();
    println!(
        "  1P -> {subscribers:>4} subs  {messages:>6} msgs  deliveries {:>7}/s   {}",
        human(rate(messages * subscribers as u64, elapsed)),
        lat.lock().await.report()
    );
}

/// N clients connect concurrently, then each does K request/response round
/// trips (`send_confirmed` to its own queue, then receive the message) at once.
async fn connections(addr: SocketAddr, clients: usize, rounds: usize) {
    let start = Instant::now();
    let mut set = JoinSet::new();
    for _ in 0..clients {
        set.spawn(async move { connect(addr, opts()).await });
    }
    let mut cs = Vec::new();
    let mut failed = 0;
    while let Some(r) = set.join_next().await {
        match r.unwrap() {
            Ok(c) => cs.push(c),
            Err(_) => failed += 1,
        }
    }
    let connect_time = start.elapsed();

    let lat = Arc::new(Mutex::new(Latencies::default()));
    let barrier = Arc::new(tokio::sync::Barrier::new(cs.len()));
    let start = Instant::now();
    let mut set = JoinSet::new();
    for c in cs {
        let lat = lat.clone();
        let barrier = barrier.clone();
        set.spawn(async move {
            let dest = format!("/queue/{}", unique("conn"));
            let mut sub = c.subscribe(&dest, AckMode::Auto).await.unwrap();
            barrier.wait().await;
            let mut local = Vec::with_capacity(rounds);
            for _ in 0..rounds {
                let t = Instant::now();
                c.send_confirmed(OutgoingMessage::new(&dest).body("ping"))
                    .await
                    .unwrap();
                sub.recv().await.unwrap();
                local.push(t.elapsed().as_nanos() as u64);
            }
            lat.lock().await.0.extend(local);
            c
        });
    }
    let cs: Vec<Client> = set.join_all().await;
    let elapsed = start.elapsed();
    let n = cs.len();
    let mut set = JoinSet::new();
    for c in cs {
        set.spawn(async move { c.disconnect().await.ok() });
    }
    set.join_all().await;
    println!(
        "  {clients:>5} clients  connect {:>9.2?} ({:>6}/s, {failed} failed)  {:>7} rtt/s   {}",
        connect_time,
        human(rate(n as u64, connect_time)),
        human(rate((n * rounds) as u64, elapsed)),
        lat.lock().await.report()
    );
}

/// Sequential round trip latency on a single connection.
async fn rtt(addr: SocketAddr, rounds: usize) {
    let c = connect(addr, opts()).await.unwrap();
    let dest = format!("/queue/{}", unique("rtt"));
    let mut sub = c.subscribe(&dest, AckMode::Auto).await.unwrap();
    let mut lat = Latencies::default();
    let start = Instant::now();
    for _ in 0..rounds {
        let t = Instant::now();
        c.send(OutgoingMessage::new(&dest).body("ping"))
            .await
            .unwrap();
        sub.recv().await.unwrap();
        lat.0.push(t.elapsed().as_nanos() as u64);
    }
    println!(
        "  {rounds} sequential send->message round trips: {:>7}/s   {}",
        human(rate(rounds as u64, start.elapsed())),
        lat.report()
    );
    c.disconnect().await.ok();
}

/// Fixed offered load in 1ms batches. Latency starts at the scheduled emission
/// time, so a producer that falls behind cannot hide its backlog from p99.
async fn paced(addr: SocketAddr, per_second: u64) {
    let dest = format!("/queue/{}", unique("paced"));
    let consumer = connect(addr, opts()).await.unwrap();
    let mut sub = consumer.subscribe(&dest, AckMode::Auto).await.unwrap();
    let producer = connect(addr, opts()).await.unwrap();
    let start = Instant::now() + Duration::from_millis(10);
    let total = per_second * 3;
    let receive = tokio::spawn(async move {
        let mut lat = Latencies::default();
        for _ in 0..total {
            let m = sub.recv().await.expect("paced subscription closed");
            let scheduled: u64 = m.header("x-t").unwrap().parse().unwrap();
            lat.0.push(start.elapsed().as_nanos() as u64 - scheduled);
        }
        let elapsed = start.elapsed();
        consumer.disconnect().await.unwrap();
        (lat, elapsed)
    });
    let body = bytes::Bytes::from_static(&[b'x'; 128]);
    for tick in 0..3_000 {
        let due = start + Duration::from_millis(tick);
        tokio::time::sleep_until(due.into()).await;
        for _ in 0..per_second / 1_000 {
            producer
                .send(
                    OutgoingMessage::new(&dest)
                        .header("x-t", (tick * 1_000_000).to_string())
                        .body(body.clone()),
                )
                .await
                .unwrap();
        }
    }
    let (mut lat, elapsed) = receive.await.unwrap();
    producer.disconnect().await.unwrap();
    println!(
        "  offered {:>7}/s  deliver {:>7}/s   {}",
        human(per_second as f64),
        human(rate(total, elapsed)),
        lat.report()
    );
}

/// Runs a server in this process; its CPU and memory are then measured as ours.
async fn start_server() -> SocketAddr {
    // Heart-beats only happen when a client asks for them.
    let config = ServerConfig {
        heartbeat: (100, 100),
        ..ServerConfig::default()
    };
    let server = Server::bind("127.0.0.1:0", config).await.unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(server.run());
    addr
}

async fn target(args: &mut Vec<String>) -> SocketAddr {
    let host = take_flag(args, "--host").unwrap_or_else(|| "localhost".into());
    let login = take_flag(args, "--login");
    let passcode = take_flag(args, "--passcode");
    CONNECT
        .set((host, login.map(|l| (l, passcode.unwrap_or_default()))))
        .unwrap();
    let use_ws = if let Some(i) = args.iter().position(|a| a == "--ws") {
        args.remove(i);
        true
    } else {
        false
    };
    let ws_path = take_flag(args, "--ws-path");
    #[cfg(feature = "ws")]
    if use_ws || ws_path.is_some() {
        WS_PATH
            .set(ws_path.unwrap_or_else(|| "/stomp".into()))
            .unwrap();
    }
    #[cfg(not(feature = "ws"))]
    assert!(
        !(use_ws || ws_path.is_some()),
        "--ws requires the `ws` Cargo feature"
    );
    if let Some(pid) = take_flag(args, "--server-pid") {
        MEASURED.set(pid).unwrap();
    }
    match take_flag(args, "--addr") {
        Some(a) => a.parse().expect("--addr host:port"),
        None => start_server().await,
    }
}

#[tokio::main]
async fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let addr = target(&mut args).await;
    let all = args.is_empty();
    let want = |s: &str| all || args.iter().any(|a| a == s);
    println!(
        "kyu load test ({}) against {addr} ({} worker threads)",
        WS_PATH.get().map_or("TCP", |_| "WebSocket"),
        std::thread::available_parallelism().unwrap()
    );

    if want("rtt") {
        println!("\n[rtt] single-connection latency");
        rtt(addr, 20_000).await;
    }
    if want("queue") || want("large") {
        println!("\n[queue] producers -> queue -> consumers");
        for (p, c, size, n) in [
            (1, 1, 128, 200_000),
            (4, 4, 128, 400_000),
            (16, 16, 128, 400_000),
            (64, 64, 128, 400_000),
            (1, 1, 16 * 1024, 50_000),
            (4, 4, 16 * 1024, 100_000),
            (1, 1, 1024 * 1024, 1_000),
        ] {
            if !want("queue") && size < 16 * 1024 {
                continue;
            }
            queue(addr, p, c, size, n, AckMode::Auto).await;
        }
    }
    if want("paced") {
        println!("\n[paced] fixed offered load, 128 B, 1ms batches, scheduled-to-delivery latency");
        for rate in [10_000, 50_000, 100_000] {
            paced(addr, rate).await;
        }
    }
    if want("parallel") {
        println!("\n[parallel] independent queues, one producer and consumer each");
        for pairs in [1, 2, 4, 8, 16] {
            parallel(addr, pairs, 200_000, 1).await;
        }
    }
    if want("pipeline") {
        println!("\n[pipeline] independent queues, up to 64 concurrent sends per producer");
        for pairs in [1, 4, 16] {
            parallel(addr, pairs, 200_000, 64).await;
        }
    }
    if want("destinations") {
        println!("\n[destinations] many queues, producers spraying across them");
        for (d, p) in [(10, 8), (100, 16), (1000, 32)] {
            destinations(addr, d, p, 400_000).await;
        }
    }
    if want("ack") {
        println!("\n[ack] queue with explicit acknowledgement");
        queue(addr, 1, 1, 128, 100_000, AckMode::ClientIndividual).await;
        queue(addr, 4, 4, 128, 200_000, AckMode::ClientIndividual).await;
        queue(addr, 4, 4, 128, 200_000, AckMode::Client).await;
    }
    if want("fanout") {
        println!("\n[fanout] topic broadcast");
        for (subs, msgs) in [(10, 20_000), (100, 5_000), (1000, 500)] {
            fanout(addr, subs, msgs, 1).await;
        }
    }
    if want("fanout-pipeline") {
        println!("\n[fanout-pipeline] topic broadcast, up to 64 concurrent sends");
        for (subs, msgs) in [(10, 10_000), (100, 10_000), (1000, 1000)] {
            fanout(addr, subs, msgs, 64).await;
        }
    }
    if want("idle") {
        println!("\n[idle] heart-beat cost of idle connections");
        for n in [1_000, 4_000] {
            idle(addr, n, 100, Duration::from_secs(3)).await;
        }
    }
    if want("connections") {
        println!("\n[connections] concurrent clients, 10 round trips each");
        for n in [100, 1_000, 5_000, 10_000] {
            connections(addr, n, 10).await;
        }
    }
    if want("slowconsumer") {
        println!(
            "\n[slowconsumer] 1 KiB messages, consumer limited to 2k msg/s for 3s (server RSS)"
        );
        slow_consumer(addr, 2_000, Duration::from_secs(3), AckMode::Auto).await;
        slow_consumer(
            addr,
            2_000,
            Duration::from_secs(3),
            AckMode::ClientIndividual,
        )
        .await;
    }
}
