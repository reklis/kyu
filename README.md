# kyu

A [STOMP 1.2](https://stomp.github.io/stomp-specification-1.2.html) client and
server (message broker) in Rust, built on tokio.

- **Spec compliant**: frame format and escaping, `content-length` and binary
  bodies, heart-beating, version negotiation, receipts, transactions, all
  three ack modes, and STOMP over WebSocket (`ws://`) on the same port.
  Covered by 193 integration tests.
- **Measured performance**: in 0.2.0, broker user CPU dropped 14.5%, peak RSS
  dropped 20% on the core suite, 10,000-client round-trip throughput rose 30.5%
  (p50 latency −48%), and pipelined topic broadcasts used 52% less CPU time
  than 0.1.3. See [results and tradeoffs](#performance).
- **Bounded memory**: per-subscription prefetch, per-connection write limits,
  producer throttling when a queue is full, and bounded topic buffers.

## Use & Deployment

### Docker (GHCR)

kyu deploys as a single container: the `kyu-server` binary on a
[distroless](https://github.com/GoogleContainerTools/distroless) base image
(no shell or package manager, runs as a non-root user), about 45 MB.

Pre-built images are published to GitHub Container Registry on every push
(`.github/workflows/docker.yml`) after passing the container health check:

- `ghcr.io/reklis/kyu:0.2.0` / `ghcr.io/reklis/kyu:0.2` — release versions (recommended for production)
- `ghcr.io/reklis/kyu:latest` — default branch
- `ghcr.io/reklis/kyu:<branch>` / `ghcr.io/reklis/kyu:sha-<commit>` — branch and commit builds

```sh
# Run the latest release from GHCR
docker run -d --name kyu --restart unless-stopped \
  -p 61613:61613 \
  ghcr.io/reklis/kyu:0.2.0

# With authentication and custom heart-beats (ms)
docker run -d --name kyu --restart unless-stopped \
  -p 61613:61613 \
  -e KYU_LOGIN=app \
  -e KYU_PASSCODE=secret \
  -e KYU_HEARTBEAT=10000,10000 \
  ghcr.io/reklis/kyu:0.2.0

# Or build locally
docker build -t kyu .
```

#### Configuration

| Variable | Default in the image | Meaning |
|---|---|---|
| `KYU_ADDR` | `0.0.0.0:61613` | Listen address |
| `KYU_LOGIN`, `KYU_PASSCODE` | unset | Require these credentials on CONNECT (both must be set) |
| `KYU_HEARTBEAT` | `10000,10000` | Server heart-beat settings `sx,sy` in ms (used when clients ask for heart-beats) |

#### Docker Compose

```yaml
services:
  kyu:
    image: ghcr.io/reklis/kyu:0.2.0
    restart: unless-stopped
    ports:
      - "61613:61613"
    environment:
      KYU_LOGIN: app
      KYU_PASSCODE: secret
      KYU_HEARTBEAT: "10000,10000"
    ulimits:
      nofile:
        soft: 65536
        hard: 65536
```

#### Kubernetes

kyu is a single-node, in-memory broker, so run a single replica (`replicas: 1`)
and use `kyu-server --check` for probes:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kyu
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kyu
  template:
    metadata:
      labels:
        app: kyu
    spec:
      containers:
        - name: kyu
          image: ghcr.io/reklis/kyu:0.2.0
          ports:
            - containerPort: 61613
              name: stomp
          env:
            - name: KYU_HEARTBEAT
              value: "10000,10000"
          readinessProbe:
            exec:
              command: ["kyu-server", "--check"]
            initialDelaySeconds: 2
            periodSeconds: 10
          livenessProbe:
            exec:
              command: ["kyu-server", "--check"]
            initialDelaySeconds: 5
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: kyu
spec:
  selector:
    app: kyu
  ports:
    - name: stomp
      port: 61613
      targetPort: stomp
```

#### Operational notes

- **Health check**: the image's `HEALTHCHECK` runs `kyu-server --check`, which
  performs a real STOMP CONNECT (with `KYU_LOGIN`/`KYU_PASSCODE` if set), so
  "healthy" means the broker is answering, not just that the port is open.
- **Stopping**: `docker stop` / Kubernetes pod termination sends SIGTERM and
  kyu exits immediately with status 0.
- **State**: messages are held in memory and do not survive a restart, so
  there is nothing to mount as a volume.
- **File descriptors**: raise `nofile` (e.g. `--ulimit nofile=65536:65536`)
  when serving thousands of concurrent clients.
- **Throughput**: Docker's port mapping costs some throughput (1×1 queue
  about 200k/s through `-p` against 230k/s+ native); `--network host` avoids it.
- **Architecture**: the published GHCR image is currently built for `linux/amd64`.

### Server binary

```sh
cargo run --release --bin kyu-server -- 127.0.0.1:61613
kyu-server --check 127.0.0.1:61613   # exit 0 if a broker answers a STOMP CONNECT
```

The address defaults to `KYU_ADDR`, else `127.0.0.1:61613`; the other
variables are as in the table above. SIGTERM or Ctrl-C stops the server.

Or embed it:

```rust
use kyu::server::{Server, ServerConfig};

let server = Server::bind("127.0.0.1:61613", ServerConfig::default()).await?;
server.run().await; // accepts connections until dropped
```

Destinations starting with `/topic/` are publish/subscribe (every subscriber
gets a copy). Every other destination is a queue: each message goes to one
subscriber, round robin, and waits until someone subscribes. Unacknowledged
queue messages are redelivered when their subscription ends; NACKed messages
are discarded. Messages are held in memory only.

### Client

```rust
use kyu::client::{AckMode, Client, ConnectOptions, OutgoingMessage};

let client = Client::connect("127.0.0.1:61613", ConnectOptions::new("localhost")).await?;
let mut sub = client.subscribe("/queue/a", AckMode::ClientIndividual).await?;
client.send_confirmed(OutgoingMessage::new("/queue/a").body("hi")).await?;
if let Some(msg) = sub.recv().await {
    client.ack(&msg).await?;
}
client.disconnect().await?;
```

The client works with any STOMP 1.2 broker. With the default `ws` feature
enabled, `Client::connect_ws("ws://127.0.0.1:61613/stomp", ConnectOptions::new("localhost"))`
connects over WebSocket, and the server auto-detects WebSocket upgrades on the
same listening port (negotiating `v12.stomp` or `stomp` subprotocols).

### Other languages

kyu works with standard STOMP 1.2 clients over both TCP and WebSocket.
[`examples/`](examples/) has browser (HTML), Node.js (WebSocket),
Python, and Ruby examples using each language's usual STOMP library;
`devbox run examples` runs the CLI examples against a fresh server.

## Performance

### WebSocket transport (unreleased)

STOMP 1.2 over WebSocket (`ws://`) is auto-detected on the main listening port
and uses the same codec, session loop, and broker shards as plain TCP. Single
side-by-side runs of `examples/loadtest.rs` (TCP vs `--ws`) on the Ryzen AI 9
HX 370 with the broker pinned to CPUs 0–3 and the load generator on CPUs 4–7:

| Scenario | TCP | WebSocket (`ws://`) |
|---|---:|---:|
| Sequential RTT (p50 / p99) | 29.0k/s (33.6 / 43.7 µs) | 33.0k/s (29.7 / 40.3 µs) |
| Queue 1×1, 128 B | 126.7k/s | 122.5k/s |
| Queue 4×4, 128 B | 465.0k/s | 447.8k/s |
| Queue 16×16, 128 B | 620.0k/s | 450.4k/s |
| Queue 4×4, 16 KiB | 5,898 MB/s | 3,663 MB/s |
| Queue 1×1, 1 MiB | 4,386 MB/s | 2,779 MB/s |
| Pipeline 4 independent queues | 4.04M/s | 3.65M/s |
| Topic fanout 1P → 100 subs (pipelined) | 5.12M/s | 4.63M/s |
| Topic fanout 1P → 1,000 subs (sequential) | 5.10M/s | 3.50M/s |
| 10,000 clients: connect (0 failed) | 120.6 ms (82.9k/s) | 1.50 s (6.7k/s) |
| 10,000 clients: round trips (p50) | 252.8k/s (3.65 ms) | 62.0k/s (19.8 ms) |

To run the WebSocket load test yourself (against kyu or any STOMP-over-WebSocket
broker such as RabbitMQ Web-STOMP):

```sh
cargo run --release --example loadtest -- --ws rtt queue pipeline fanout fanout-pipeline connections
# External broker with a custom path (e.g., RabbitMQ Web-STOMP):
cargo run --release --example loadtest -- --addr 127.0.0.1:15674 --ws --ws-path /ws --host / --login guest --passcode guest
```

### Delivery encoding, receipt coalescing and codec optimizations (0.2.0)

Building on the topic-burst changes below, 0.2.0 adds:

- Direct delivery encoding into `Framed::write_buffer_mut()` with zero-clone
  borrowing of shared broadcast bursts and a 64 KiB write backpressure boundary
  (both server and client).
- Zero-copy `write_vectored` delivery for large payloads (`>= 4 KiB`), avoiding
  copying large bodies into per-connection write buffers.
- Direct `RECEIPT` encoding coalesced with pending deliveries into a single
  `write()` syscall (`Flush::BeforeReceipt`).
- Multi-connection delivery batching during multi-op shard bursts (bypassed on
  single-op locks), a single-subscription `ACK`/`NACK` fast path that avoids
  `ack_index` hash map maintenance, and a reusable 4 KiB header slab for active
  producers.
- Codec hot-path reductions: single per-frame escape scan, `memchr2` header
  scanning, single-pass `content-length` parsing, a 256-byte escape lookup
  table, plus thin LTO and single-CGU release builds.

Medians from alternating comparisons against commit `3954d67` using the
[comparison runner](#benchmarking-changes) on the Ryzen AI 9 HX 370 (broker on
CPUs 0–3, fixed load generator on CPUs 4–7):

| Comparison | Before → After | Change |
|---|---|---|
| Core suite (`rtt queue parallel pipeline destinations ack fanout fanout-pipeline`, 3 repeats): broker user CPU | 9.93 → 8.49 s | −14.5% |
| Core suite: broker peak RSS | 855 → 685 MiB | −20% |
| `connections` (10,000 clients, 2 repeats): round trips/s | 186.4k → 243.2k | +30.5% |
| `connections` (10,000 clients): p50 / p99 RTT | 5.07 / 169.1 ms → 2.64 / 113.3 ms | −48% / −33% |
| `connections` + `paced`: broker user / kernel CPU | 1.02 / 4.88 s → 0.87 / 4.54 s | −14.7% / −7.0% |
| Codec Criterion (`decode_headers/many`, `decode_headers/ack`) | 1.369 µs / 84.3 ns → 1.297 µs / 81.4 ns | −6.6% / −3.6% |

Throughput varied by workload in the core suite (`pipeline 4 pairs` +4.1%,
`fanout-pipeline 1000 subs` +5.6%, `ack 4×4 Client` +3.8%, `queue 16 KiB`
+2.9%, while 1 MiB `queue 1×1` was within noise / slightly lower at 3.7–3.9k/s
vs 4.0k/s).

### Topic bursts (0.2.0)

The broker groups consecutive SENDs to the same topic into batches of up to
64 messages, without waiting for more sends. For batches of four or more,
auto-ack subscribers can share one message list. Each writer adds its own
subscription header. The broker still offers messages individually
when a connection has multiple subscriptions to that topic, needs explicit
acknowledgements, has a backlog, or lacks room for the whole burst.

The table shows medians from nine alternating comparisons against 0.1.3
per scenario. On a Ryzen AI 9 HX 370, the [comparison runner](#benchmarking-changes)
pinned the broker to CPUs 0–3 and a fixed load generator to CPUs 4–7.
CPU time includes user and kernel time for the whole scenario.

| Scenario | CPU time before → after | Peak RSS before → after |
|---|---:|---:|
| `fanout-pipeline` | 0.60 → 0.29 s | 84.0 → 63.9 MiB |
| `fanout` | 0.77 → 0.62 s | 76.0 → 65.9 MiB |

Pipelined throughput changed by −1%, +4% and +2% at 10, 100 and 1,000
subscribers. Results varied with the workload. At 100 subscribers, sequential
publishing fell from 3.32 to 3.13 million deliveries/s while p99 latency
improved from 4.16 to 2.53 ms.

To reproduce the comparison, build the load generator from the development
branch. Run the comparison script separately with
`--scenarios fanout-pipeline --repeats 9` and `--scenarios fanout --repeats 9`
so each scenario gets its own CPU and memory measurements.

### Version 0.1.3 results

Version 0.1.3 includes static protocol header names, direct
ownership transfer of decoded bodies, timers only for negotiated heart-beats,
bounded writer drains, selective delivery batching, and reused client
write-completion buffers.

| Measurement | Before | After | Result |
|---|---:|---:|---|
| 128 B MESSAGE decode | 250.8 ns | 181.1 ns | About 28% less time |
| ACK decode | 106.1 ns | 89.1 ns | About 16% less time |
| Broker CPU, isolated `large pipeline` batching comparison | 4.04 CPU-s | 3.88 CPU-s | About 4% less CPU |
| 10,000 connections, median round trips/s | 197.7k | 196.7k | Essentially unchanged; zero connection failures |
| 10,000 connections, p99 round-trip latency | 167.4 ms | 165.2 ms | Essentially unchanged |

These are separate experiments with different baselines. Decode measurements
use Criterion pinned to one CPU; the broker comparisons use a fixed external
load generator and four cores per process. See the [codec results](#header-and-heart-beat-overhead)
and [writer results](#writer-scheduling-and-channel-batches) for sample counts
and conditions. Throughput and tail latency still vary by workload, with some
regressions in saturated queue tests; the gains do not apply to every metric.

The vectored-write experiment was rejected because buffered writes performed
better for 1 MiB messages. The retained writer continues to buffer payloads.
Use the [comparison runner](#benchmarking-changes) to evaluate further changes.

### Earlier cross-broker comparison

The following results predate the latest optimizations; the competing brokers
have not been rerun for the recent measurements above. In this earlier run,
kyu delivered 1.4–6.8× the rate of the fastest competing broker in each row.

The same load generator (`examples/loadtest.rs`, using kyu's client) drove
each broker over STOMP on the same machine. Each broker was started with fresh
data just before its run and was the only broker running.

Deliveries per second, higher is better. The best result in each row is in
bold. "P×C" means producers × consumers on one queue.

| Scenario | kyu | RabbitMQ 4.3.1 | ActiveMQ 6.2.4 | Artemis 2.44.0 |
|---|---:|---:|---:|---:|
| Sequential round trips (p50 latency) | **65.2k (13µs)** | 26.7k (35µs) | 14.2k (56µs) | 13.6k (53µs) |
| Queue 1×1, 128 B | **230k** | 101k | 81k | 128k |
| Queue 4×4, 128 B | **359k** | 113k | 165k | 126k |
| Queue 64×64, 128 B | **574k** | 50k | 88k | 114k |
| Queue 1×1, 16 KiB | **179k** | 65k | 5.7k | 76k |
| Queue 1×1, 1 MiB | **4.5k** | 3.2k | 93 | 90 |
| 16 independent queues | **1.98M** | 133k | 145k | 302k |
| 1,000 queues, 32 producers | **2.47M** | 155k | 129k | 410k |
| Acknowledged queue 1×1 | **212k** | 39k | 61k | 141k |
| Acknowledged queue 4×4 | **249k** | 56k | 103k | 117k |
| Topic, 10 subscribers | **645k** | 205k | 258k | 409k |
| Topic, 100 subscribers | **2.23M** | 168k | 431k | 843k |
| Topic, 1,000 subscribers | **2.38M** | 145k | 292k | 1.01M |
| 10,000 clients: round trips | **173k** | 25.6k | timed out¹ | failed² |

CPU used by 4,000 idle clients heart-beating, measured at each broker's own
agreed interval (brokers may insist on a slower rate than clients ask for, so
kyu is measured at the same rate for each comparison):

| Interval | kyu | Other broker |
|---|---:|---:|
| 1000 ms | **6.0%** of a core | RabbitMQ 44.7% |
| 500 ms | **11.7%** | Artemis 31.7% |
| 100 ms | **67.3%** | ActiveMQ 98.0%, with 1,375 of the 4,000 connections dropped |

¹ ActiveMQ did not finish the 5,000-client step within 5 minutes.
² Artemis closed connections ("did not receive data within the 60000ms
connection TTL") during the 10,000-client step.

### Reading these numbers

- **Like for like, not feature for feature.** RabbitMQ, ActiveMQ and Artemis
  offer persistence, clustering and management that kyu does not; part of the
  gap is the cost of those features. kyu is a single node that keeps messages
  in memory.
- **Near-default settings.** Each broker was changed only where a default
  would break the test: STOMP enabled on its own port, Artemis's `/queue/`
  and `/topic/` prefixes mapped, ActiveMQ's 1,000-connection cap raised,
  RabbitMQ's listen backlog raised to 4096, and a 2 GB heap for both Java
  brokers. No message is marked persistent. Tuning, especially of the Java
  brokers' large-message handling, would change some rows.
- **Memory is not compared.** Under a slow consumer, RabbitMQ and ActiveMQ
  move non-persistent messages to disk, so their memory use is not comparable
  with kyu's in-memory queues (about 1.35 KB per queued 1 KiB message, with
  producers throttled at 100,000 queued messages).
- **One machine, one run each.** AMD Ryzen AI 9 HX 370 (24 threads), 61 GiB,
  Linux 6.18, Rust 1.96. The load generator shares the machine with the
  broker, and another process used one core throughout. Differences under
  about 20% are within run-to-run noise.

### Reproducing the cross-broker comparison

Tools come from [devbox](https://www.jetify.com/devbox):

```sh
scripts/brokers.sh setup   # configure RabbitMQ and ActiveMQ, download Artemis
scripts/compare.sh         # all brokers, all scenarios; results in .brokers/results/
scripts/compare.sh kyu -- queue fanout   # a subset

devbox run loadtest            # kyu only, server in-process
devbox run loadtest -- fanout  # one scenario
```

### Allocator comparison

A separate Linux loopback run used the same mimalloc load generator for all
three servers, with six disjoint physical cores for each process. These are
medians of five runs on the Ryzen AI 9 HX 370, before the broker allocation
changes. Throughput is deliveries per second.

| Scenario | glibc 2.42 | mimalloc 0.1.52¹ | jemalloc (`tikv-jemallocator` 0.8.0) |
|---|---:|---:|---:|
| Sequential RTT (p50 / p99) | 25.5 / 72.2 µs | 27.4 / 48.4 µs | 24.2 / 42.8 µs |
| Queue 16×16, 128 B, auto ACK | 682k | 873k | 869k |
| Queue 4×4, 128 B, individual ACK | 375k | 610k | 547k |
| 16 independent queues | 826k | 864k | 1.08M |
| 1,000 queues, 32 producers | 828k | 1.07M | 673k |

¹ Rust crate version. Jemalloc used a test-only server build. No allocator
won every workload, so mimalloc remains the default. In a separate `perf`
run of `ack`, allocator symbols appeared in about 13% of sampled userspace
stacks with glibc and less than 1% with mimalloc. This does not measure time
spent blocked on allocator locks.

For allocator comparisons, run `loadtest` against a separate `kyu-server`
process. Build the load generator once with `cargo build --release --example
loadtest` and keep it unchanged. Use `cargo build --release --bin kyu-server`
for mimalloc, or add `--no-default-features` for the system allocator (glibc on
this test machine). Restart the broker for each repetition and run
`target/release/examples/loadtest --addr 127.0.0.1:61613 rtt queue destinations ack`
against it. Pin the two processes to disjoint physical cores with `taskset`
and alternate the allocator run order across repetitions.

Compare delivery rates at a fixed payload size and report both p50 and p99
RTT. Queue throughput stops at the last delivery (after the client sends the
last ACK for acknowledged queues); it does not include consumer disconnects.
The broker can allocate a message in a producer task and release it in a
subscriber task, so a codec microbenchmark alone won't capture the cross-thread
costs described in [the Dial9 allocator article](https://dial9-rs.github.io/blog/allocator-contention-in-a-tokio-service/).

### Broker allocation changes

In a separate counting run with an instrumented server allocator, the `ack`
workload (500,000 deliveries) went from 3.83M to 2.61M allocation and
reallocation calls combined (−32%). The 20,000 sequential round trips went
from 100k to 80k calls (−20%). The counting builds were not used for timings.

Seven interleaved runs with ordinary mimalloc builds showed mixed throughput
results. For example, 10 queues with 8 producers went from 988k to 1.14M
median deliveries/s, while the 128 B 1×1 auto-ACK queue went from 151k to
131k. Sequential RTT p99 was roughly unchanged (41.7 to 40.8 µs). The
allocation reductions are clear, but these loopback runs do not establish
a general throughput or latency improvement.

### Header and heart-beat overhead

The decoder stores common header names as static strings and transfers the
frame buffer's ownership to the body. Custom names and values still share the
read buffer unless they require unescaping. This removes reference-count
updates without copying payloads or changing the wire format.

Criterion estimates before and after these changes on the Ryzen AI 9 HX 370,
pinned to CPU 0, using 40 samples, a 1-second warm-up and 3-second measurement:

| Decode case | Before | After |
|---|---:|---:|
| MESSAGE, 128 B body | 250.8 ns | 181.1 ns |
| ACK | 106.1 ns | 89.1 ns |
| MESSAGE with 32 custom headers | 1.477 µs | 1.444 µs |
| Same headers arriving in 16-byte chunks | 2.189 µs | 2.167 µs |
| 4 KiB header arriving in 16-byte chunks | 3.484 µs | 3.435 µs |

The chunked many-header change was within Criterion's noise threshold.
Repeated loopback load tests showed mixed throughput and tail-latency changes,
including regressions in some contended queue cases; these decode improvements
do not establish an improvement on every broker metric.

Connections allocate timers only for negotiated heart-beat directions. With
heart-beating disabled, this saves two timer allocations per endpoint (40,000
allocations across 10,000 in-process client/server pairs) and bypasses timer
selection in the event loop.

### Writer scheduling and channel batches

In 0.1.3, normal socket drains return after a bounded batch. Receipt and close
drains finish the already queued prefix, yielding between batches. Consecutive
deliveries to a single queue consumer, and topic backlog refills, cross the
channel in groups of up to 64 frames. Round-robin dispatch and ordinary topic
fanout bypass that grouping. Batches are published before unlocking the shard
so later publishers cannot overtake them. Clients also reuse their list of
write completions instead of reallocating it for every burst.

Five alternating comparisons with batching enabled/disabled, using the same
bounded writer and fixed client binary, measured median broker CPU of 4.04
versus 3.88 CPU-seconds for `large pipeline` (about 4% less). Broker and client
ran in separate processes pinned to CPUs 0–3 and 4–7 on the Ryzen AI 9 HX 370.
Pipelined delivery rates for 1 / 4 / 16 queues were 1.48 / 3.49 / 3.28 million/s
before grouping and 1.48 / 3.57 / 3.36 million/s after. These results do not
establish a general latency or throughput gain for sequential senders.

Three final comparisons at 10,000 connections had no connection failures.
Median throughput was essentially unchanged (197.7k to 196.7k round trips/s),
as was p99 (167.4 to 165.2 ms), with four broker cores and four client cores.
These figures are not directly comparable to in-process runs using all cores.

A vectored-write prototype was discarded: in five isolated comparisons,
the buffered path delivered 1 MiB messages at a median 4.2k/s versus 3.9k/s
for vectored writes. The retained writer continues to buffer payloads.

### Benchmarking changes

[`scripts/perf_compare.py`](scripts/perf_compare.py) compares saved broker
binaries on Linux using Python 3 and `taskset`. Build the load generator once
with the scenarios you want to exercise, then use that same executable for
both broker versions:

```sh
cargo build --release --bin kyu-server --example loadtest
# Save the starting broker before editing, and keep the load generator fixed.
cp target/release/kyu-server /tmp/kyu-before
cp target/release/examples/loadtest /tmp/kyu-loadtest
# Make the change, then rebuild the broker.
cargo build --release --bin kyu-server
python3 scripts/perf_compare.py --baseline /tmp/kyu-before \
  --candidate target/release/kyu-server --loadtest /tmp/kyu-loadtest \
  --broker-cpus 0-3 --client-cpus 4-7 \
  --scenarios rtt queue paced pipeline connections --repeats 5
```

Choose available, disjoint CPU sets with `--broker-cpus` and `--client-cpus`.
The runner starts a fresh broker on a dynamic port for each run and alternates
baseline/candidate order. It prints the results directory, containing per-run
logs, `config.json`, and `resources.json` with broker user CPU, kernel CPU,
peak RSS, and workload wall time. Use `--output` to choose a new directory.
The runner raises the file-descriptor limit up to 65,536, subject to the hard
limit; ensure the hard limit allows the 10,000-connection scenario.

| Scenario | What it measures |
|---|---|
| `rtt` | Sequential send-to-delivery latency on one connection |
| `queue` | Queue throughput and latency across producer/consumer counts and payload sizes |
| `large` | Only the 16 KiB and 1 MiB queue cases |
| `parallel` | Independent queues, with each producer awaiting every send |
| `pipeline` | Independent queues, with up to 64 concurrent sends per producer |
| `paced` | Offered rates of 10k, 50k and 100k messages/s in 1ms batches |
| `connections` | Concurrent connection setup and round trips, up to 10,000 clients |
| `ack`, `fanout`, `destinations` | Acknowledged queues, topic broadcasts, and many-destination traffic |
| `fanout-pipeline` | Topic broadcasts to 10, 100 and 1,000 subscribers with up to 64 concurrent sends |
| `idle`, `slowconsumer` | Heart-beat CPU cost and buffering under consumer backpressure |

`paced` measures latency from scheduled emission, including producer delays;
always check the achieved rate before interpreting p99. Pipelined and
sequential senders exercise different workloads, so compare each scenario
against itself. In-process runs include client costs and use a different CPU
layout from the isolated broker comparisons.

## Development

```sh
devbox run check      # rustfmt, clippy (pedantic, with and without mimalloc), actionlint, complexity gate, tests
devbox run bench      # codec micro-benchmarks (criterion)
devbox run examples   # Node.js, Python and Ruby clients against a fresh server
```

`scripts/complexity.py` fails the check if any function exceeds cyclomatic
complexity 20 or cognitive complexity 15, measured with
[rust-code-analysis](https://github.com/mozilla/rust-code-analysis).

The server and load test use [mimalloc](https://github.com/microsoft/mimalloc)
by default (the `mimalloc` feature); the library itself never sets a global
allocator.

## License

Copyright (C) 2026 the kyu contributors.

kyu is free software: you can redistribute it and/or modify it under the
terms of the GNU General Public License as published by the Free Software
Foundation, either version 3 of the License, or (at your option) any later
version. See [LICENSE](LICENSE) for the full text.
