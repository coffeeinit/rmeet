# Load test — 2026-12-20 (release build)

Method: release binary (`cargo build --release`, 2m31s here),
`MEET_NO_TURN=1`, rate limits raised for HTTP bench only
(`MEET_RATE_LIMIT_PER_MIN=100000` = env max; default is
10,000/min/IP), Python stdlib simulators on the same VM,
`ps` sampling every 0.5s (CPU%, RSS, threads).

**VM specs / honesty box:** shared VM, ~1.5 CPU quota
(4 vCPU visible, throttled), ~8 GB RAM, simulator and server
competing for the same CPU — every number below is a floor,
not a ceiling. A 4 vCPU VPS with the load generator on another
machine will do better. **UDP media is blocked in this sandbox**
(`sendto: Operation not permitted`), so nothing here proves
real RTP forwarding at scale; see "Media load (run locally)".

## 1. Signaling — one 1024-participant room (`tools/sim_1024.py`, 3 runs)

| Run | 1023 knock | Accept (paced*) | Total |
|---|---|---|---|
| 1 | 0.49s | 4.54s | 7.16s |
| 2 | 0.34s | 4.28s | 6.73s |
| 3 | 0.35s | 4.19s | 6.71s |

- Knock/connect: ~2,100–3,000 guests/s.
- *Accept is paced by the simulator at 3ms/decide (~330/s, inside
  the per-connection signaling budget) — that 4.2s is the test's
  pacing, not server latency. Batch `decide_all` (below) admits
  990 guests in 0.04–0.06s.
- Presence converges to 1024, sampled chat fan-out (65 msgs)
  reaches host + sampled guest, 1025th → `room_full`,
  11th room → `too_many_rooms`, host-token delete enforced.
- Server during 3× sim_1024 back-to-back: peak CPU 40.7%
  (of one core, `ps` %), avg 13.1%; RSS grew to ~338 MB peak
  (avg 230 MB, 6 threads). RSS does not return to idle between
  runs — allocator retention and/or per-connection state held
  until sockets fully close; worth watching on a long-lived
  server, not a failure at this scale. Fresh-server RSS in the
  10×100 run below peaked at ~154 MB.

## 2. Signaling — 10 rooms × 100 (`tools/loadtest.py rooms`, 2 runs)

| Phase | Run 1 | Run 2 |
|---|---|---|
| 10 hosts join | 0.03s | 0.03s |
| 990 guests knock | 0.52s (1,888/s) | 0.38s (2,629/s) |
| `decide_all` accept → all accepted | 0.06s | 0.04s |
| Presence full 10/10 rooms | 0.25s | 0.34s |
| Chat sample (99 guests) | 0.12s | 0.11s |
| **Total** | **0.99s** | **0.89s** |

Server: peak CPU 30.7%, avg 21.4%; RSS peak ~154 MB, avg 59 MB.

## 3. HTTP (`tools/loadtest.py http`, 16 threads, keep-alive, 5s each)

Raw response throughput ~12,200–13,100 req/s per endpoint
(p50 ~0.8ms, p95 ~3.8ms, p99 ~6ms) — **but** successful
responses are capped by the per-IP rate limiter: even raised to
its env max (100,000/min = 1,667/s/IP), most bench requests get
429 (counted as "errors" in the script output). Default limit
10,000/min/IP = 167/s/IP is a deliberate anti-abuse ceiling for
a self-hosted box, not server capacity. To measure raw HTTP
capacity, raise the clamp in `security.rs` or bench from many
source IPs. `/health` first run (fresh window): 12,229 req/s,
0 errors, p50 0.85ms.

## 4. Allocator / policy bench (`cargo run --release --example bench -p sfu-core`)

| Publishers | 1 plan | All subscriber plans (one 250ms tick) |
|---|---|---|
| 10 | 1.02 µs | 10 µs |
| 100 | 1.99 µs | 202 µs |
| 500 | 6.22 µs | 3.11 ms |
| 1024 | 12.6 µs | **13.5 ms** (5.4% of tick budget) |

1024-room plan = 5 decisions/viewer (3 audio + 1 video + 1
screen), as designed. Policy computation is not the bottleneck
at any supported size.

## 5. Packet-path microbench (same bench, single thread)

| Op | Throughput |
|---|---|
| Dedup check | 78M/s in-order, 135M/s dup/reorder mix |
| Pacer push+pop | 11.4M/s |
| PLI coalescer | 50M/s |
| Buffer pool get+put | 50M/s |
| Seq rewrite | 706M/s (trivial arithmetic; treat as ~free) |

These are the pure-Rust decision components only. Real per-packet
cost adds SRTP decrypt/encrypt per viewer, socket syscalls and
str0m overhead — not measured here (UDP blocked). At 1024-room
webinar egress ~584 Mbps ≈ 60k pkt/s of 1200B packets, even the
slowest component above (pacer, 11M/s) has ~180× headroom on
this throttled VM; syscalls/crypto, not policy, will dominate.

## Squeeze pass (2026-12-20, same VM, release binary)

Optimizations: WebSocket read/write buffer caps 4 KB + max-write
512 KB (tungstenite default 128 KB + 128 KB *per connection* was
the RSS peak), zero-copy refcounted broadcast payloads
(`Utf8Bytes`), hand-built presence/chat/knock JSON (no serde
Value tree per flush), presence list capped at 200 (exact count),
bounded queues everywhere (signaling 128/conn, chat 256/room
drop-oldest — chat is best-effort share only, pacer caps,
propagation queue cap, bounded cascade sink fixing an unbounded
Vec), glibc `mallopt` arena/trim/mmap tuning + periodic
`malloc_trim` (mimalloc/jemalloc evaluated, not adopted: extra
dependency for a retention problem mallopt fixes), tokio workers
capped at min(4,cores)/2 low-RAM with 2 MB stacks, fat LTO +
strip (binary **11 MB -> 7.7 MB**, build ~3m50s on this VM).

| Measure | Before | After |
|---|---|---|
| Idle RSS | 5.7 MB | 5.3 MB |
| 10x100 signaling peak RSS | 154 MB | **26 MB** |
| 1024-room signaling peak RSS | 339 MB | **46 MB** (~40 KB/conn) |
| Retained after 1024 room empties | 54 MB | **16 MB** |
| sim_1024 wall time | 7.5 s | 4.2 s |
| Binary size | 11 MB | 7.7 MB |

`MEET_LOW_RAM=1`: idle 5.2 MB, 4 threads total, 10x100 peak
27 MB, 512/room cap. Tests after squeeze: cargo 29/29,
clippy clean, host/record/waiting PASS, netchaos PASS,
sim_100 PASS, sim_1024 PASS, loadtest rooms PASS.

## What this does NOT prove

- Real UDP/RTP media forwarding, jitter/loss behaviour, TURN
  relay throughput, browser camera path — sandbox blocks UDP.
- 1024 *media* peers: signaling/presence/chat verified at 1024;
  media egress is a design bound (CAPACITY.md tier math), not a
  1024-peer load test. Egress NIC is the expected ceiling.
- Long-run memory behaviour (RSS retention noted above).
- Multi-node/edge cascade (hooks only).

## Media load (run locally, Jana)

```bash
./run.sh   # terminal 1 (or MEET_HTTPS=1 ./run.sh for phone)
# terminal 2: headless 2-peer audio forwarding proof
cargo run --release --bin sfu_test_client -- http://127.0.0.1:3000
# scale it: run N instances in parallel (each makes its own room;
# 10-room cap applies, so raise it for load runs)
MEET_MAX_ROOMS=1000 ./run.sh
for i in $(seq 1 20); do
  cargo run --release --bin sfu_test_client -- http://127.0.0.1:3000 &
done; wait
# watch: curl -s http://127.0.0.1:3000/metrics ; top -p $(pgrep meet-server)
```
Then two real browsers (laptop + phone, normal Wi-Fi) for
camera/mic/screen, and `?ice=relay` to force the TURN path.

## Speed audit pass (2026-12-20, same VM, release)

Before/after, alternating runs of old vs new binary:
- 10x100 rooms: knock 990 in 0.29-0.38s both (2.6-3.4k/s);
  total 0.50-0.88s both — dominated by flusher-interval phase
  alignment (presence-full wait 0.00-0.35s random), not server
  work. Signaling was already fast; the lock sharding win is
  contention isolation under mixed load, not this bench.
- HTTP: /health 12.8k req/s, /config 13.4k req/s (was 12.8k /
  13.2k) — same, rate-limiter ceiling as before.
- Static wire bytes (new): JS 107,513B identity -> 40,400B gzip;
  index revalidation -> 304, 0B. Verified with curl headers
  (content-encoding/etag/cache-control/vary).
- sim_1024 PASS 6.0s (knock 0.32s); host/record/waiting PASS;
  netchaos PASS 16.5s; cargo 29/29, clippy clean.
- Media-path wins (tracks_out index, addr cache, poll gating,
  batch I/O default-on, zero-copy transmit) are code-audited,
  not measured: UDP still blocked in this sandbox. UDP socket
  buffers verified at startup: rcv/snd 8192KB granted.
