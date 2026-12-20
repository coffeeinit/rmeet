# Packet-Level Optimizations — Rust Edge SFU (str0m + tokio)

> Context: Jana's Meet-like learning project — simulcast, separate
> audio/video channels, last-N, edge SFU. See `PLAN.md`.
> Researched 2026-12-20. Numbers below are from cited sources or
> labelled *estimate*; re-benchmark on your own hardware before
> believing any of them. The single most important rule: **measure
> first** (`perf`, `criterion`, packet counters) — an SFU at learning
> scale (≤50 participants/room, ≤ a few hundred kpps) is almost never
> syscall- or crypto-bound; it is correctness-bound (layer switching,
> NACK, PLI storms).

## TL;DR priority

| # | Optimization | Phase | Why |
|---|---|---|---|
| 1 | RTP-mode forwarding, shared plaintext `Arc<Bytes>`, per-egress pooled encrypt buffer | Day-1 | Avoids re-packetization + N copies |
| 2 | Seq/TS/SSRC + codec-header rewrite, keyframe-gated layer switch, PLI coalescing | Day-1 | Correctness, not speed — without it video freezes |
| 3 | NACK → RTX from local packet cache; never forward subscriber NACK upstream blindly | Day-1 | Cheapest loss recovery |
| 4 | Dedup (SRTP replay + seq window + layer/frame dedup) | Day-1 | Cheap, prevents decoder/NACK weirdness |
| 5 | Socket buffers, DSCP, one UDP socket + `SO_REUSEPORT` sharding | Day-1 | 10 lines, real benefit |
| 6 | Buffer pool (thread-local freelist) | Day-1/early | Kills allocator jitter |
| 7 | Pacer (leaky bucket, audio > RTX > video > padding) | Early (with TWCC) | Prevents self-inflicted congestion collapse |
| 8 | `recvmmsg`/`sendmmsg` batching | Later, when >~50k pps/core | Syscall cost only dominates at high pps |
| 9 | UDP GSO/GRO | Later, same trigger; mostly helps same-destination bursts | Big CPU win in QUIC benchmarks, awkward fit for fan-out |
| 10 | FEC generation (ULPFEC/FlexFEC) | Later / maybe never | Bandwidth tax; RTX usually cheaper at edge RTTs |
| 11 | io_uring, busy polling | Last / experiment only | Ecosystem + CPU-burn cost; epoll+mmsg is enough |

---

## 1. Duplicate frame / packet dedup

**What.** Three distinct duplicates:
- **Network duplicates / replays:** same SSRC+seq arriving twice
  (retransmit on path, TURN+host candidate race, cascade loop between
  edges). SRTP already has a replay window (RFC 3711 §3.3.2, typically
  64–128 packets) — str0m/libsrtp reject replays at decrypt. Do not
  re-implement; verify it's enabled.
- **RTX duplicates:** original arrives late *and* its RTX copy arrives.
  Receiver dedups by original seq; SFU-side, when you serve a NACK
  from cache, suppress re-serving the same seq to the same subscriber
  within ~1 RTT (NACK suppression window), else a lossy subscriber
  amplifies into an RTX storm.
- **Simulcast frame duplicates:** the same picture exists in 2–3 layers
  (different SSRC/RID, same capture time). Forwarding two layers to one
  subscriber = duplicate frames, wasted bandwidth, decoder confusion.
  Dedup = layer selection state machine forwards exactly one layer per
  (subscriber, source); on switch, drop old-layer packets with
  timestamp ≥ switch point. Also dedup at frame level for last-N /
  dynacast: if nobody subscribes to a layer, tell publisher to pause
  it (`RTCRtpEncodingParameters.active=false`, LiveKit Dynacast) —
  the cheapest packet is the one never sent.

**Implementation.** Per-source ingress: extended-seq bitmap window
(e.g. 1024-bit ring, `u64[16]`) keyed by SSRC — O(1), branch-light.
Drop if bit set and seq ≤ highest seen. Keep window ≥ max reorder
(~100–200 ms of packets). For audio (50 pps) that's tiny; video high
layer ~150–400 pps.

**Benefit.** Prevents duplicate decode, spurious NACK/PLI, cascade
loops. CPU saving is incidental. **Complexity:** low. **Phase:**
day-1 (bitmap + NACK suppression); dynacast pause when simulcast lands.
**Crates:** hand-rolled bitmap; `roaring` is overkill.

## 2. Zero-copy RTP forwarding in Rust

**Reality check.** True zero-copy end-to-end is impossible in an SFU
that terminates SRTP: ingress decrypts with publisher keys, egress
re-encrypts per subscriber with different keys/SSRC/seq. So the goal
is **one decrypt, shared plaintext, one encrypt-copy per egress** —
no intermediate copies, no re-packetization.

- **str0m frame API vs RTP mode.** str0m is sans-IO; its frame API
  depacketizes to frames and re-packetizes on write — convenient,
  correct codec handling, but copies and loses original packetization
  (MTU boundaries, RTX/FEC association). Its RTP mode exposes packets
  directly, which is what an SFU wants ("when building an SFU one
  would often talk about forwarding RTP packets")
  ([str0m docs](https://docs.rs/str0m/0.24.1/str0m/)).
  Trade-off: RTP mode = you own seq/TS rewrite, codec header munging
  (VP8 PictureID/TL0PICIDX, VP9/AV1 layer ids), NACK cache. That is
  the learning value; budget for it.
- **Share plaintext:** decrypt into a pooled buffer → freeze as
  `bytes::Bytes` (refcounted, sliceable zero-copy) or `Arc<[u8]>`.
  Fan-out to N subscribers = N refcount bumps, not N memcpy of ~1200 B.
  At 100 subscribers × 300 pps that's 30k copies/s avoided (*estimate*
  ~36 MB/s memcpy — trivial for RAM, but allocator/cache churn is not).
- **Egress:** copy plaintext once into per-subscriber pooled
  `BytesMut`, rewrite header in place (12 B + extensions), SRTP-encrypt
  in place (detached-tag AEAD API; allocating AEAD APIs cost a fresh
  `Vec` + extra payload copy per packet — removing that measured
  −11% encrypt / −16% decrypt wall time in webrtc-rs SRTP bench).
- **Avoid:** `Vec<u8>` per packet, `format!`/logging in hot path,
  `HashMap` with SipHash per packet (use `ahash`/`fxhash` or, better,
  array-indexed tables by internal `ParticipantId(u32)`/`TrackId(u32)`),
  locks per packet (shard ownership, §Threading), `Box<dyn>` dispatch
  per packet.
- **Vectored I/O:** `writev`/`sendmsg` with iovec [header][payload]
  avoids coalescing copy *only if* header and payload are separate and
  encryption can be in place on payload — SRTP auth tag append usually
  forces contiguity anyway. Don't contort design for this.

**Complexity:** medium (design discipline). **Phase:** day-1 — retrofitting
ownership later is painful. **Crates:** `bytes`, `smallvec` (header
extensions), `ahash`/`rustc-hash`.

## 3. Buffer pools (`BytesMut` pool, slab)

**What.** Preallocate fixed-size buffers (2048 B covers MTU 1500 +
SRTP tag + headroom; or 1500/2048 two classes), recycle via freelist.
Audio packets ~100–200 B waste space in 2048 B buffers but simplicity
wins; optionally a 512 B class for audio/RTCP.

**Design.**
- **Thread-local freelist** (`Vec<Box<[u8; 2048]>>` in a `thread_local!`
  or owned by the shard): zero synchronization, best cache locality.
  This beats a global pool (`crossbeam::queue::ArrayQueue`,
  `deadpool`, `object-pool`) whenever buffers don't cross threads —
  and in a sharded design they mostly don't. Cross-shard forwarding:
  send `Bytes` (refcounted) and let egress copy into its own pool.
- **Slab for state, not packets:** `slab` crate (or `slotmap` with
  generational keys) for participants/tracks/subscriptions — O(1)
  insert/remove, stable integer ids, no hash lookups in hot path.
  Generational keys prevent use-after-leave bugs when a packet for a
  departed participant arrives late.
- **Packet cache for NACK/RTX** is a ring of pooled buffers indexed by
  seq % capacity, holding `Bytes` clones; eviction = refcount drop.
- Cap pool size; on exhaustion allocate (count it as a metric) rather
  than block. Return buffers on drop via a wrapper type
  (`PooledBuf` with `Drop` pushing to freelist) — careful with
  thread-local access during thread shutdown.

**Benefit.** Removes malloc/free + zeroing from hot path; mainly
reduces tail latency/jitter, not mean throughput at low pps.
*Estimate:* allocator is ~50–200 ns/packet uncontended, worse under
cross-thread free. **Complexity:** low–medium. **Phase:** day-1
(thread-local freelist is ~40 lines). **Crates:** `bytes`, `slab`,
`slotmap`, `crossbeam` (only if cross-thread pool needed).

## 4. `sendmmsg` / `recvmmsg` batching

**What.** One syscall moves up to N datagrams (typical batch 32–64).
`sendto` costs ~5–15 µs loopback in one QUIC implementation's
measurements, capping a single thread near ~70k pps; batching pays
trap + socket-lock once, but kernel still walks UDP stack per packet.

**Fit for SFU.** Ingress: excellent — drain socket with `recvmmsg`
into pooled buffers until `EAGAIN`. Egress: harder — fan-out packets
go to *different* destinations, but `sendmmsg` supports per-message
`msg_name`, so a shard can batch all egress produced by one ingress
burst (one publisher frame → N subscribers = natural batch).
Don't add artificial delay to fill batches; flush at end of each
event-loop tick / pacer release.

**Benefit.** In a 200k pps UDP forwarder benchmark, `recvmmsg`
batching cut receive CPU from 47.8% to 27.8% of a core
([UDP ladder](https://blog.wimmesberger.dev/posts/udp-ladder-batched-kernel/)).
At 10k pps it's noise. **Complexity:** medium (unsafe `libc` structs,
partial-batch handling, `MSG_DONTWAIT`). **Phase:** later — design
egress queue as "Vec of (dst, buf) flushed per tick" from day-1 so
batching slots in. **Crates:** `libc`, `socket2` (fd access),
`nix` (has `sendmmsg` wrappers — check coverage), or hand-rolled FFI
in one audited module. tokio has no mmsg API; use `AsyncFd` +
nonblocking raw calls, or own the socket in the media thread (§Threading).

## 5. io_uring (`tokio-uring` / `glommio`)

**What.** Completion-based shared SQ/CQ rings; submit many ops, reap
completions, optionally `SQPOLL` kernel thread (burns a core),
multishot recv, provided buffer rings.

**Reality.** `tokio-uring` is single-threaded, tasks aren't `Send`,
doesn't compose with normal `#[tokio::main]`/axum, Linux-only, and
Docker's default seccomp blocks `io_uring_setup`
([cautious look](https://rusthacks.dev/library/tokio-uring-io-uring)).
`glommio`/`monoio` (thread-per-core) have had maintenance gaps —
Apache Iggy evaluated monoio/glommio and settled on `compio`
([Iggy](https://iggy.apache.org/blogs/2026/02/27/thread-per-core-io_uring/)).
For UDP specifically, the benchmark above found mmsg+GSO+GRO
(24.4% core) beat straightforward io_uring; io_uring wins when it
*also* carries GSO/GRO and multishot. SFU pps per core at learning
scale (≤50k) is far below where epoll+mmsg saturates.

**Verdict:** skip for v1. Keep media I/O behind a `Transport` trait so
an io_uring backend is a contained experiment later (good learning
project in itself). **Complexity:** high. **Phase:** last/never.
**Crates if tried:** `io-uring` (raw, most control), `compio`,
`tokio-uring`.

## 6. UDP GSO / GRO

**What.** GSO (`UDP_SEGMENT`, Linux ≥4.18): hand kernel one big buffer
+ segment size; kernel/NIC splits into datagrams late in stack — saves
per-packet stack traversal, not just syscall. GRO (`UDP_GRO`, ≥5.0):
kernel coalesces same-4-tuple ingress datagrams; app receives blob +
segment size via cmsg.

**Fit.** GRO: good for ingress from a publisher sending a frame burst
(same 4-tuple) — but you must split and process each RTP packet anyway;
saving is syscall/stack, measured: GRO alone 25.8% vs 47.8% plain,
recvmmsg+GRO 24.4% — "you need one of the two, not both"
([UDP ladder](https://blog.wimmesberger.dev/posts/udp-ladder-batched-kernel/)).
GSO: needs same destination + equal-size segments (last may be
shorter). SFU egress to one subscriber is a mix of sources/layers/
sizes; only a single publisher's frame burst to one subscriber fits,
and pacing deliberately spreads it out. QUIC loves GSO; SFU fan-out
mostly doesn't.

**Verdict:** enable GRO opportunistically if using recvmmsg anyway
(check cmsg, fall back cleanly); skip GSO until profiling says egress
syscalls dominate. **Complexity:** medium-high (cmsg parsing, fallback
paths, NIC/kernel variance). **Phase:** later. **Crates:** `libc`,
`socket2` + hand-rolled cmsg; `quinn-udp` is a good reference
implementation to read (it does GSO/GRO/ECN for QUIC).

## 7. Pacing / leaky bucket

**What.** Queue egress per subscriber, release at pacing rate =
~2.5× congestion-controller target rate (libwebrtc GoogCC default
`pacing_factor = 2.5`), so a keyframe burst (10–100× ideal frame size)
doesn't self-congest, bufferbloat the path, and poison TWCC delay
estimates. Priority: audio > RTX > video/FEC > padding; round-robin
across streams at equal priority
([libwebrtc paced sending](https://webrtc.googlesource.com/src/+/refs/branch-heads/4758/modules/pacing/g3doc/index.md)).

**SFU specifics.**
- Separate audio/video channels (Jana's design) map directly onto
  pacer priority classes; audio gets protected floor, video uses
  remainder, screen share above camera.
- Pacer is also where probing padding is generated (RTX padding to
  test headroom before layer upswitch) — pace probes too, or the
  probe itself collapses the estimate.
- Queue bound: drop/degrade rather than queue — if pacer queue delay
  > ~50–100 ms, drop video frames (whole frames, prefer dropping
  non-reference/temporal-enhancement), downswitch layer. Never let
  queue drain time grow unbounded (bufferbloat lesson).
- Implementation: token/leaky bucket per subscriber transport,
  timer wheel or next-release timestamp in shard loop; batch releases
  into `sendmmsg`. At low rates, 1–5 ms tick granularity is fine.

**Benefit.** Quality, not CPU: fewer loss bursts, stable BWE, audio
never stuck behind keyframe. **Complexity:** medium. **Phase:** early —
as soon as TWCC/BWE + simulcast exist; a simple fixed-rate bucket can
precede full GoogCC. **Crates:** hand-rolled (state is tiny);
str0m provides BWE/TWCC feedback handling — check what pacing it does
vs what you must add in RTP mode.

## 8. RTX / NACK handling in SFU

**What.** RFC 4585 generic NACK (PID+BLP), RFC 4588 RTX: retransmit on
separate SSRC/PT with original seq embedded (OSN). SFU is an RTCP
terminator: subscriber NACKs are served from SFU packet cache;
publisher-side, SFU NACKs upstream for ingress loss.

**Design.**
- **Egress cache:** per (subscriber, source) ring of last ~500 ms–1 s
  of forwarded packets (post-rewrite header, pre-encrypt plaintext or
  post-encrypt? Post-rewrite plaintext + re-encrypt on RTX is simpler
  and correct since RTX has its own seq space; caching ciphertext
  only works if RTX reuses identical header — it doesn't).
  Memory: 1.5 Mbps × 1 s ≈ 190 KB per subscription (*estimate*);
  last-N caps subscriptions, so bounded.
- **Sequencer mapping:** NACK arrives in subscriber seq space; map to
  source seq (LiveKit `sequencer`/`RTPMunger` pattern) unless cache is
  indexed by subscriber seq directly — do that, simpler.
- **NACK suppression + pacing:** coalesce duplicate NACKs within
  ~RTT/2; RTX goes through pacer at high priority but rate-capped
  (e.g. ≤20–30% of target) so loss recovery doesn't starve new media.
- **Upstream NACK:** only for packets that matter (keyframe/reference,
  audio), with suppression across subscribers — 20 subscribers missing
  the same ingress packet = 1 upstream NACK. If upstream RTX arrives,
  fan out to whoever still needs it (dedup §1).
- **Give up gracefully:** if packet aged out of cache or RTT too high
  for playout deadline, escalate to PLI (throttled, §11) instead of
  endless NACKs. Cap NACK attempts per seq (2–3).

**Benefit.** Recovers isolated loss in 1 RTT (edge RTT 20–60 ms)
without keyframe cost (~8× delta frame). **Complexity:** medium.
**Phase:** day-1 for video; audio usually relies on Opus FEC/PLC
(NACK for audio optional). **Crates:** str0m RTCP parsing; hand-rolled
cache/sequencer.

## 9. FEC (FlexFEC / ULPFEC)

**What.** Parity packets XORed over a group; receiver rebuilds lost
packet without RTT. ULPFEC (RFC 5109) rides in RED; FlexFEC
(RFC 8627, browsers speak draft-03 `flexfec-03`) is its own stream,
row+column parity can repair bursts. Chrome offers ULPFEC by default,
adds parity only when loss seen; FlexFEC sending is behind a field
trial ([FEC explained](https://www.forasoft.com/learn/audio-for-video/articles-audio/forward-error-correction-fec-red-redundancy)).
RFC 8854 guidance: retransmission is cheaper when RTT fits latency
budget.

**SFU stance.**
- **Ingress:** negotiate and *consume* publisher FEC if offered to
  repair ingress loss before forwarding (needs FEC decoder + reorder
  hold — adds delay; only worth it on lossy publisher uplinks).
  Simpler v1: don't negotiate video FEC; rely on upstream NACK.
- **Egress generation:** generating FEC per subscriber costs CPU
  (XOR over payloads — cheap, SIMD-friendly) + 10–25% bandwidth tax
  on every packet to insure against loss that RTX fixes in 1 RTT.
  At edge RTTs, RTX wins. FEC earns its keep at high RTT (intercontinental
  cascade links?) or very lossy last mile.
- **Audio:** Opus in-band FEC (`useinbandfec=1`) + RED is nearly free
  and effective — enable day-1; it's publisher-side, SFU just forwards.
- If FEC packets are forwarded, they must be layer-consistent
  (parity over packets the subscriber actually receives) — another
  reason generation, if ever, is per-subscriber post-layer-selection.

**Complexity:** high (correct masks, draft-03 vs RFC 8627 wire
differences, protection-group delay). **Phase:** later/maybe never
for video; Opus FEC day-1. **Crates:** no mature standalone Rust
FlexFEC crate assumed — would be hand-rolled XOR + header logic.

## 10. Jitter buffer (SFU-side minimal)

**What.** SFU deliberately runs **no playout jitter buffer**: forward
near arrival order; receiver's NetEq (audio) / video frame buffer
does reorder + concealment with target delays of tens of ms
([SFU vs MCU](https://www.real-time-media-architecture.com/media-server-architecture/sfu-vs-mcu-topologies/)).
Adding SFU buffering adds latency to *every* subscriber and duplicates
receiver logic badly (SFU doesn't know each receiver's playout clock).

**Minimal exceptions (not a jitter buffer):**
- **Reorder window for dedup/NACK bookkeeping** — state only, packets
  still forwarded immediately, including out-of-order ones. Receivers
  handle reorder; rewriting seq (§12) must handle out-of-order
  consistently via range-map of offsets.
- **Tiny hold for FEC repair / RTX arrival** if consuming ingress FEC
  (hold ≤ a few ms, only for incomplete frames) — later phase.
- **Pacer queue** (§7) is the only intentional egress delay, bounded.
- **Active-speaker / audio-level** computation needs no buffering,
  just header-extension levels + smoothing.

**Complexity:** none (it's an omission). **Phase:** day-1 decision,
document it so nobody "fixes" it later.

## 11. Keyframe request on layer switch (PLI/FIR)

**What.** Simulcast upswitch/downswitch and new subscription can only
start decoding at a keyframe of the target layer. SFU sends PLI
(RFC 4585 PSFB FMT=1) upstream; FIR (RFC 5104) is for decoder refresh
regardless of loss — routine use should be PLI. Keep forwarding old
layer until target keyframe arrives, then switch atomically at frame
boundary.

**Cost control — the whole game.** 720p keyframe 40–60 KB vs delta
4–7 KB (~8×); 1 keyframe/s lifts mean uplink ~25–30% and can trigger
BWE downshift ([keyframe strategies](https://www.real-time-media-architecture.com/media-server-architecture/selective-forwarding-unit-design/keyframe-request-strategies-in-an-sfu/)).
- **Coalesce:** at most 1 PLI per (source, layer) per 500 ms–1 s,
  regardless of how many subscribers ask. Track pending-switch set.
- **Serve locally first:** subscriber PLI after loss → try RTX from
  cache; escalate upstream only after ~1 RTT of failed repair.
- **Cached keyframe:** if a recent (<~1–2 s) keyframe of target layer
  is in cache and no reference chain is broken... generally *not*
  safe to replay old keyframe then jump to live deltas (references
  diverge) — only works if you then forward the full delta chain
  since that keyframe. Skip in v1; request fresh.
- **Downswitch** also needs keyframe of lower layer (independent
  encoding) — same path. Don't switch layers more often than
  ~1–2 s hysteresis, else PLI churn eats the bandwidth you saved.

**Complexity:** medium (state machine per subscription: current layer,
pending layer, PLI last-sent). **Phase:** day-1 with simulcast.
**Crates:** str0m `Writer::request_keyframe` in frame mode; RTCP
construction in RTP mode.

## 12. RTP seq / timestamp rewrite on layer switch

**What.** Each simulcast layer has independent SSRC, seq, timestamp
base, and codec picture ids. Subscriber must see one continuous
stream: single egress SSRC, gapless seq (gaps trigger NACKs for
packets that never existed), monotonic timestamps at 90 kHz video /
48 kHz Opus, continuous VP8 PictureID/TL0PICIDX (VP9/AV1 equivalents).

**Design (LiveKit `RTPMunger` pattern,
[simulcast intro](https://livekit.com/blog/an-introduction-to-webrtc-simulcast)).**
Per (subscriber, source) munger state:
- `sn_offset`, `ts_offset`: egress = ingress + offset; recompute at
  switch so first packet of new layer = last egress seq + 1, and ts =
  last egress ts + frame duration (don't trust new layer's ts base).
- **Range map** of historical offsets so out-of-order/RTX packets from
  before a switch translate consistently with their neighbours.
- **Exclude** padding-only and dropped (temporal-layer-filtered,
  non-selected) packets from egress seq space — increment offset
  instead of leaving gaps.
- Rewrite TWCC transport-wide seq extension per egress packet
  (monotonic per transport), audio-level extension preserved,
  RID/SSRC extensions stripped or rewritten to egress identity.
- Marker bit, PT remapped to subscriber's negotiated PT.
- Extended (64-bit) internal seq/ts to avoid wrap bugs; truncate to
  16/32-bit on wire.

**Benefit.** Correctness: without it, every switch = freeze + NACK
storm + PLI. **Complexity:** medium-high — the subtlest code in the
SFU; property-test it (gapless, monotonic, wrap). **Phase:** day-1
with simulcast. Note: if using str0m frame API, str0m re-packetizes
and handles much of this; RTP mode = you own it. Choose consciously.

## 13. SRTP decrypt/encrypt cost

**Measured.** 1200 B packet, Apple M1 Max, webrtc-rs bench: AEAD
AES-128-GCM encrypt ~327 ns / decrypt ~334 ns (ring); AES-128-CM +
HMAC-SHA1-80 ~1.72 µs each (ring), ~1.02 µs (aws-lc-rs). Older
libsrtp numbers: GCM ~2.4× faster than CM+HMAC. GCM tag is 16 B vs
HMAC 4/10 B — bandwidth vs CPU trade; browsers negotiate GCM by
default in modern stacks.

**Math for SFU.** Per ingress packet: 1 decrypt. Per egress copy:
1 encrypt. 50 participants, last-N=9 video + all audio: rough
*estimate* 20k egress pps → GCM ≈ 20k × 0.35 µs ≈ 7 ms CPU/s ≈
0.7% of a core. Crypto is **not** your bottleneck; syscalls and
copies are, and even those only at scale. Still:
- Prefer AEAD-GCM profile; ensure AES-NI / ARM crypto extensions
  actually engaged (software AES fallback measured 18× slower on
  aarch64 in one Rust stack — verify, don't assume).
- In-place encrypt/decrypt into pooled buffers (§2); pre-keyed
  contexts per transport (key derivation once, not per packet).
- str0m crypto backend choice (ring vs aws-lc-rs vs OpenSSL) —
  benchmark the one you ship; aws-lc-rs was ~40% faster on CM/HMAC
  above, similar on GCM.
- E2EE (SFrame) later doesn't remove SRTP cost; it adds frame crypto
  at endpoints, SFU still terminates SRTP.

**Complexity:** low (choose profile/backend, in-place APIs).
**Phase:** day-1. **Crates:** via str0m; `ring` / `aws-lc-rs`.

## 14. DSCP / QoS marking

**What.** RFC 8837: audio EF (46), interactive video AF41/AF42 (34/36),
low priority DF (0). Chrome marks EF audio / AF41 video. Set via
`IP_TOS` (IPv4) / `IPV6_TCLASS` (IPv6) = `dscp << 2` (preserve ECN
bits), or per-packet cmsg if audio/video share one socket — Jana's
separate channels help: separate sockets (or per-packet marking) so
audio EF isn't diluted by video, and vice versa. Note RFC 8837:
multiplexed flows on one transport should carry same DSCP — if
BUNDLE forces one 5-tuple, mark AF41 for all or split transports;
decide explicitly.

**Benefit.** Real on managed LAN/Wi-Fi (WMM voice/video queues) and
enterprise networks; ISPs often bleach DSCP on public internet, so
zero there — but marking is ~free. Also enables your own edge QoS
(tc HTB/fq_codel classes) to protect audio under congestion.
**Complexity:** trivial. **Phase:** day-1. **Crates:** `socket2`
(`set_tos_v4`/`set_tclass_v6` — verify names in version used).

## 15. Socket buffer tuning

**What.** `SO_RCVBUF`/`SO_SNDBUF` per media socket; kernel doubles
requested value for accounting. Defaults (~208 KB historically) hold
only ~150 MTU packets — one scheduling hiccup = burst drop
(`UdpRcvbufErrors` in `/proc/net/snmp`).

**Sizing.** Ingress socket: absorb 10–20 ms of aggregate ingress.
*Estimate:* 100 publishers × 1.5 Mbps = 150 Mbps ≈ 19 MB/s → 20 ms ≈
375 KB payload, but skb overhead inflates ~2–3×; request 4 MB,
raise `net.core.rmem_max`/`wmem_max` to ≥8–16 MB on the host
(128 MB ceilings in QUIC guides are for multi-Gbps; don't copy
blindly — oversized buffers hide a slow receiver and add latency
when they fill). Egress: pacer should be the queue, not kernel —
keep `SO_SNDBUF` modest (1–2 MB) so backpressure surfaces in your
pacer where you can drop video, not in kernel where you can't.
Also: `netdev_max_backlog`, NIC ring size (`ethtool -g/-G`), IRQ/RSS
affinity at scale; `SO_REUSEPORT` + `SO_INCOMING_CPU` for sharding.

**Benefit.** Eliminates avoidable burst loss — often misdiagnosed as
"network loss" triggering NACK/PLI. **Complexity:** trivial +
host sysctl. **Phase:** day-1, verify effective values with
`getsockopt` and log them. **Crates:** `socket2`.

## 16. Busy polling

**What.** `SO_BUSY_POLL` (µs) + `net.core.busy_poll`: spin in kernel
polling NIC queue instead of interrupt/sleep; saves ~10–50 µs wakeup
latency, costs a spinning core; driver support varies. Red Hat
recommends 50 µs, and epoll instead for hundreds of sockets.

**Verdict for SFU.** Media latency budget is dominated by network RTT
(20–100 ms) + jitter buffer (20–60 ms); saving 30 µs is unmeasurable
to users and burns CPU you could spend forwarding. Only relevant for
HFT-style or kernel-bypass experiments. A cheaper cousin: shard thread
does bounded spin (e.g. 50–200 µs) before parking when traffic is
active — adaptive, no sysctl, still usually unnecessary.
**Complexity:** low to enable, high to justify. **Phase:** never /
experiment. **Crates:** `libc` setsockopt.

---

## Optimized Rust codebase structure

### Cargo workspace

```
meet/
├─ Cargo.toml                  # workspace, shared deps, profiles
├─ crates/
│  ├─ sfu-core/                # pure logic, no I/O: room/track/subscription
│  │                           #   state, layer selection, last-N, active
│  │                           #   speaker, PLI coalescing, munger (§12),
│  │                           #   dedup window, pacer bucket, NACK cache
│  │                           #   → unit/property-testable sans sockets
│  ├─ sfu-media/               # hot path: shard loop, str0m Rtc driving,
│  │                           #   RTP forwarding, buffer pools, transport
│  │                           #   (UDP socket, mmsg/GRO backends behind trait)
│  ├─ sfu-signaling/           # axum WebSocket, SDP/ICE exchange, room
│  │                           #   codes/lobby, auth tokens (control plane)
│  ├─ sfu-control/             # allocator/edge registry client, cascade
│  │                           #   protocol (Phase 5), dynacast demand
│  ├─ sfu-proto/               # signaling + cascade message types (serde)
│  ├─ sfu-metrics/             # counters/histograms, Prometheus export
│  └─ meet-server/             # binary: config, wiring, tokio runtime
│                              #   for control plane, spawns media shards
├─ client/                     # PWA (HTML/JS now, WASM later)
└─ xtask/                      # load-gen (fake publishers), bench harness
```

Rules: `sfu-core` depends on nothing async; `sfu-media` never calls
signaling; control→media via bounded channels with *commands*
(join/leave/subscribe/layer-policy), media→control via events
(stats, speaker change) — never per-packet channel hops.

### Threading model

```
┌─ tokio multi-thread runtime (control plane) ─────────────┐
│ axum WSS signaling · room registry · allocator · metrics │
│ HTTP · TURN allocation · timers (slow: 100ms–1s)         │
└──────────────┬───────────────────────────▲───────────────┘
        commands (bounded, rare)     events/stats (batched 1s)
┌──────────────▼───────────────────────────┴───────────────┐
│ Media shards: N = cores−1 dedicated OS threads, pinned   │
│ Each shard owns: 1 UDP socket (SO_REUSEPORT) or a set of │
│ participants hashed by room/participant; str0m Rtc        │
│ instances; buffer pools; pacers; NACK caches.            │
│ NO locks, NO .await, NO allocation in packet path.       │
│ Cross-shard forward: Arc<Bytes> via lock-free queue      │
│ (crossbeam ArrayQueue) — only when room spans shards;    │
│ prefer room-affinity so fan-out stays shard-local.       │
└──────────────────────────────────────────────────────────┘
```

- **Why not tokio tasks per participant for media:** work-stealing
  migrates state across cores (cache loss), `.await` per packet adds
  wakeup cost, and str0m's contract — *mutate → drain `poll_output`
  to `Timeout` → mutate* — fits a shard event loop naturally
  ([str0m docs](https://docs.rs/str0m/0.24.1/str0m/)).
  Tokio remains right for signaling/control.
- **Shard loop:** `poll`/`epoll` (via `mio` or raw) with timeout =
  min(next pacer release, next str0m timeout, next RTCP timer);
  drain ingress (`recvmmsg` later), process, flush egress batch.
- **Audio/video separation:** same shard, separate queues/priorities
  and subscription tables per channel; audio processed first each
  tick. Separate sockets optional (§14 DSCP).
- **Edge cascade (Phase 5):** cascade link = another "participant"
  in shard terms, with layer-demand aggregation (dynacast across
  edges) in control plane.

### Hot path — per-packet flow

```
UDP datagram (pooled buf)
 1. classify: STUN / DTLS / SRTP / SRTCP (first byte + PT)
 2. route: 5-tuple → participant (hash map, cold-ish) → shard-local idx
 3. str0m handle_input → decrypt SRTP (replay check = dedup layer 1)
 4. parse RTP header + extensions (RID, TWCC seq, audio level) — zero-copy views
 5. dedup window check (SSRC, ext-seq) → drop duplicates
 6. identify (source track, layer); update stats, active-speaker, BWE input
 7. subscription lookup: which subscribers, which layer each wants,
    last-N filter → if none: drop (+ dynacast pause signal, throttled)
 8. freeze plaintext as Bytes (shared); insert into ingress/NACK cache ring
 9. per subscriber (shard-local first):
      a. layer gate: if pending switch and not keyframe → skip (old layer continues)
      b. munge: SSRC/PT/seq/ts/TWCC-ext/codec picture-id rewrite (§12)
      c. copy into pooled egress buf, SRTP-encrypt in place
      d. enqueue to subscriber pacer (audio > RTX > video)
10. pacer release (token bucket) → egress batch → sendmmsg/sendto
RTCP path (parallel, low rate): NACK→cache/RTX, PLI→coalesce→upstream,
    TWCC feedback→BWE→layer policy, RR/SR→stats
```

Invariants to assert in debug builds: egress seq gapless per
subscription, ts monotonic, no packet forwarded to its publisher,
audio never queued behind video, PLI ≤1/(source,layer)/500 ms.

### Build/profile notes

- `[profile.release] lto="fat", codegen-units=1, panic="abort"`
  (media binary), `target-cpu=native` on your own edge boxes only.
- Allocator: default glibc is fine with pools; `mimalloc`/`jemalloc`
  (`tikv-jemallocator`) only if profiling shows allocator contention.
- Metrics per shard, aggregated lock-free (`AtomicU64` counters,
  histogram buckets): pps in/out, drops by reason (dedup, no-subscriber,
  pacer, pool-exhaust), PLI/NACK/RTX rates, layer switches, queue delay.
  If you can't see drop reason, you can't optimize.

## Sources

- str0m docs (sans-IO, RTP mode, poll_output contract): https://docs.rs/str0m/0.24.1/str0m/
- LiveKit simulcast (seq/ts rewrite, dynacast): https://livekit.com/blog/an-introduction-to-webrtc-simulcast
- libwebrtc paced sending (leaky bucket, priorities): https://webrtc.googlesource.com/src/+/refs/branch-heads/4758/modules/pacing/g3doc/index.md
- UDP batching/GSO/GRO measurements: https://blog.wimmesberger.dev/posts/udp-ladder-batched-kernel/
- io_uring in Rust (tokio-uring limits): https://rusthacks.dev/library/tokio-uring-io-uring
- Thread-per-core io_uring evaluation (Iggy): https://iggy.apache.org/blogs/2026/02/27/thread-per-core-io_uring/
- FEC overview (ULPFEC/FlexFEC/RTX trade-off): https://www.forasoft.com/learn/audio-for-video/articles-audio/forward-error-correction-fec-red-redundancy
- SRTP bench (GCM vs CM+HMAC, in-place AEAD): https://code.yumekei.org/mirrors/github-com/webrtc-rs/rtc/file/rtc-srtp/benches/README.md.html
- Keyframe request strategies / PLI coalescing: https://www.real-time-media-architecture.com/media-server-architecture/selective-forwarding-unit-design/keyframe-request-strategies-in-an-sfu/
- SFU vs MCU (no SFU jitter buffer): https://www.real-time-media-architecture.com/media-server-architecture/sfu-vs-mcu-topologies/
- DSCP values EF/AF41, RFC 8837 summary: https://warmtransfer.net/knowledge/qos-marking
- Busy polling / socket buffers: https://docs.redhat.com/en/documentation/red_hat_enterprise_Linux/7/html/performance_tuning_guide/sect-red_hat_enterprise_linux-performance_tuning_guide-networking-configuration_tools
- RFCs: 3550 RTP, 3711 SRTP, 4585 AVPF/NACK/PLI, 4588 RTX, 5104 FIR,
  5109 ULPFEC, 8627 FlexFEC, 8837 DSCP, 8854 FEC guidance.

## Speed audit pass (2026-12-20) — implemented + ranked next

Implemented (safe wins, measured in LOADTEST.md):
- **Per-room lock sharding**: outer lock guards only the room map;
  each room has its own lock; connections cache their RoomRef.
  Flusher snapshots under the room lock and builds/sends payloads
  lock-free (presence sort+string build previously ran under the
  one global lobby lock). Presence top-200 via partial select.
- **SFU media path**: tracks_out index map (was linear scan +
  Weak upgrade per forwarded frame, ~2048 entries at webinar
  scale); source-addr -> client cache verified by accepts() (was
  accepts() scan of all clients per inbound packet); poll gating
  (dirty/due/250ms-safety; idle viewers no longer polled + Timeout
  input ~50x/s); Transmit datagram moved not copied; rid compared
  as &str (was to_string per frame); Prop carries room_id u64 (was
  room String clone per frame); env-var reads cached (was per loop
  iteration); recompute_plans reuses base plan by reference (was
  deep clone incl. HashMap per subscriber per tick), compares
  before rebuilding plan maps, dynacast change = 3-bit mask.
- **Batch UDP I/O default-on (Linux)** with MSG_WAITFORONE (the
  missing flag was why it was opt-in: recvmmsg otherwise waits to
  fill the batch), reusable mmsghdr scratch (was 3 Vec allocs per
  call), sendmmsg remainder retry, startup log of actual kernel
  socket buffers vs requested (sysctl cap visibility).
- **HTTP/static**: TCP_NODELAY on accepted sockets; pre-gzipped
  asset siblings served when accepted (JS 107.5KB -> 40.4KB wire,
  zero per-request CPU, no compression dependency); ETag/304 for
  index+assets; Bytes cache (was 105KB memcpy per load); dist dir
  resolved once; /config pre-serialized; rate limiter alloc-free
  (IpAddr,u8) key; token() thread-local urandom + table hex.

### Ranked big ones

1. **SFU multi-thread sharding by room — DONE in final v1** (`MEET_SFU_SHARDS`, default min(cores,4), per-shard UDP port `UDP_PORT+i`, room pinned to least-loaded shard; design (a) below as implemented). Original analysis kept for the record:
   The real ceiling was:
   Today one SFU thread does all SRTP decrypt/encrypt + forwarding
   for all 10 rooms; CAPACITY.md estimates ~2.6 cores of forwarding
   for one 100-person meeting, so on 4-8 vCPU the single thread
   saturates long before RAM/NIC for multi-room load. Design:
   N shard threads (min(rooms, cores-1)), room pinned to a shard
   by hash at creation; each shard owns its clients/tracks/plans
   exactly as sfu_loop does today (no shared mutable state, the
   current loop body becomes the shard body); one UDP socket per
   shard with SO_REUSEPORT on the same port — kernel hashes
   5-tuples, but a peer's packets must land on its room's shard,
   and REUSEPORT hashing does not know rooms. So either (a) one
   socket per shard on distinct ports + per-room candidate port
   in SDP (simple, firewall must open a small UDP range), or
   (b) single socket + dedicated RX thread classifying by cached
   source addr -> shard channel (adds a hop + copy per packet,
   ~1-2us, still fine). (a) is cleaner. Signaling already shards
   per room; SfuMsg gains a shard route. Expected gain: near-
   linear in shards for multi-room load (10 rooms on 4 shards
   ~= 3.5-4x media CPU); a single 1024 webinar stays on one shard
   (room is the shard unit) — splitting one room needs the
   cascade/forwarding-table design below, much riskier. Effort:
   medium (loop is already self-contained); risk: medium
   (negotiation/track propagation must stay shard-local — it
   already is, since tracks only propagate within a room).
   (Implemented in final v1 ahead of that trigger, per Jana.)
2. **VP9/AV1 SVC** — bandwidth, not CPU: one layered stream
   instead of 3 simulcast encodes saves publisher uplink (~30-40%)
   and SFU ingress; AV1 ~30% better than VP9 at same quality but
   encode cost on weak laptops + Safari support still uneven.
   str0m forwards VP9/AV1 RTP opaquely; work is client codec
   preference + layer extraction from dependency descriptors
   (VP9) instead of RID. Rank below sharding: simulcast already
   works everywhere.
3. **WHIP/WHEP** — ingest/egress interop (OBS -> room, room ->
   CDN/player) over HTTP POST SDP. Cheap to add later (one
   endpoint reusing join path), zero gain for browser-to-browser
   meetings. Add only if streaming-in/out becomes a requirement.
4. **Per-packet DSCP / GSO** — micro; pacing already spreads
   bursts, single-socket EF marking is close enough on LAN/VPS.
