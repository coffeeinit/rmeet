# GitHub SFU Research — Rust Meet-like Edge SFU

Checked 2026-12-20 via GitHub READMEs / project docs (URLs below are the
ones returned by search, not guessed). Target design assumed throughout:

- Rust + **str0m + tokio**, single node first, edge-ready interfaces
- **Separate audio / video channels** end to end (separate m-lines,
  forwarding tables, priority queues, budgets; screen share = third channel)
- Simulcast **180p / 360p / 720p**, **last-N = 9** video, **top-3 audio**
- Learning project, not publishing — copy *ideas*, keep scope tiny

> Activity notes are approximate, from README/search freshness at check
> time. Licenses matter only if code is copied; ideas/architecture are free
> to learn from everywhere (Janus is the one GPL project in the list).

---

## 1. Summary table

| Project | Lang | Model | Simulcast / SVC | Dynacast / last-N | Cascade / edge | License |
|---|---|---|---|---|---|---|
| [str0m](https://github.com/algesten/str0m) | Rust | sans-IO library, 1 `Rtc` per peer | Simulcast (RID) ✅, SVC ❌ (you build policy) | Neither — you build it | None — you build it | MIT OR Apache-2.0 |
| [webrtc-rs](https://github.com/webrtc-rs/webrtc) (+ [rtc](https://github.com/webrtc-rs/rtc), [sfu](https://github.com/webrtc-rs/sfu/)) | Rust | sans-IO core + async driver; sfu = nested sans-IO | Core supports tracks; sfu simulcast still TODO-ish | No | No | MIT/Apache-2.0 |
| [LiveKit](https://github.com/livekit/livekit) | Go (Pion) | Full platform, room/participant/track | Simulcast ✅ SVC VP9/AV1 ✅ | **Dynacast ✅**, adaptive stream, selective subscription | Multi-node via Redis, **room pinned to one node** (cloud = mesh) | Apache-2.0 |
| [mediasoup](https://github.com/versatica/mediasoup) | C++ worker + Node/Rust API | Library: worker→router→transport→producer/consumer | Simulcast ✅ SVC ✅ | Per-consumer layer prefs + priority; no built-in last-N/dynacast policy | **Pipe transports** router↔router, same/cross host | ISC |
| [Janus Gateway](https://github.com/meetecho/janus-gateway) | C | Core + plugins; VideoRoom = SFU, AudioBridge = MCU | Simulcast ✅ SVC VP9/AV1 ✅ | Publisher cap per room; no last-N policy | Manual RTP forwarding to another host | **GPL-3.0** (commercial avail.) |
| [Galène](https://github.com/jech/galene) | Go (Pion) | Complete small server + web client, group = room | Simulcast ✅ SVC VP8/VP9 ✅ | Activity detection; no formal last-N | Single server, built-in TURN | MIT |
| [ion-sfu](https://github.com/ionorg/ion-sfu) | Go (Pion) | Embeddable engine, pub/sub PCs | Simulcast layer switching in DownTrack | Audio-level indication; no last-N/dynacast | Via wider Ion distributed system, not core | MIT |
| [Jitsi Videobridge](https://github.com/jitsi/jitsi-videobridge) | Kotlin/Java | SFU in Meet suite (Jicofo focus, Prosody XMPP) | Simulcast ✅ SVC ✅ | **Last-N is native here**, bandwidth allocator, dominant speaker | **Octo/relays**: one conference cascaded over bridges | Apache-2.0 |
| Membrane RTC Engine (`jellyfish-dev/membrane_rtc_engine`) | Elixir | Pipeline of Endpoints (actors), media events | Simulcast ✅ (h/m/l, receiver-selected) | Receiver encoding selection; no last-N | Endpoint can spawn on another BEAM node | Apache-2.0 |
| [Fishjam](https://github.com/fishjam-dev/fishjam) | Elixir (on Membrane) | General media server: rooms/peers/components | Via Membrane simulcast | Room types, not last-N | Single server (cloud product now) | Apache-2.0 |
| Cloudflare Calls / [partytracks](https://github.com/cloudflare/partykit) | TS client; closed SFU | Anycast "super-peer", sessions + tracks, **no rooms** | Simulcast, SFU picks layer | App builds stage/last-N from track metadata | **The edge reference**: nearest PoP + inter-PoP forwarding | Client open; SFU is a service |
| [atm0s-media-server](https://github.com/8xff/atm0s-media-server) | Rust | Decentralized nodes: console/gateway/connector/media | WebRTC SFU (check per-release) | — | **PubSub-per-stream cascading**, Cloudflare-like claim | MIT |
| [videocall-rs](https://github.com/security-union/videocall-rs) | Rust | **Not WebRTC**: WebTransport/QUIC + WS fallback, NATS mesh | No simulcast story (VP9/Opus pure Rust) | — | NATS subject per meeting, relays scale out | MIT/Apache-2.0 |

---

## 2. The two Rust WebRTC stacks

### 2.1 str0m — the chosen core

- **Language/architecture:** Pure Rust, **sans-IO**: "`Rtc` instance itself
  is not doing any network talking… no internal threads or async tasks. All
  operations are happening from the calls of the public API." Deliberately
  not a `RTCPeerConnection` API. One `Rtc` = one peer connection; you own
  sockets, timers, threads. Run-loop contract: *mutate → drain
  `poll_output` until `Output::Timeout` → mutate…* (single-mutation
  invariant). Originally by Martin Algesten (Lookback), explicitly built
  for "str0m as a server SFU" first, P2P second.
- **SFU example:** the `chat` example connects multiple browsers as an SFU,
  multiplexing all traffic over **one server UDP socket** with two threads
  (web server + SFU loop). This is the single most relevant file to read.
- **Layers/policy:** Simulcast ✅ (RID-based, incl. a
  `simulcast-rid-mapping` test), codecs VP8/VP9/H.264/Opus, RTP-level API
  available, BWE/TWCC machinery present (`str0m::bwe`). **No** SVC layer
  policy, dynacast, last-N, active-speaker, rooms, or cascading — all of
  that is *your* code, which is exactly the learning value.
- **License/activity:** MIT OR Apache-2.0; actively developed, pre-1.0
  (0.24–0.26 line seen in docs at check time), small maintainer group.
  Pin the version; expect API churn between minors.
- **COPY:** sans-IO discipline (deterministic tests: feed packets + fake
  clock, assert outputs); one-UDP-socket demux by ufrag/4-tuple (ICE-lite
  style, like webrtc-rs/sfu below); the mutate→drain loop as the peer-task
  skeleton; RID as the layer key (never SSRC — SSRCs change).
- **AVOID:** treating it like a browser PeerConnection (callbacks/async
  inside); building your own ICE/DTLS/SRTP "to learn" in v1 — str0m *is*
  that layer; depending on P2P-mode paths that upstream tests less.

### 2.2 webrtc-rs — the alternative, and a design reference

- **Language/architecture:** Rust, originally a Pion rewrite. Current
  shape (0.20/0.21 line): **`rtc`** = sans-IO protocol core (ICE/STUN/
  TURN/DTLS/SCTP/SRTP/RTP/RTCP/SDP, "95%+ W3C API compliance"), **`webrtc`**
  = thin async layer (`PeerConnection` handle + `PeerConnectionDriver`
  background event loop owning sockets), runtime-agnostic (tokio/smol/
  mock via a `Runtime` trait). Older 0.17 line is maintenance/bugfix only.
- **webrtc-rs/sfu:** a sans-IO SFU on `rtc`, and the cleanest published
  Rust SFU architecture sketch: three nested sans-IO layers
  `Sfu → Room → Client` (each implements the same `Protocol` trait),
  `Demuxer` mapping datagrams to `(RoomId, ClientId)` via STUN ufrag
  encoding room/client ids + learned 4-tuple affinity, `ForwardTable`
  keyed by `{publisher, mid}` (mid, not SSRC, is the stable dedup key),
  `Room::reconcile` diffing the desired forwarding matrix on membership
  change, and an RTCP interceptor relaying subscriber PLI/FIR to the
  publisher so new subscriptions light up fast. One shared UDP socket,
  ICE-lite. Its own org page lists **simulcast, pub/sub, congestion
  control in `sfu` as open contribution areas** — i.e. not done.
- **License/activity:** MIT/Apache-2.0 dual; very active in 2026, but in
  the middle of an architecture transition (two release lines) — API
  stability risk if adopted as the core today.
- **COPY:** the `Sfu/Room/Client` nesting and `reconcile()` diffing idea;
  ufrag-encoded demux; mid-keyed forward table; PLI-relay interceptor;
  mock-runtime deterministic tests. Even on str0m, structure the room
  code this way.
- **AVOID:** switching cores mid-project to chase the W3C-shaped API;
  assuming `sfu` gives you simulcast/last-N — it doesn't yet; the
  driver-per-PC task sprawl if you want one-thread-per-room-shard control.

**Verdict for Jana:** str0m stays. webrtc-rs is the *architecture textbook*
(room/client/forward-table/reconcile), str0m is the *engine*.

---

## 3. Production SFUs to steal policy from

### 3.1 LiveKit (Go/Pion) — steal dynacast + adaptive stream

- **Architecture:** Full platform, not a library. Data model
  **Room → Participant → Track** (publication/subscription). Go server on
  Pion (with LiveKit-maintained forks), JWT tokens, server APIs, webhooks,
  SDKs everywhere. `pkg/sfu` owns receivers/downtracks, layer selection,
  stream allocation, BWE, packet buffers, NACK/PLI.
- **Layers:** Simulcast ✅ (default in SDKs), SVC VP9/AV1 ✅, speaker
  detection, selective subscription, E2EE.
  - **Dynacast:** server counts subscribers per simulcast layer; when a
    layer has zero consumers it signals the publisher to **pause encoding
    that layer entirely** (saves publisher CPU + uplink); resumes on
    demand. With SVC it can only pause whole streams, not layers.
    ([docs](https://docs.livekit.io/transport/media/advanced/))
  - **Adaptive stream:** client reports tile visibility/size; SFU pauses
    or down-layers tracks nobody is actually looking at.
  - Together: publishers only encode what's watched, subscribers only
    receive what fits — a closed loop. This is the modern baseline.
- **Scaling:** Redis-coordinated multi-node, but a **room lives on one
  node** — scaling = more rooms, not one room across regions (their cloud
  adds a mesh). Important contrast with Jitsi Octo / Cloudflare.
- **License/activity:** Apache-2.0, extremely active (server 1.13/1.14
  line late 2026), AI-agents pivot in positioning but SFU core is mature.
- **COPY:** dynacast demand refcounting per layer (with a grace period so
  layers don't flap); adaptive-stream input (tile size/visibility →
  max layer); track publication/subscription as separate concepts from
  participants; speaker detection as an SFU service; JWT room tokens.
- **AVOID:** the platform surface (SIP, egress/ingress, agents, Redis,
  Twirp APIs) — years of scope; room-pinned-to-one-node as your *edge*
  answer (it isn't cascading); Pion-style goroutine-per-track translated
  literally into tokio task-per-packet.

### 3.2 mediasoup (C++ worker, Node/Rust API) — steal the object model

- **Architecture:** A **library, not a server**: "minimalist: just handle
  the media layer… signaling agnostic… super low level API." Media runs
  in C++ **worker** subprocesses (libuv), one worker ≈ one core. Inside:
  **Router** (≈ room) → **Transport** (per participant, single ICE+DTLS,
  many streams) → **Producer** (published track) / **Consumer**
  (subscribed track). Also plain-RTP in/out, data channels.
- **Layers:** Simulcast ✅ SVC ✅, congestion control, sender+receiver BWE
  with spatial/temporal layer distribution, per-consumer preferred layers
  and **consumer priority (1–255)** for bandwidth allocation. No built-in
  last-N or dynacast — your app sets consumer layers/pauses; the engine
  enforces.
- **Scaling:** **Pipe transports** connect routers across workers and
  across hosts — cascading is a primitive you assemble, placement and
  rebalancing are your job. Rule of thumb from their docs: ~500 consumers
  per worker is comfortable; count consumers, not participants
  (N people ⇒ ~N² consumers before last-N).
- **License/activity:** ISC, very active (3.31/3.32 line late 2026,
  recently replaced libwebrtc-based BWE with its own). Rust crate exists
  but still drives the C++ worker.
- **COPY:** Router/Transport/Producer/Consumer vocabulary — it maps 1:1
  onto separate audio/video channels (audio producer, video producer,
  screen producer; independent consumers with independent pause/layer);
  consumer priority (audio > screen > active-speaker video > gallery);
  pipe-transport as the cascade primitive shape (a "producer" whose
  source is another edge); counting consumers for capacity.
- **AVOID:** C++ worker subprocess + IPC in a Rust learning project;
  building signaling/rooms/auth from zero *without* admitting that's
  half the project (it is — budget for it); per-consumer renegotiation.

### 3.3 Jitsi Videobridge (Kotlin/Java) — steal last-N + allocation

- **Architecture:** SFU inside the Jitsi Meet suite: Jicofo = conference
  focus (picks a bridge per conference), Prosody = XMPP signaling,
  Videobridge = media router (hundreds of conferences/server), Jibri =
  recording. Modules: `rtp`, `jitsi-media-transform` (pipeline nodes,
  SSRC rewriting for seamless layer switches), `jvb`.
- **Layers:** Simulcast ✅ SVC ✅, GCC/TWCC BWE. **Last-N originates
  here**: receiver signals `LastN` (max video streams; 0 = audio-only),
  selected/on-stage sources override speech order, per-source
  `maxHeight`/`maxFrameRate` constraints. Their
  [allocation doc](https://github.com/jitsi/jitsi-videobridge/blob/master/doc/allocation.md)
  is the best public write-up: **prioritize** (speech activity + selected
  + on-stage) → **apply LastN** → allocate layers within BWE, one layer
  per source per receiver. Note: Meet's `channelLastN` defaults to
  unlimited — you must set it; for Jana, hard-default 9.
- **Scaling:** **Octo/relays** — one conference cascaded across bridges
  (ICE+DTLS-SRTP between bridge pairs), enabled in both bridge and Jicofo
  config. The classic "same room, many regions" answer.
- **License/activity:** Apache-2.0, steady (2.3 line, monthly-ish stable
  releases through late 2026), longest-running production SFU here.
- **COPY:** the three-phase allocator (prioritize → last-N → layer-fit)
  as a pure function you can unit-test; dominant-speaker with speech
  history, not instant loudness; on-stage/selected overrides (spotlight,
  pin); SSRC rewriting so layer switches don't look like new streams to
  the receiver; receiver-signaled constraints (tile size) as allocator
  input.
- **AVOID:** XMPP/Colibri/Jicofo suite gravity; JVM operational weight;
  allocator complexity beyond 3 layers × 9 tiles (theirs handles SVC
  spatial×temporal grids — you don't need that in v1).

### 3.4 Janus Gateway (C) — steal plugin separation, respect the GPL

- **Architecture:** Small C core terminates WebRTC (ICE, DTLS-SRTP,
  JSEP); **plugins** (shared libs) decide what media does: **VideoRoom**
  (pub/sub SFU), **AudioBridge** (MCU audio mixing), Streaming, SIP,
  Record&Play, TextRoom… JSON API over HTTP/WebSocket/RabbitMQ/MQTT.
  Core has no application logic; you build UI + room logic.
- **Layers:** VideoRoom: multistream, simulcast ✅, SVC VP9/AV1 ✅,
  per-room publisher cap (default 3, docs suggest ~6 meeting / 1
  webinar; viewers uncapped), recording, PIN/token access, moderation,
  **RTP forwarding of a publisher to another host** (manual cascade
  building block). No last-N/dynacast policy.
- **License/activity:** **GPL-3.0** (commercial license sold by Meetecho),
  active (1.4.x multistream line, security releases autumn 2026 — keep
  updated if ever deployed). Build-from-source, many native deps, no
  official Docker image.
- **COPY:** the core/plugin split as *internal* module boundaries
  (media core vs room policy vs chat vs recording — separate crates);
  publisher-cap thinking (limit who may publish video, not who may
  watch); AudioBridge lesson in reverse: mixing audio server-side is
  possible but destroys per-speaker control — forward Opus instead.
- **AVOID:** copying code (GPL); C plugin ABI; SIP/RTSP gateway scope;
  its JSON transaction API as your signaling design.

### 3.5 Galène (Go/Pion) — steal smallness

- **Architecture:** Complete videoconference system (server + web client)
  by Juliusz Chroboczek, "easy to deploy, very moderate resources."
  Single static Go binary, groups = rooms defined by JSON files,
  built-in TURN, WHIP support, documented stable client protocol
  (`galene-protocol.md`), JS + Go client libraries. Used in production
  at Université de Paris / Sorbonne for lectures and meetings.
- **Layers:** Simulcast ✅, SVC for VP8/VP9 ✅, VP8/VP9 full / H.264
  partial / AV1 preliminary, NACK loss recovery both directions, PLI
  repair, ICE-failure flow restart, congestion control (loss + REMB),
  dynamic buffer tuning. Honest scaling numbers: ~300 participants/core
  one-to-many, ~20 many-to-many on one core (quadratic), overload =
  frozen video, then recovery.
- **License/activity:** MIT, steady single-author-plus-community pace,
  NLNet-funded; mailing-list-first culture.
- **COPY:** the *scope discipline* — one binary, file-backed config, no
  database, no Redis, built-in TURN option, documented protocol before
  SDKs; quadratic-cost honesty in capacity planning; graceful overload
  behavior (freeze video, keep audio, recover).
- **AVOID:** assuming lecture-shaped load (few publishers) equals
  meeting-shaped load; password-file auth as your final answer.

### 3.6 ion-sfu (Go/Pion) — steal embeddability, note the slowdown

- **Architecture:** "Simple, flexible, high performance" embeddable Go
  SFU engine; call it directly or via gRPC / JSON-RPC signaling examples.
  Pub/sub peer connections (O(n) ports), unified plan, TWCC/REMB/RR-SR
  congestion control, RFC 6464 audio-level indication, data channels.
  Media processing delegated to sibling `ion-avp`.
- **Layers:** Simulcast forwarding with layer switching in `DownTrack`
  (VP8/H.264 parsing); no dynacast/last-N policy in core.
- **Scaling:** the wider Ion project aimed at distributed RTC, but the
  SFU core itself is a single-node engine; development activity has
  slowed versus its peak — treat as a readable reference, not a
  dependency.
- **License/activity:** MIT; quieter in 2025–26.
- **COPY:** engine/signaling separation (core knows nothing of your
  WebSocket protocol); DownTrack as the per-subscriber state machine
  (layer, BWE, PLI throttle) — you'll need exactly this struct;
  audio-level header extension parsing for top-3 audio.
- **AVOID:** pub/sub = two PeerConnections per participant as a default
  (doubles ICE/DTLS; single PC with separate audio/video m-lines gives
  the channel separation Jana wants with half the handshakes — revisit
  only if independent audio/video *connections* are truly needed);
  gRPC signaling for browsers.


---

## 4. Actor-model SFUs (Elixir) — closest to Jana's Erlang instincts

### 4.1 Membrane RTC Engine

- **Architecture:** Elixir library; the Engine is a `Membrane.Pipeline`
  linking **Endpoints** (Membrane.Bins = actor-ish processes). Endpoint
  types: WebRTC (per client), HLS, RTSP, File, custom. Endpoints publish
  tracks and subscribe to others'; control flows as **media events**
  (peerJoined, tracksAdded…) to client libraries and messages to your
  backend logic. An endpoint can be spawned on another BEAM node.
- **Layers:** Simulcast ✅ with h/m/l encodings (original, /2, /4;
  needs ≥1280×720 source for all three), sender can disable encodings,
  **receiver selects encoding** (`selectTrackEncoding`); engine switches
  to highest available if one turns off. Their docs admit selection is
  receiver-preference only — BWE/layout-driven selection was future work.
  No last-N.
- **License/activity:** Apache-2.0 (Software Mansion); engine continued
  under the Fishjam org (0.14–0.22 versions seen); client SDKs JS/
  Android/iOS/React Native.
- **COPY:** Endpoint = "anything that publishes/subscribes" — a peer, a
  recorder, an RTSP camera, and **another edge SFU** are the same shape;
  media-events as a typed control protocol separate from SDP; readiness
  handshake (endpoint inactive until it declares ready) before media
  flows; tee/filter-tee fan-out as explicit pipeline nodes.
- **AVOID:** generic pipeline generality in Rust (you'd rebuild Membrane);
  receiver-only layer selection (your allocator must also respect BWE);
  process-per-element on the packet path — in Rust, actors are for
  *control*, packets stay in the peer/room task.

### 4.2 Fishjam

- **Architecture:** General-purpose media server built on Membrane:
  rooms, peers, and **components** (WebRTC peer, HLS, RTSP, SIP, file,
  recording) composed per room; REST API for state, WebSocket +
  **protobuf** for peer and server-notification channels, webhooks,
  server SDKs (Python/Elixir), client SDKs. Originally Jellyfish,
  rebranded Fishjam May 2024; the open-source server (0.6.x docs) has
  since evolved into a hosted platform product — the GitHub server is
  no longer the actively developed center.
- **Layers:** Inherits Membrane simulcast; room types (conference /
  audio-only / livestream) as first-class config.
- **License/activity:** Apache-2.0 for the OSS server; product activity
  now in cloud/SDKs.
- **COPY:** room-type presets (conference vs audio-only vs webinar =
  different last-N/publisher policies, same engine); protobuf-typed
  signaling with an auth-first message; server notifications/webhooks
  as a designed surface, not logs; component composition for later
  recording/RTSP without touching the SFU core.
- **AVOID:** HLS/RTSP/SIP component zoo in v1; building a dashboard/
  platform before the allocator works; depending on the OSS server
  being maintained like a product.

**Actor verdict:** Membrane/Fishjam validate "room = actor, endpoint =
actor, media events = messages" — which is how the Rust control plane
should feel (tokio tasks + mpsc, Erlang lessons from Kural). The
difference: BEAM can afford a process per element; Rust should keep the
RTP hot path inside the owning peer/room task and use actors only for
membership, policy ticks, and signaling.

---

## 5. Edge / cascading references

### 5.1 Cloudflare Calls + partytracks — the edge ideal

- **Architecture:** Closed SFU as a service; open client. Calls turns
  the Cloudflare network into a "super peer": each participant connects
  via **anycast to the nearest data center**; when someone elsewhere
  pulls that track, datacenters forward it between themselves
  automatically. API is **sessions + tracks** (push/pull), explicitly
  **no rooms** — presence/rooms are yours (Durable Objects in their
  Meet demo; `partytracks` = Observable-based TS client in
  [cloudflare/partykit](https://github.com/cloudflare/partykit) handling
  device changes, network switches, ICE restarts, bulk push/pull).
- **Layers:** Simulcast sendEncodings (high/med/low), SFU forwards the
  appropriate layer; audio-level detection available; stage management
  (limit visible participants) is an app pattern on top.
- **License/activity:** partytracks/PartyServer open source, active;
  SFU itself is proprietary infrastructure you rent.
- **COPY:** **demand-driven pull** — a track crosses an inter-edge link
  only if someone on the far side subscribed, and only at the layer(s)
  actually demanded (this is dynacast extended across nodes); anycast/
  geo placement of the *media* endpoint, not just signaling; no-rooms
  API honesty (room is app state, track routing is SFU state — keep
  those layers separate in your code too); client-side resilience
  (device/network change repair) as a designed feature.
- **AVOID:** trying to replicate anycast BGP or 300-PoP consensus;
  Observable-everything client complexity for a PWA v1; assuming
  cascading is free — every inter-edge hop is latency + a failure mode.

### 5.2 atm0s-media-server (Rust) — closest Rust cascade attempt

- **Architecture:** Rust workspace, decentralized media server; single
  binary with modes (standalone / console / gateway / connector /
  media nodes). WebRTC/WHIP/WHEP/RTPengine-style APIs, token APIs,
  metrics, multi-tenancy; currently in a refactoring era around a
  `sans-io-runtime` (README warns: trust source over older docs).
  Historically built on a custom str0m fork (`atm0s-custom-str0m`) —
  a warning sign about upstream gaps they had to patch.
- **Layers/cascade:** SFU cascading where **each stream is a global
  PubSub channel** (explicitly Cloudflare-like): publish once, edges
  subscribe on demand.
- **License/activity:** MIT, alpha-grade, active but churning
  (commits through Dec 2026).
- **COPY:** stream-as-pubsub-channel as the cascade abstraction;
  gateway/media node split (control vs packet path) as deployment
  modes of one binary; WHIP/WHEP as later ingest/egress, not v1.
- **AVOID:** forking str0m; multi-tenancy/console/SIP/RTMP scope;
  alpha refactoring churn as a foundation — read it, don't depend on it.

### 5.3 videocall-rs (Rust, WebTransport) — the road not taken

- **Architecture:** Full Rust conferencing platform that **drops
  WebRTC**: WebTransport (QUIC/HTTP3) + WebSocket fallback, no ICE/
  STUN/TURN/SDP; relay servers forward via **NATS** (each meeting = a
  NATS subject; relays publish once, subscribed relays fan out);
  pure-Rust VP9 + Opus; browser (WASM/Dioxus), CLI, iOS/Android SDKs;
  beta, "production for non-critical workloads", Firefox unsupported.
- **COPY:** NATS-subject-per-meeting as a cascade bus shape; the
  honesty of their comparison table; pure-Rust codec ambition as a
  later experiment.
- **AVOID:** abandoning browser WebRTC for the Meet-like goal — you lose
  simulcast encoders, TWCC, hardware codecs, and Safari/Firefox parity
  that browsers give free. Interesting Phase-6 reading, not the core.

### Cascade patterns compared (for Phase 5)

| Pattern | Who | Unit that crosses | Demand-driven? |
|---|---|---|---|
| Room pinned to node | LiveKit self-hosted | Nothing (room placed once) | n/a |
| Pipe transport | mediasoup | Producer → router | App wires it |
| Octo relay | Jitsi | Conference media between bridges | Bridge-level |
| RTP forwarder | Janus VideoRoom | One publisher's streams | Manual |
| Track pull | Cloudflare Calls | One track, needed layer only | **Yes** |
| PubSub channel | atm0s / videocall-rs (NATS) | One stream | **Yes** |

For Jana: single node first; design the cascade interface as
**pull-based, per-track, per-layer** (Cloudflare/atm0s shape) even if
Phase 5 only ever runs two edges on one LAN.

---

## 6. Synthesis — what to build (str0m + tokio)

### 6.1 Task/actor layout

```
                 ┌──────────── control plane (actors, slow) ───────────┐
  WSS signaling ─┤ RoomActor: membership, policy tick 4×/s, allocator  │
  (axum)         │   → publishes ForwardingPlan (watch/ArcSwap)        │
                 └──────────────┬──────────────────────────────────────┘
                                │ plan snapshots (lock-free read)
  UDP socket ──demux──► PeerTask per participant (owns one str0m Rtc)
  (one socket,          mutate→drain loop; audio queue > screen > video
   ufrag/4-tuple)       forwards per plan; PLI/NACK/TWCC via str0m
```

- **RoomActor** (one tokio task per room): membership, mute/pin/spotlight,
  active-speaker ranking, allocator. Runs on events + a 250 ms tick.
  Never touches RTP. This is the Erlang/Membrane lesson, safely scoped.
- **PeerTask** (one per participant): owns the `Rtc`, runs str0m's
  mutate→drain contract, reads the current `ForwardingPlan` snapshot.
  Media forwarding happens here — no channel hop per packet beyond the
  demux. (Alternative: shard whole rooms onto worker threads like
  mediasoup workers / str0m's chat example if tokio task count or
  cache locality ever matters; keep the plan-snapshot interface so the
  move is mechanical.)
- **Separate channels, concretely:** audio, camera-video, screen are
  separate m-lines/producers with separate consumer state. PeerTask
  drains in strict priority: audio first (small, deadline ~20–40 ms,
  drop if late rather than queue), screen second, camera last
  (drop-oldest under pressure; a dropped video packet costs a NACK,
  a delayed audio packet costs intelligibility). Separate byte budgets
  and metrics per channel; audio gets a protected floor, video spends
  what's left (Jitsi allocator + LiveKit adaptive stream, simplified).

### 6.2 Allocator (the heart; pure function, unit-tested)

Inputs per receiver: BWE estimate (TWCC via str0m), tile sizes /
visibility, pin/spotlight, last-N=9. Inputs per sender: speech rank,
published layers (180/360/720), screen on/off.

1. **Prioritize** (Jitsi): on-stage/spotlight > pinned > recent speakers
   (speech history with hangover, not instant level) > others.
   Screen share always prioritized, outside last-N counting.
2. **Apply last-N:** top 9 video sources forwarded; rest paused
   (consumer paused, not unsubscribed — no renegotiation).
3. **Fit layers:** start everyone at 180p; upgrade by priority while
   Σ layer bitrates ≤ BWE × ~0.85; cap by tile size (thumbnail never
   gets 720p — LiveKit adaptive stream). Hysteresis: upgrade only after
   BWE holds above threshold ~1–2 s; downgrade immediately. Switch
   layers only on a keyframe of the new layer; PLI the publisher on
   switch, throttled (≤1 PLI/s/source, coalesced across receivers).
4. **Dynacast:** refcount demand per (sender, layer) across receivers
   (later: across edges). Zero demand for >5 s ⇒ signal publisher to
   pause that encoding; new demand ⇒ resume + PLI. Never pause 180p
   while the sender is in anyone's last-N (instant fallback layer).
5. **Top-3 audio:** rank by smoothed RFC 6464 audio level; forward
   top 3 (+ anyone pinned/spotlighted). Hangover ~1–2 s so sentences
   aren't clipped; a newly-loud speaker preempts the quietest of the 3.
   (Audio is cheap — if top-3 ever feels wrong, forwarding all audio
   is a one-line policy change; the channel separation makes it safe.)

### 6.3 Signaling / negotiation rules

- One PeerConnection per participant; pre-allocate m-lines or accept
  renegotiation only on publish/unpublish, **never on layer switch,
  last-N change, or pause** (those are SFU-internal). SDP size is the
  tax (webrtc-rs/sfu and str0m examples both feel this) — cap
  participants per room in v1 instead of solving it.
- Typed protobuf/JSON media-events (Fishjam/Membrane shape) over WSS,
  separate from SDP blobs: join, publish, subscribe-state, pin,
  speaking, layer-demand. JWT room token (LiveKit shape), lobby later.
- ICE-lite server side, one UDP port (str0m chat / webrtc-rs sfu
  pattern), coturn sidecar for TURN; host candidates first on LAN.

### 6.4 Explicit avoid-list (scope armor)

- No MCU/transcoding/recording/SIP/HLS/RTSP/WHIP in v1 (Janus/Fishjam
  scope); no SVC until simulcast allocator is boring (VP9 SVC is a
  Phase-4 experiment — dynacast can't pause SVC layers anyway).
- No Redis/cluster/anycast until 2-edge cascade is the actual lesson
  (LiveKit platform gravity); no XMPP (Jitsi), no C++ worker
  (mediasoup), no GPL code (Janus), no str0m fork (atm0s warning),
  no WebTransport rewrite (videocall-rs), no second PeerConnection
  per participant by default (ion pub/sub).
- No per-packet allocation / channel hop / lock on the forwarding path;
  no unbounded queues anywhere (audio drop-late, video drop-oldest).

### 6.5 Reading order

1. str0m `chat` example + README run-loop contract — the engine.
2. webrtc-rs/sfu README — room/client/forward-table/reconcile shape.
3. Jitsi `doc/allocation.md` — allocator phases.
4. LiveKit dynacast/adaptive-stream docs — demand loop.
5. mediasoup docs (router/producer/consumer, pipe transports,
   scalability) — object model + cascade primitive.
6. Galène protocol doc — small complete system, honest limits.
7. Cloudflare Calls announcement + partytracks README — edge ideal.
8. Membrane engine docs — actor/endpoint/media-event vocabulary.
9. atm0s + videocall-rs READMEs — Rust cascade experiments (skim).

---

## 7. Sources

- str0m: https://github.com/algesten/str0m · docs: https://docs.rs/str0m/0.24.1/str0m/
- webrtc-rs: https://github.com/webrtc-rs/webrtc · https://github.com/webrtc-rs/rtc · https://github.com/webrtc-rs/sfu/
- LiveKit: https://github.com/livekit/livekit · dynacast: https://docs.livekit.io/transport/media/advanced/
- mediasoup: https://github.com/versatica/mediasoup
- Janus: https://github.com/meetecho/janus-gateway
- Galène: https://github.com/jech/galene · https://galene.org/
- ion-sfu: https://github.com/ionorg/ion-sfu
- Jitsi Videobridge: https://github.com/jitsi/jitsi-videobridge · allocation: https://github.com/jitsi/jitsi-videobridge/blob/master/doc/allocation.md
- Membrane RTC Engine: `jellyfish-dev/membrane_rtc_engine` · simulcast doc: https://membrane-rtc-engine.hexdocs.pm/0.5.0/simulcast.html
- Fishjam: https://github.com/fishjam-dev/fishjam · org: https://github.com/orgs/fishjam-dev/repositories
- Cloudflare Calls: https://blog.cloudflare.com/announcing-cloudflare-calls · partytracks in https://github.com/cloudflare/partykit
- atm0s: https://github.com/8xff/atm0s-media-server
- videocall-rs: https://github.com/security-union/videocall-rs
