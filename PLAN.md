# Meet-like Learning Project — Plan (2026-12-20)
Learning only, not publishing. Based on Jana's decodings at
blog.blacklovertech.vercel.app

## What Jana already decoded
- Google Meet (2026-02-28): SFU not MCU/mesh (1 upload per user,
  server forwards RTP, no transcode), simulcast 360/720/1080 +
  ABR layer selection, spotlight = SFU stops forwarding others,
  ICE host/STUN/TURN (UDP 3478, 19302-19309), SDP offer/answer
  over WebSocket signaling, DTLS-SRTP mandatory, VP9 primary /
  AV1 rolling / Opus audio / H.264 fallback, client-side WASM ML
  (blur/noise) to avoid server round-trip, getStats + RTCP
  REMB/TWCC feedback loop, graceful degradation ladder
  (resolution -> fps -> audio bitrate), meeting codes + lobby.
- Cloudflare edge: anycast/BGP nearest PoP, stateless edge,
  local-first cache, config propagation, data vs control plane,
  latency = distance (move compute closer).
- Go at Cloudflare: goroutines/channels/single binary; Rust won
  where GC hurts (BoringTun, Pingora) — packet paths.
- Latency Frontier: fiber 5ms/1000km one-way, bufferbloat,
  never buffer >50ms drain, distance is destiny.
- Systems Eng: decision logs, separate planes, observability,
  start with data model.
- Namma Push (Rust): tonic gRPC, QUIC, priority queues, DLQ,
  one Rust core all platforms, WASM web SDK.

## Language: Rust (justified)
SFU = packet forwarding hot path: no GC pauses, zero-copy RTP,
memory safety on untrusted UDP. Matches BoringTun/Pingora lesson
and Jana's Namma Push Rust direction. Ecosystem: str0m (pure
Rust WebRTC, sans-IO — best for learning), webrtc-rs (full
stack), tokio, axum (signaling), coturn for TURN initially.
Alternative Go (Pion) is easier/faster to build but Jana wants
new-language learning + Rust core reuse (WASM client later).

## Architecture (minimal)
Browser PWA (getUserMedia, RTCPeerConnection, WASM later)
  |  WSS signaling (SDP/ICE, room join, mute, chat)
  v
Rust server: axum signaling + room registry (in-memory)
  |  str0m SFU core: per-participant PeerConnection,
  |  forward RTP, simulcast layer select, TWCC feedback
  v
coturn (STUN/TURN) sidecar; Prometheus /metrics
Single node first (4-8 vCPU lesson from Kural/Zerodha).

## Phases
0. P2P 1-1 in browser + Rust signaling only (learn SDP/ICE/DTLS)
1. SFU audio-only group (Opus forwarding, active speaker)
2. Video VP8/VP9 forwarding + simulcast layer switching
3. Screen share, mute/lobby/meeting codes, text chat (datachannel)
4. Stats dashboard (getStats, RTT/jitter/loss), ABR ladder,
   spotlight mode, TURN deployment, recording (later, optional)
5. Edge lesson: 2-node SFU cascade / region pick (Cloudflare
   anycast idea, simplified) — only if still fun.

## First build
Phase 0+1 skeleton: cargo workspace, axum WSS signaling,
room codes, str0m audio SFU, plain HTML/JS client.
Success: 3 browsers, one room, audio <300ms LAN.

## Separate audio / video channels (Jana, 2026-12-20)
Audio and video are independent tracks/channels end to end:
- Separate m-lines, SSRCs, RTP streams; separate SFU forwarding
  tables and priority queues (audio always first).
- Audio: Opus, always forwarded to all (cheap), active-speaker
  detection from audio levels, mute = stop track.
- Video: simulcast layers, last-N forwarding, can drop entirely
  under congestion while audio continues (graceful degradation).
- Screen share: third separate channel, priority above camera.
- Independent subscribe/unsubscribe: audio-only mode, video-off
  joining, per-track bandwidth budgets and metrics.
- Separate congestion control budgets: audio protected floor,
  video uses remaining bandwidth.

## Edge nodes instead of one central server (Jana, 2026-12-20)
- User connects to nearest edge SFU (anycast/DNS geo-routing,
  Cloudflare lesson from Jana's decoding).
- Edge SFUs cascade: exchange ONE copy of each needed stream
  between regions, fan out locally (Zoom Meeting Zones pattern).
- Central control plane only: signaling, room registry, allocator
  picks edge by region+load (Discord/Meet pattern). Media never
  hairpins through center.
- Same-region room = zero inter-edge traffic. Cross-region room
  pays one stream copy per edge pair, not per user.
- Cost: cascade protocol, layer-demand propagation across edges
  (dynacast across nodes), failure = reassign room (Discord).
- Plan: single node first, design interfaces edge-ready
  (allocator + cascade hooks), 2-edge cascade as Phase 5.

## Three separate stream channels, own adaptation (Jana 2026-12-20)
Learn methods from Meet/Zoom/Discord/LiveKit/mediasoup, adapt own:
1. AUDIO channel: Opus, silence suppression, top-3 forwarding,
   protected bandwidth floor, lowest latency, FEC priority.
2. VIDEO channel: simulcast 180/360/720, last-N, dynacast,
   adaptive by tile size, droppable under congestion.
3. SCREEN channel: separate track, high-res low-fps, priority
   above camera, content hints (text vs motion), own layer set.
Each: own SSRCs, forwarding table, priority queue, bandwidth
budget, congestion response, metrics, subscribe/unsubscribe.
Adaptation goal: not copy one product - combine Zoom SVC idea,
Discord silence/disposable SFU, LiveKit dynacast, Meet allocator,
edge cascade; measure and improve own way.
