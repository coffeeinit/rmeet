# Audit vs Google Meet — one-server simple edition

Goal (Jana): ONE server, simpler app. One binary, one command
(`./run.sh` or `cargo run --release --bin meet-server`) serves the
Vue app, signaling, SFU media, STUN config, and TURN (auto-launched
coturn when present). Optional self-signed HTTPS for phone camera
without a tunnel (`MEET_HTTPS=1`).

## Already had
Create link / join by code, lobby preview, host admit/reject,
rooms list + delete, only-created-rooms joinable, grid + active
speaker, separate audio/video/screen channels, simulcast
low->high, last-N/top-3/dynacast, audio-protected degradation,
chat, people list, screen share, weak-network test, stats,
STUN default + TURN config, auto LAN IP, metrics.

## Added in this pass
- Raise hand (presence + indicator)
- Emoji reactions (floating)
- Host: mute all, lock room, remove participant
- Captions (browser SpeechRecognition, client-side, toggle CC)
- Recording (MediaRecorder, downloads .webm locally)
- People panel with mic/cam/hand/host state
- Copy-link feedback toast
- Fullscreen, picture-in-picture (where browser supports)
- Keyboard shortcuts: m mic, e camera, h hand, c captions, f fullscreen
- Settings: camera / mic / speaker selection
- One-command run.sh; coturn auto-launch when installed;
  optional self-signed HTTPS (MEET_HTTPS=1, accept browser warning)

## Deliberately skipped (why)
- Accounts / Google sign-in / calendar scheduling: needs identity
  provider + storage; link+host-admit covers the simple use.
- Breakout rooms, whiteboard, polls, Q&A: extra state machines;
  not needed for a light learning Meet.
- Server-side recording / cloud recording: storage + transcoding
  cost; client-side download covers it.
- Noise cancellation / background blur (WASM ML): heavy client
  payload; browser echo/noise suppression already on.
- Phone dial-in (PSTN), live streaming: carrier/broadcast infra,
  out of scope for one small server. (1024-participant webinar
  mode is now in: tiered allocator + coalesced signaling,
  CAPACITY.md; media CPU at that scale still needs a load test.)
- Multi-node edge cascade transport: hooks exist; one server is
  the point of this edition. TURN on a public VPS still advised
  for strict NAT / hotspot isolation.

## Final upgrade pass
- 10 meetings max, 1024 participants/room: webinar allocator
  tiers (<=100 full, 101-500 cap 360p, >500 speaker/screen/audio
  at 180p), coalesced presence + batched knock/chat fan-out,
  people search/count UX (CAPACITY.md, tools/sim_1024.py;
  tools/sim_100.py kept for the 100 cap).
- Security: host-token delete, rate limits, headers/CSP, prod-mode
  secret checks, bounded channels (SELF_HOSTING.md).
- UX/a11y polish desktop+mobile; Rust clippy-clean.


## Host / waiting / recording pass
- Host auto-join verified end-to-end (tools/test_host_record_waiting.py):
  creator accepted immediately, no knock; host token persisted in
  localStorage so own link in a new tab stays host; stale host
  flag reset when entering a room this browser did not create.
- Waiting queue: single count toast/badge -> People panel
  "Waiting to join" (per-person Accept/Reject, Allow all /
  Reject all via one decide_all WS message). Tested with 10
  simultaneous knocks, accept-all and reject-all.
- Recording: host-only button, client-side MediaRecorder
  (composite video + mixed audio) -> .webm download, REC
  indicator broadcast to all (presence + recording message),
  guest start/stop ignored, clears on host leave. Server-side
  recording skipped deliberately (storage/transcoding/policy).
- Security re-audit: 128-bit OS-entropy tokens, constant-time
  compare, host-only decide/decide_all/record/mute-all/lock/
  remove/delete, per-IP + per-connection rate limits (tighter
  chat/reaction/caption budgets), CSP + security headers,
  MEET_PROD=1 refuses dev TURN password (verified exit 2),
  input caps/allowlist, bounded Arc-shared signaling channels.
  Known: host token in localStorage (convenience vs XSS —
  strict same-origin CSP mitigates; per-room token, not account).
