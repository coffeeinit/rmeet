# Network-chaos test — good / slow / internet-cut users (2026-12-20)

Scenario Jana asked for: in one meeting, some users have good
internet, some are slow, some lose internet mid-call. Tested at the
signaling + policy level; real UDP media under loss/jitter is NOT
testable in the build VM (sandbox blocks UDP) — see honesty box.

## How to run

```bash
cargo test    # sfu-core policy chaos tests (below)
MEET_NO_TURN=1 MEET_WS_PING_SECS=1 MEET_WS_TIMEOUT_SECS=3 ./run.sh
python3 tools/netchaos_test.py http://127.0.0.1:3000
```

(Short ping/timeout only so the half-open phase finishes in seconds;
production defaults are ping 20s / timeout 45s.)

## Signaling chaos (`tools/netchaos_test.py`, release build, PASS 15.4s)

One room, host + up to 21 participants, exact presence-set asserted
after every phase (names, not just counts — no ghosts):

| Phase | What happens | Result |
|---|---|---|
| A | 20 guests knock, host accept-all | presence = 21 exact |
| B | 5 abrupt cuts (TCP RST, no close frame) + 3 graceful leaves | presence 13 exact, chat still flows |
| C | 6 knock + chat while 2 more cut | all admitted, presence 17 exact, churn chat delivered |
| D | waiting guest cuts before host decides | decide_all admits 2/3, waiting count 0, no ghost |
| E | duplicate `hello` from member + host | ignored: no knock, presence unchanged |
| F | admitted guest cut, reconnects with resume token | auto-accepted, no second knock, token rotated, old token only knocks (rejected) |
| G | host reconnects on new socket, then old socket dies; later host cuts entirely | knocks reach new host; room + chat survive host absence; host rejoins |
| H | slow user (50ms/frame processing) + 150-frame broadcast flood | room chat probe 100ms, slow user stays member, presence/room counts agree |
| I | half-open ghost (socket open, total silence, never pongs) | reaped in 3.6s at test timeout (prod: ~45–65s), presence exact |
| J | everyone cuts at once | presence converges to host only, room deletes, server healthy |

Regression after fixes: `cargo test` 29/29 (25 sfu-core + 4
security), `test_host_record_waiting.py` PASS, Vue build ok
(JS 107.5 KB / 40.6 KB gzip).

## Policy chaos (sfu-core Rust tests, +5 new)

- **Degradation ladder good→slow→very weak→cut→recovery:** 4000
  kbps full plan (speaker High + screen High); 600 kbps VideoLow
  (camera Low only); 200 kbps VideoOff (audio only); 90 kbps
  ScreenReduced floor (top-3 audio + Low screen, no video, audio
  forwarded past budget — protected). Recovery to 4000 restores the
  exact original plan (stateless per tick, no sticky degradation).
  Documented tradeoff: at 1500 kbps the High screen (1200) fits and
  leaves Low camera; at 900 the screen drops and camera rises to
  Mid — screen priority by design, total plan cost still falls.
- **Mixed room, same tick:** good/slow/weak viewers get High/Low/
  no video respectively, all keep top-3 audio; dynacast demand is
  the union, so the weak viewer doesn't pause layers others need.
- **Pacer burst:** 500 queued video frames at 100 kbps — audio
  jumps the queue and passes with zero tokens; video is token-gated
  (<50 frames released at once, no burst dump onto a weak link);
  video older than 100ms is dropped stale, never delivered late
  (no freeze-frame catch-up).
- **Dedup loss/duplicate/reorder sim:** 10,000 seqs, ~10% loss,
  ~10% duplicated, shuffled in 32-packet windows, checked against a
  HashSet oracle packet-by-packet: exactly first copies forwarded,
  all duplicates dropped, zero false drops; pre-window retransmit
  dropped; fresh seq after gap forwards (recovery).
- **PLI storm:** 100 simultaneous PLIs for one source+layer → 1
  allowed, 99 suppressed per 500ms; other source/layer independent.

## Bugs found by this pass and fixed

1. **Half-open ghost (main one):** no WebSocket ping/timeout — an
   internet cut with no FIN/RST left a ghost participant in
   presence until TCP gave up (hours). Server now pings every
   `MEET_WS_PING_SECS` (20) and drops connections silent for
   `MEET_WS_TIMEOUT_SECS` (45). Related: any non-Text frame
   (Ping/Pong/Binary) used to break the connection — now counted as
   liveness, client pings answered.
2. **No client reconnect:** Vue client showed "reload to rejoin".
   Now exponential backoff 1s→15s + jitter, banner "reconnecting
   automatically", terminal states (rejected/removed/locked/
   room-closed/leave) never reconnect-loop.
3. **Guest had to knock again after a cut:** admitted guests now
   get a resume token (stored in sessionStorage, rotated on each
   resume, revoked when host removes them, dies with the room);
   reconnect auto-joins without bothering the host. Lock does not
   block resume (already admitted once); participant cap does.
4. **Host reconnect race:** old host socket's late cleanup cleared
   `host_tx`, killing knock delivery to the already-reconnected
   host and stopping the recording indicator. Cleanup now only
   clears host state if it is still the current host connection.
5. **Duplicate hello:** a member re-sending `hello` was re-added
   as a waiting guest (ghost in knock queue). One successful hello
   per connection now; retries after an error still allowed.
6. **Weak-network toggle could silently no-op** if the data channel
   wasn't open yet; state + weak budget now resent on channel open.
   One ICE-restart attempt on ICE failure (renegotiation rides the
   data channel, so it helps on network switch, not hard cut).

## Honesty box — not proven here

- Real UDP/RTP behaviour under loss, jitter, reordering, NAT
  rebinding, TURN relay failover: sandbox blocks UDP. The dedup/
  pacer/PLI/ladder tests are policy-level simulations of the
  decisions, not wire measurements. Verify on a real network:
  two browsers + `sfu_test_client`, throttle with browser devtools
  or `tc netem`, toggle Wi-Fi mid-call.
- Media peer recovery after a hard cut: signaling reconnects and
  resumes automatically, but the WebRTC peer itself is not rebuilt
  automatically (ICE restart attempt only) — a hard media cut may
  still need reload/rejoin for audio/video. Chat/presence recover
  on their own.
- Slow-user phase is slow *processing* (delayed reads/pongs at the
  app layer), not a shaped slow link; a client whose pong backlog
  exceeds the timeout is dropped cleanly (observed during test
  development) and can resume.
