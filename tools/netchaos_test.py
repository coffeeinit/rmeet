#!/usr/bin/env python3
"""Network-chaos signaling test: good / slow / internet-cut users.

Mixed room where some users are fine, some are slow, some lose
internet mid-call (abrupt RST, graceful close, half-open silence),
others knock and chat during the churn. Asserts presence always
converges to exactly the live set (no ghosts), the room survives
host disconnect/reconnect, admitted guests resume without knocking
again, and a slow reader never blocks the room.

Stdlib only. Needs a FRESH server; for the half-open phase start it
with short ping/timeout so the test does not wait 45s:

  MEET_NO_TURN=1 MEET_WS_PING_SECS=1 MEET_WS_TIMEOUT_SECS=3 ./run.sh
  python3 tools/netchaos_test.py http://127.0.0.1:3000

What it does NOT prove: real UDP media under loss/jitter (sandbox
blocks UDP; policy-level loss sim is in sfu-core Rust tests).
"""
import base64, importlib.util, json, os, socket, struct, sys
import threading, time

spec = importlib.util.spec_from_file_location("sim", "tools/sim_1024.py")
sim = importlib.util.module_from_spec(spec); spec.loader.exec_module(sim)
http, HOSTPORT = sim.http, sim.HOSTPORT
HOST, PORT = HOSTPORT.split(":")[0], int(HOSTPORT.split(":")[1])


class ChaosWS:
    """WS client with chaos knobs: kill() = RST, pause() = half-open
    (stops reading, never pongs), slow_delay = slow frame processing."""

    def __init__(self, name):
        self.name = name
        self.sock = socket.create_connection((HOST, PORT), timeout=10)
        self.sock.settimeout(0.25)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((
            f"GET /signal HTTP/1.1\r\nHost: {HOSTPORT}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        ).encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("handshake closed")
            buf += chunk
        head, self.buf = buf.split(b"\r\n\r\n", 1)
        assert b" 101" in head.split(b"\r\n")[0], head[:200]
        self.lock = threading.Lock()
        self.inbox = []
        self.cond = threading.Condition()
        self.alive = True
        self.paused = False
        self.slow_delay = 0.0
        threading.Thread(target=self._reader, daemon=True).start()

    def _read_exact(self, n):
        while len(self.buf) < n:
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                if not self.alive:
                    raise ConnectionError("dead")
                continue
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _reader(self):
        try:
            while self.alive:
                while self.paused and self.alive:
                    time.sleep(0.05)  # half-open: socket unread, no pong
                b0, b1 = self._read_exact(2)
                opcode, masked = b0 & 0x0F, b1 & 0x80
                length = b1 & 0x7F
                if length == 126:
                    length = struct.unpack(">H", self._read_exact(2))[0]
                elif length == 127:
                    length = struct.unpack(">Q", self._read_exact(8))[0]
                mask = self._read_exact(4) if masked else b""
                payload = bytearray(self._read_exact(length)) if length else bytearray()
                if masked:
                    for i in range(length):
                        payload[i] ^= mask[i % 4]
                if self.slow_delay:
                    time.sleep(self.slow_delay)  # slow user processing
                if opcode == 9:
                    self._send_frame(0xA, bytes(payload))
                elif opcode == 8:
                    break
                elif opcode == 1:
                    with self.cond:
                        self.inbox.append(json.loads(payload))
                        self.cond.notify_all()
        except (ConnectionError, OSError, ValueError):
            pass
        self.alive = False
        with self.cond:
            self.cond.notify_all()

    def _send_frame(self, opcode, payload):
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        n = len(payload)
        if n < 126:
            head = struct.pack(">BB", 0x80 | opcode, 0x80 | n)
        elif n < 65536:
            head = struct.pack(">BBH", 0x80 | opcode, 0x80 | 126, n)
        else:
            head = struct.pack(">BBQ", 0x80 | opcode, 0x80 | 127, n)
        with self.lock:
            self.sock.sendall(head + mask + masked)

    def send(self, obj):
        self._send_frame(0x1, json.dumps(obj).encode())

    def hello(self, code, role="guest", token=""):
        self.send({"type": "hello", "room": code, "name": self.name,
                   "role": role, "token": token})

    def wait_for(self, pred, timeout=15):
        deadline = time.time() + timeout
        seen = 0
        with self.cond:
            while True:
                while seen < len(self.inbox):
                    msg = self.inbox[seen]; seen += 1
                    if pred(msg):
                        return msg
                left = deadline - time.time()
                if left <= 0:
                    return None
                self.cond.wait(left)

    def latest_presence(self):
        with self.cond:
            for m in reversed(self.inbox):
                if m["type"] == "presence":
                    return m
        return None

    def wait_presence_names(self, want, timeout=20):
        """Wait until latest presence names == want set exactly."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            p = self.latest_presence()
            if p and {x["name"] for x in p["participants"]} == want \
                    and p["count"] == len(want):
                return p
            time.sleep(0.05)
        p = self.latest_presence()
        got = {x["name"] for x in p["participants"]} if p else set()
        raise AssertionError(
            f"{self.name} presence != live set\n want {sorted(want)}\n got  {sorted(got)}")

    def chat_texts(self):
        with self.cond:
            out = []
            for m in self.inbox:
                if m["type"] == "chat":
                    out.append(m["text"])
                elif m["type"] == "chat_batch":
                    out += [x["text"] for x in m.get("messages", [])]
            return out

    def wait_chat(self, text, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if text in self.chat_texts():
                return True
            time.sleep(0.05)
        return False

    def kill(self):
        """Internet cut: RST, no close frame."""
        self.alive = False
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                 struct.pack("ii", 1, 0))
            self.sock.close()
        except OSError:
            pass

    def close(self):
        self.alive = False
        try:
            self._send_frame(0x8, b"")
            self.sock.close()
        except OSError:
            pass


def join_guests(code, host, names):
    guests = []
    for n in names:
        ws = ChaosWS(n); ws.hello(code); guests.append(ws)
    time.sleep(0.4)  # knocks batch (100ms flusher)
    host.send({"type": "decide_all", "accept": True})
    accepted = {}
    for ws in guests:
        m = ws.wait_for(lambda m: m["type"] == "accepted", 15)
        assert m, f"{ws.name} not accepted"
        accepted[ws.name] = m
    return guests, accepted


def main():
    t0 = time.time()
    status, rooms = http("GET", "/rooms")
    assert status == 200 and not rooms, f"needs fresh server, rooms={rooms}"
    status, room = http("POST", "/rooms", {}); assert status == 200, room
    code, tok = room["code"], room["host_token"]
    host = ChaosWS("Host"); host.hello(code, "host", tok)
    assert host.wait_for(lambda m: m["type"] == "accepted"), "host not accepted"
    live = {"Host"}

    # A: 20 good guests join
    names = [f"G{i}" for i in range(20)]
    guests, accepted = join_guests(code, host, names)
    live |= set(names)
    host.wait_presence_names(live)
    print(f"  A mixed join ok (21 in room) {time.time()-t0:.1f}s")
    by_name = {g.name: g for g in guests}

    # B: internet cut for 5 (RST), graceful leave for 3
    for n in names[:5]:
        by_name[n].kill(); live.discard(n)
    for n in names[5:8]:
        by_name[n].close(); live.discard(n)
    host.wait_presence_names(live)
    by_name["G19"].send({"type": "chat", "text": "still here after cuts"})
    assert host.wait_chat("still here after cuts"), "chat after cuts lost"
    print(f"  B abrupt cut x5 + graceful x3: presence={len(live)}, no ghosts, chat ok")

    # C: knock + chat during churn (2 more cut while 6 knock)
    new_names = [f"N{i}" for i in range(6)]
    newcomers = []
    for n in new_names:
        ws = ChaosWS(n); ws.hello(code); newcomers.append(ws)
    by_name["G8"].kill(); by_name["G9"].kill()
    live -= {"G8", "G9"}
    by_name["G18"].send({"type": "chat", "text": "chat during churn"})
    time.sleep(0.4)
    host.send({"type": "decide_all", "accept": True})
    for ws in newcomers:
        m = ws.wait_for(lambda m: m["type"] == "accepted", 15)
        assert m, f"{ws.name} not accepted during churn"
        accepted[ws.name] = m; by_name[ws.name] = ws
    live |= set(new_names)
    host.wait_presence_names(live)
    assert host.wait_chat("chat during churn"), "churn chat lost"
    print(f"  C knock/chat during churn ok (presence={len(live)})")

    # D: waiting guest cuts before host decides -> no ghost admission
    waiters = []
    for n in ["W0", "W1", "W2"]:
        ws = ChaosWS(n); ws.hello(code); waiters.append(ws)
    time.sleep(0.4)
    waiters[0].kill()
    time.sleep(0.4)
    host.send({"type": "decide_all", "accept": True})
    for ws in waiters[1:]:
        m = ws.wait_for(lambda m: m["type"] == "accepted", 15)
        assert m, f"{ws.name} not accepted"
        accepted[ws.name] = m; by_name[ws.name] = ws; live.add(ws.name)
    p = host.wait_presence_names(live)
    assert p["guests"] == 0, f"ghost waiter remains: guests={p['guests']}"
    print("  D waiting-guest cut: decide_all admitted 2/3, no ghost waiter")

    # E: duplicate hello on live connections changes nothing
    before = len(host.inbox)
    by_name["G19"].hello(code)               # member re-hello as guest
    host.hello(code, "host", tok)            # host re-hello
    time.sleep(0.8)
    host.wait_presence_names(live)
    knocks = [m for m in host.inbox[before:] if m["type"] in ("knock", "knock_batch")]
    assert not knocks, f"duplicate hello produced knock: {knocks}"
    print("  E duplicate hello ignored (no knock, presence unchanged)")

    # F: admitted guest cut -> resume without knock; token rotates
    resume_tok = accepted["G19"].get("resume_token")
    assert resume_tok, "accepted carried no resume_token"
    by_name["G19"].kill(); live.discard("G19")
    host.wait_presence_names(live)
    before = len(host.inbox)
    g19 = ChaosWS("G19"); g19.hello(code, "guest", resume_tok)
    m = g19.wait_for(lambda m: m["type"] == "accepted", 10)
    assert m and m.get("resumed"), f"resume not accepted: {m}"
    assert m["resume_token"] != resume_tok, "resume token not rotated"
    time.sleep(0.5)
    knocks = [x for x in host.inbox[before:] if x["type"] in ("knock", "knock_batch")]
    assert not knocks, "resumed guest knocked again"
    by_name["G19"] = g19; live.add("G19")
    host.wait_presence_names(live)
    # old (rotated-out) token must NOT auto-admit: it knocks, host rejects
    impostor = ChaosWS("G19-old"); impostor.hello(code, "guest", resume_tok)
    time.sleep(0.5)
    assert not impostor.wait_for(lambda m: m["type"] == "accepted", 1), \
        "rotated-out resume token auto-admitted"
    host.send({"type": "decide_all", "accept": False})
    assert impostor.wait_for(lambda m: m["type"] == "rejected", 10)
    impostor.close()
    print("  F guest resume ok (no knock, token rotated, old token rejected)")

    # G: host reconnect race + host cut, room survives
    host2 = ChaosWS("Host"); host2.hello(code, "host", tok)
    assert host2.wait_for(lambda m: m["type"] == "accepted", 10)
    host.kill()  # old host socket dies AFTER new host connected
    time.sleep(0.6)
    late = ChaosWS("Late"); late.hello(code)
    time.sleep(0.5)
    host2.send({"type": "decide_all", "accept": True})
    m = late.wait_for(lambda m: m["type"] == "accepted", 10)
    assert m, "knock did not reach reconnected host (host_tx race)"
    accepted["Late"] = m; by_name["Late"] = late; live.add("Late")
    host2.wait_presence_names(live)
    host = host2
    print("  G host reconnect race ok (knocks reach new host)")
    host.kill(); live.discard("Host")
    time.sleep(0.6)
    by_name["G17"].send({"type": "chat", "text": "host gone, room alive"})
    assert by_name["G16"].wait_chat("host gone, room alive"), \
        "room died with host disconnect"
    host = ChaosWS("Host"); host.hello(code, "host", tok)
    assert host.wait_for(lambda m: m["type"] == "accepted", 10)
    live.add("Host")
    host.wait_presence_names(live)
    print("  G host cut: room survived, chat flowed, host rejoined")

    # H: slow user (50ms/frame processing) under broadcast flood
    slow = ChaosWS("Slow"); slow.hello(code)
    time.sleep(0.4)
    host.send({"type": "decide_all", "accept": True})
    assert slow.wait_for(lambda m: m["type"] == "accepted", 10)
    by_name["Slow"] = slow; live.add("Slow")
    host.wait_presence_names(live)
    slow.slow_delay = 0.05
    flooder = by_name["G16"]
    for i in range(150):  # hand toggles broadcast to everyone
        flooder.send({"type": "hand", "up": i % 2 == 0})
    t_chat = time.time()
    by_name["G15"].send({"type": "chat", "text": "latency probe"})
    assert host.wait_chat("latency probe", 5), "slow user blocked room chat"
    probe_ms = (time.time() - t_chat) * 1000
    assert probe_ms < 2000, f"chat latency {probe_ms:.0f}ms under slow-user flood"
    time.sleep(2)
    status, info = http("GET", f"/rooms/{code}")
    p = host.latest_presence()
    assert info["participants"] == p["count"], \
        f"presence/room count disagree: {info['participants']} vs {p['count']}"
    slow_state = "still member" if "Slow" in {x["name"] for x in p["participants"]} \
        else "cleanly dropped"
    if slow_state == "still member":
        host.wait_presence_names(live)
    else:
        live.discard("Slow"); host.wait_presence_names(live)
    print(f"  H slow user: chat probe {probe_ms:.0f}ms during 150-frame flood, "
          f"slow user {slow_state}, counts consistent")
    slow.slow_delay = 0.0  # back to good network for later phases
    time.sleep(1)

    # I: half-open ghost (socket open, total silence) must be reaped
    ghost = ChaosWS("Ghost"); ghost.hello(code)
    time.sleep(0.4)
    host.send({"type": "decide_all", "accept": True})
    assert ghost.wait_for(lambda m: m["type"] == "accepted", 10)
    live.add("Ghost"); host.wait_presence_names(live)
    ghost.paused = True  # internet cut, no FIN/RST, never pongs
    t_ghost = time.time()
    live.discard("Ghost")
    try:
        host.wait_presence_names(live, timeout=25)
    except AssertionError:
        raise AssertionError(
            "half-open ghost not reaped in 25s — start server with "
            "MEET_WS_PING_SECS=1 MEET_WS_TIMEOUT_SECS=3 for this test "
            "(production default reaps in ~45-65s)")
    print(f"  I half-open ghost reaped in {time.time()-t_ghost:.1f}s "
          f"(ping/timeout), presence={len(live)}")
    ghost.kill()

    # J: everyone cuts at once; room empties to host, then deletes
    for n, ws in list(by_name.items()):
        if n in live and n != "Host":
            ws.kill()
    live = {"Host"}
    host.wait_presence_names(live)
    status, info = http("GET", f"/rooms/{code}")
    assert info["participants"] == 1, info
    status, _ = http("DELETE", f"/rooms/{code}", headers={"x-host-token": tok})
    assert status == 204, status
    import urllib.request
    with urllib.request.urlopen(sim.BASE + "/health", timeout=10) as r:
        assert r.status == 200 and r.read() == b"ok"
    host.close()
    print(f"  J mass cut: presence converged to host only, room deleted, server healthy")
    print(f"NETCHAOS PASS in {time.time()-t0:.1f}s")


if __name__ == "__main__":
    main()
