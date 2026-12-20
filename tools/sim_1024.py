#!/usr/bin/env python3
"""1024-participant / 10-meeting signaling simulator (stdlib only).

What it proves, against a default-config server
(MEET_MAX_ROOMS=10, MEET_MAX_PARTICIPANTS=1024):
  1. 10 meetings can be created; the 11th is rejected too_many_rooms.
  2. One room holds 1024 admitted participants: host + 1023 guests
     knock (batched knock_batch), host accepts all, presence
     converges to count=1024 (coalesced presence), sampled chat
     fan-out (chat_batch) reaches host + guests.
  3. The 1025th person is rejected room_full.
  4. Room delete still requires the host token.

What it does NOT prove: media forwarding at 1024 (needs real
WebRTC peers + UDP + multi-Gbps egress for video; see CAPACITY.md
for tier math and honest node sizing).

Usage:
  ./run.sh                                     # terminal 1
  python3 tools/sim_1024.py http://127.0.0.1:3000 [participants]

Exit code 0 = PASS. Prints timings.
"""
import base64
import json
import os
import socket
import struct
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:3000"
N = int(sys.argv[2]) if len(sys.argv) > 2 else 1024
HOSTPORT = BASE.split("://", 1)[1].strip("/")
threading.stack_size(512 * 1024)  # 1024 reader threads: keep stacks small


def http(method, path, body=None, headers=None):
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, json.loads(raw) if raw else {}


class WS:
    """Minimal RFC 6455 client. Presence payloads are compressed to
    their count on arrival: storing 1024 full presence lists per
    client would OOM the simulator, not the server."""

    def __init__(self, path="/signal"):
        self.sock = socket.create_connection(
            (HOSTPORT.split(":")[0], int(HOSTPORT.split(":")[1])), timeout=20)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((
            f"GET {path} HTTP/1.1\r\nHost: {HOSTPORT}\r\n"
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
        if b" 101" not in head.split(b"\r\n")[0]:
            raise ConnectionError(f"handshake failed: {head[:200]!r}")
        self.lock = threading.Lock()
        self.inbox = []
        self.cond = threading.Condition()
        self.alive = True
        threading.Thread(target=self._reader, daemon=True).start()

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _reader(self):
        try:
            while True:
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
                if opcode == 9:
                    self._send_frame(0xA, bytes(payload))
                elif opcode == 8:
                    break
                elif opcode == 1:
                    msg = json.loads(payload)
                    if msg.get("type") == "presence":
                        msg = {"type": "presence",
                               "count": msg.get("count", len(msg.get("participants", []))),
                               "guests": msg.get("guests", 0)}
                    with self.cond:
                        self.inbox.append(msg)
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

    def wait_for(self, pred, timeout=60):
        deadline = time.time() + timeout
        seen = 0
        with self.cond:
            while True:
                while seen < len(self.inbox):
                    msg = self.inbox[seen]
                    seen += 1
                    if pred(msg):
                        return msg
                left = deadline - time.time()
                if left <= 0 or not self.alive:
                    return None
                self.cond.wait(left)

    def chat_count(self):
        with self.cond:
            return sum(1 if m["type"] == "chat" else len(m.get("messages", []))
                       for m in self.inbox if m["type"] in ("chat", "chat_batch"))

    def close(self):
        try:
            self._send_frame(0x8, b"")
            self.sock.close()
        except OSError:
            pass


def main():
    t0 = time.time()
    # --- meeting cap: 10 rooms max, 11th rejected ---
    status, rooms = http("GET", "/rooms")
    assert status == 200 and isinstance(rooms, list), (status, rooms)
    assert not rooms, f"sim needs a fresh server, found {len(rooms)} rooms"
    created = []
    for _ in range(10):
        status, room = http("POST", "/rooms", {})
        assert status == 200, (status, room)
        created.append(room)
    status, err = http("POST", "/rooms", {})
    assert status == 503 and err.get("error") == "too_many_rooms", (status, err)
    print("  meeting cap enforced (11th room -> too_many_rooms)")
    main_room, fillers = created[0], created[1:]
    for r in fillers:
        status, _ = http("DELETE", f"/rooms/{r['code']}",
                         headers={"x-host-token": r["host_token"]})
        assert status == 204, status
    code, host_token = main_room["code"], main_room["host_token"]
    print(f"room {code}, simulating {N} participants (host + {N-1} guests)")

    host = WS()
    host.send({"type": "hello", "room": code, "name": "Host",
               "role": "host", "token": host_token})
    assert host.wait_for(lambda m: m["type"] == "accepted"), "host not accepted"

    guests, errors = [], []
    glock = threading.Lock()

    def guest(i):
        try:
            ws = WS()
            ws.send({"type": "hello", "room": code, "name": f"Guest{i}",
                     "role": "guest", "token": ""})
            with glock:
                guests.append(ws)
        except Exception as e:  # noqa: BLE001
            with glock:
                errors.append(f"guest {i}: {e}")

    with ThreadPoolExecutor(max_workers=256) as pool:
        list(pool.map(guest, range(N - 1)))
    assert not errors, errors[:3]
    t_knock = time.time()
    print(f"  {len(guests)} guests connected+knocked in {t_knock-t0:.2f}s")

    # Host accepts every knock (arriving as knock_batch), paced under
    # the per-connection signaling budget like the real accept-all UI.
    accepted, seen = 0, set()
    deadline = time.time() + 180
    while accepted < N - 1 and time.time() < deadline:
        msg = host.wait_for(
            lambda m: m["type"] in ("knock", "knock_batch")
            and any(g["guest_id"] not in seen
                    for g in ([m] if m["type"] == "knock" else m["guests"])),
            timeout=max(1, deadline - time.time()))
        assert msg, f"only {accepted}/{N-1} knocks reached host"
        batch = [msg] if msg["type"] == "knock" else msg["guests"]
        for g in batch:
            if g["guest_id"] in seen:
                continue
            seen.add(g["guest_id"])
            host.send({"type": "decide", "guest_id": g["guest_id"], "accept": True})
            accepted += 1
            time.sleep(0.003)  # ~330/s, inside the signaling budget
    t_accept = time.time()
    print(f"  host accepted {accepted} guests in {t_accept-t_knock:.2f}s")

    for i, ws in enumerate(guests):
        assert ws.wait_for(lambda m: m["type"] == "accepted", 60), \
            f"guest {i} not accepted"
    full = host.wait_for(
        lambda m: m["type"] == "presence" and m["count"] == N, 60)
    assert full, "host presence never converged to full room"
    sample = guests[len(guests) // 2]
    assert sample.wait_for(
        lambda m: m["type"] == "presence" and m["count"] == N, 60), \
        "sampled guest presence never converged"
    print(f"  presence converged to {N} participants (host + sampled guest)")

    # Sampled chat fan-out: 64 guests + host chat once (chat_batch).
    chatters = guests[:: max(1, len(guests) // 64)][:64]
    for i, ws in enumerate(chatters):
        ws.send({"type": "chat", "text": f"hello from chatter {i}"})
    host.send({"type": "chat", "text": "hello from host"})
    want = len(chatters) + 1
    deadline = time.time() + 60
    while time.time() < deadline and host.chat_count() < want:
        time.sleep(0.05)
    assert host.chat_count() >= want, f"host chats {host.chat_count()}/{want}"
    deadline = time.time() + 60
    while time.time() < deadline and sample.chat_count() < want:
        time.sleep(0.05)
    assert sample.chat_count() >= want, \
        f"sampled guest chats {sample.chat_count()}/{want}"
    print(f"  chat fan-out ok ({want} messages at host and sampled guest)")

    # 1025th person: room_full, not a silent join.
    extra = WS()
    extra.send({"type": "hello", "room": code, "name": "Extra",
                "role": "guest", "token": ""})
    msg = extra.wait_for(lambda m: m["type"] == "error", 15)
    assert msg and msg.get("error") == "room_full", f"extra not rejected: {msg}"
    print("  participant cap enforced (next guest -> room_full)")
    extra.close()

    status, rooms = http("GET", "/rooms")
    mine = [r for r in rooms if r["code"] == code]
    assert mine and mine[0]["participants"] == N, mine
    assert mine[0].get("capacity") == N, mine
    status, _ = http("DELETE", f"/rooms/{code}")
    assert status == 403, f"delete without host token returned {status}"
    status, _ = http("DELETE", f"/rooms/{code}",
                     headers={"x-host-token": host_token})
    assert status == 204, f"delete with host token returned {status}"
    print("  room list (participants/capacity) + host-token delete auth ok")

    for ws in guests:
        ws.close()
    host.close()
    print(f"SIM {N} PASS in {time.time()-t0:.2f}s "
          f"(knock {t_knock-t0:.2f}s, accept {t_accept-t_knock:.2f}s)")


if __name__ == "__main__":
    main()
