#!/usr/bin/env python3
"""100-user signaling simulator for Meet v1 (stdlib only, no pip).

What it proves: one room can hold 100 admitted participants on the
signaling plane — host + 99 guests knock, host accepts every guest,
presence converges to 100, everyone can chat, and the 101st person
is rejected with room_full (run with MEET_MAX_PARTICIPANTS=100;
default is now 1024 — see tools/sim_1024.py).

What it does NOT prove: media forwarding (that needs real WebRTC
peers + UDP; see sfu_test_client and CAPACITY.md for the math).

Usage:
  cargo run --release --bin meet-server        # terminal 1
  python3 tools/sim_100.py http://127.0.0.1:3000 [participants]

Exit code 0 = PASS. Prints join/accept/chat timings.
"""
import base64
import hashlib
import json
import os
import socket
import struct
import sys
import threading
import time
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:3000"
N = int(sys.argv[2]) if len(sys.argv) > 2 else 100
HOSTPORT = BASE.split("://", 1)[1].strip("/")


def http(method, path, body=None, headers=None):
    req = urllib.request.Request(
        BASE + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, json.loads(raw) if raw else {}


class WS:
    """Minimal RFC 6455 client: masked text frames, ping/pong, close."""

    def __init__(self, path="/signal"):
        self.sock = socket.create_connection(
            (HOSTPORT.split(":")[0], int(HOSTPORT.split(":")[1])), timeout=15)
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
                if opcode == 9:  # ping -> pong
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

    def wait_for(self, pred, timeout=30):
        """Return first inbox message matching pred (consuming scanned)."""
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

    def count(self, pred):
        with self.cond:
            return sum(1 for m in self.inbox if pred(m))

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
    status, room = http("POST", "/rooms", {})
    assert status == 200, (status, room)
    code, host_token = room["code"], room["host_token"]
    print(f"room {code}, simulating {N} participants (host + {N-1} guests)")

    host = WS()
    host.send({"type": "hello", "room": code, "name": "Host",
               "role": "host", "token": host_token})
    assert host.wait_for(lambda m: m["type"] == "accepted"), "host not accepted"

    guests, errors = [], []

    def guest(i):
        try:
            ws = WS()
            ws.send({"type": "hello", "room": code, "name": f"Guest{i}",
                     "role": "guest", "token": ""})
            guests.append(ws)
        except Exception as e:  # noqa: BLE001 - report, then assert below
            errors.append(f"guest {i}: {e}")

    threads = [threading.Thread(target=guest, args=(i,)) for i in range(N - 1)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors[:3]
    t_knock = time.time()
    print(f"  {len(guests)} guests connected+knocked in {t_knock-t0:.2f}s")

    # Host accepts every knock as it arrives.
    accepted = 0
    deadline = time.time() + 60
    seen_knocks = set()
    while accepted < N - 1 and time.time() < deadline:
        msg = host.wait_for(
            lambda m: m["type"] in ("knock", "knock_batch") and any(
                g["guest_id"] not in seen_knocks
                for g in ([m] if m["type"] == "knock" else m["guests"])),
            timeout=max(1, deadline - time.time()))
        assert msg, f"only {accepted}/{N-1} knocks reached host"
        for g in ([msg] if msg["type"] == "knock" else msg["guests"]):
            if g["guest_id"] in seen_knocks:
                continue
            seen_knocks.add(g["guest_id"])
            host.send({"type": "decide", "guest_id": g["guest_id"], "accept": True})
            accepted += 1
    t_accept = time.time()
    print(f"  host accepted {accepted} guests in {t_accept-t_knock:.2f}s")

    # Every guest must receive accepted + a presence list of N.
    for i, ws in enumerate(guests):
        assert ws.wait_for(lambda m: m["type"] == "accepted", 30), f"guest {i} not accepted"
    full = host.wait_for(
        lambda m: m["type"] == "presence"
        and m.get("count", len(m.get("participants", []))) == N, 30)
    assert full, "presence never converged to full room"
    print(f"  presence converged to {N} participants")

    # Everyone chats once; host must receive all of them.
    for i, ws in enumerate(guests):
        ws.send({"type": "chat", "text": f"hello from guest {i}"})
    host.send({"type": "chat", "text": "hello from host"})
    deadline = time.time() + 30
    while time.time() < deadline:
        if host.chat_count() >= N:
            break
        time.sleep(0.05)
    chats = host.chat_count()
    assert chats >= N, f"host received {chats}/{N} chats"
    print(f"  chat fan-out ok ({chats} messages at host)")

    # 101st person: room_full, not a silent join.
    extra = WS()
    extra.send({"type": "hello", "room": code, "name": "Extra",
                "role": "guest", "token": ""})
    msg = extra.wait_for(lambda m: m["type"] == "error", 10)
    assert msg and msg.get("error") == "room_full", f"101st not rejected: {msg}"
    print("  participant cap enforced (next guest -> room_full)")
    extra.close()

    # Room list reflects the full room; delete needs the host token.
    status, rooms = http("GET", "/rooms")
    mine = [r for r in rooms if r["code"] == code]
    assert mine and mine[0]["participants"] == N, mine
    status, _ = http("DELETE", f"/rooms/{code}")
    assert status == 403, f"delete without host token returned {status}"
    status, _ = http("DELETE", f"/rooms/{code}",
                     headers={"x-host-token": host_token})
    assert status == 204, f"delete with host token returned {status}"
    print("  room list + host-token delete auth ok")

    for ws in guests:
        ws.close()
    host.close()
    print(f"SIM {N} PASS in {time.time()-t0:.2f}s "
          f"(knock {t_knock-t0:.2f}s, accept {t_accept-t_knock:.2f}s)")


if __name__ == "__main__":
    main()
