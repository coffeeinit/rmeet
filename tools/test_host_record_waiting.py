#!/usr/bin/env python3
"""Host auto-join + recording indicator + waiting-queue batch test.

Against a fresh default server: creator/host hello is accepted
immediately (no knock), 10 simultaneous guests arrive as knock
batches, host decide_all accepts all; recording on/off broadcasts
to guests, guest record attempt is ignored; second room 10 knocks
rejected via decide_all. Also checks security headers + caps in
room info. Stdlib only; reuses WS/http from sim_1024.
Usage: python3 tools/test_host_record_waiting.py http://127.0.0.1:3000
"""
import importlib.util, sys, threading, time, urllib.request
spec = importlib.util.spec_from_file_location("sim", "tools/sim_1024.py")
sim = importlib.util.module_from_spec(spec); spec.loader.exec_module(sim)
http, WS = sim.http, sim.WS

def knock10(code):
    guests = []
    def one(i):
        ws = WS(); ws.send({"type":"hello","room":code,"name":f"W{i}",
                            "role":"guest","token":""}); guests.append(ws)
    ts = [threading.Thread(target=one, args=(i,)) for i in range(10)]
    [t.start() for t in ts]; [t.join() for t in ts]
    return guests

def main():
    # security headers on a plain response
    with urllib.request.urlopen(sim.BASE + "/health", timeout=10) as r:
        h = {k.lower(): v for k, v in r.headers.items()}
    for name in ("content-security-policy","x-frame-options",
                 "x-content-type-options","referrer-policy"):
        assert name in h, f"missing header {name}"
    print("  security headers ok")

    status, room = http("POST", "/rooms", {}); assert status == 200, room
    code, tok = room["code"], room["host_token"]
    status, info = http("GET", f"/rooms/{code}")
    assert info["capacity"] == 1024, info
    host = WS(); host.send({"type":"hello","room":code,"name":"Host",
                            "role":"host","token":tok})
    acc = host.wait_for(lambda m: m["type"] == "accepted", 10)
    assert acc and acc["join_token"] == tok, acc
    assert not host.wait_for(lambda m: m["type"] in ("knock","knock_batch"), 1), \
        "host received a knock for own room"
    print("  host auto-join ok (accepted immediately, no knock)")

    guests = knock10(code)
    seen = set(); deadline = time.time() + 30
    while len(seen) < 10 and time.time() < deadline:
        m = host.wait_for(lambda m: m["type"] == "knock_batch", 10)
        assert m, f"only {len(seen)}/10 knocks batched"
        seen.update(g["guest_id"] for g in m["guests"])
    assert len(seen) == 10, seen
    print("  10 simultaneous knocks arrived as batches (single queue)")
    host.send({"type":"decide_all","accept":True})
    for i, ws in enumerate(guests):
        assert ws.wait_for(lambda m: m["type"] == "accepted", 15), f"guest {i}"
    print("  decide_all accept ok (10/10 admitted)")

    host.send({"type":"record","on":True})
    m = guests[0].wait_for(lambda m: m["type"] == "recording" and m["on"], 10)
    assert m and m["by"] == "Host", m
    guests[1].send({"type":"record","on":False})  # guest attempt: ignored
    assert not guests[2].wait_for(
        lambda m: m["type"] == "recording" and not m["on"], 1), \
        "guest was able to stop recording"
    host.send({"type":"record","on":False})
    assert guests[0].wait_for(
        lambda m: m["type"] == "recording" and not m["on"], 10)
    print("  recording indicator ok (host start/stop, guest cannot)")

    status, room2 = http("POST", "/rooms", {}); assert status == 200
    host2 = WS(); host2.send({"type":"hello","room":room2["code"],
        "name":"Host2","role":"host","token":room2["host_token"]})
    assert host2.wait_for(lambda m: m["type"] == "accepted", 10)
    guests2 = knock10(room2["code"])
    time.sleep(1)  # let knocks batch/queue server-side
    host2.send({"type":"decide_all","accept":False})
    for i, ws in enumerate(guests2):
        assert ws.wait_for(lambda m: m["type"] == "rejected", 15), f"guest2 {i}"
    print("  decide_all reject ok (10/10 rejected)")
    for ws in guests + guests2: ws.close()
    host.close(); host2.close()
    for c, t in ((code, tok), (room2["code"], room2["host_token"])):
        status, _ = http("DELETE", f"/rooms/{c}", headers={"x-host-token": t})
        assert status == 204, status
    print("HOST/RECORD/WAITING PASS")

if __name__ == "__main__":
    main()
