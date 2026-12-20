#!/usr/bin/env python3
"""Load test (stdlib only): HTTP throughput + 10 rooms x 100 signaling.
Usage: python3 tools/loadtest.py http://127.0.0.1:3000 [http|rooms|all]
Server must be fresh (0 rooms) for rooms mode. Prints timings.
Does NOT test UDP media (see LOADTEST.md)."""
import http.client, json, sys, threading, time
_mode = sys.argv[2] if len(sys.argv) > 2 else "all"
sys.argv = [sys.argv[0], sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:3000"]
BASE = sys.argv[1]; HOSTPORT = BASE.split("://", 1)[1].strip("/")
HOST, PORT = HOSTPORT.split(":")[0], int(HOSTPORT.split(":")[1])
sys.path.insert(0, "tools")
import sim_1024 as sim  # reuse WS/http (main guarded)

def http_bench(path, threads=16, secs=5):
    counts = [0] * threads; lat = [[] for _ in range(threads)]; errs = [0] * threads
    stop = time.time() + secs
    def worker(i):
        c = http.client.HTTPConnection(HOST, PORT, timeout=10)
        while time.time() < stop:
            t = time.time()
            try:
                c.request("GET", path); r = c.getresponse(); r.read()
                if r.status != 200: errs[i] += 1
                counts[i] += 1; lat[i].append((time.time() - t) * 1000)
            except Exception:
                errs[i] += 1
                c = http.client.HTTPConnection(HOST, PORT, timeout=10)
    ts = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    t0 = time.time(); [t.start() for t in ts]; [t.join() for t in ts]
    el = time.time() - t0; all_lat = sorted(x for l in lat for x in l)
    n = sum(counts)
    pct = lambda q: all_lat[min(len(all_lat) - 1, int(len(all_lat) * q))] if all_lat else 0
    print(f"HTTP GET {path:<10} {threads} thr keep-alive: {n/el:,.0f} req/s "
          f"p50 {pct(.5):.2f}ms p95 {pct(.95):.2f}ms p99 {pct(.99):.2f}ms errors {sum(errs)}")

def rooms_bench(nrooms=10, per=100):
    t0 = time.time(); rooms = []
    for _ in range(nrooms):
        s, r = sim.http("POST", "/rooms", {}); assert s == 200, (s, r); rooms.append(r)
    hosts, all_guests = [], []
    for r in rooms:
        h = sim.WS(); h.send({"type": "hello", "room": r["code"], "name": "Host",
                               "role": "host", "token": r["host_token"]})
        assert h.wait_for(lambda m: m["type"] == "accepted", 30); hosts.append(h)
    t_hosts = time.time()
    from concurrent.futures import ThreadPoolExecutor
    def knock(args):
        ri, i = args
        ws = sim.WS(); ws.send({"type": "hello", "room": rooms[ri]["code"],
                                "name": f"G{ri}-{i}", "role": "guest", "token": ""})
        return ri, ws
    with ThreadPoolExecutor(max_workers=256) as pool:
        for ri, ws in pool.map(knock, [(r, i) for r in range(nrooms) for i in range(per - 1)]):
            all_guests.append((ri, ws))
    t_knock = time.time()
    for h in hosts: h.send({"type": "decide_all", "accept": True})
    ok = sum(1 for _, ws in all_guests if ws.wait_for(lambda m: m["type"] == "accepted", 60))
    t_accept = time.time()
    full = sum(1 for h in hosts if h.wait_for(
        lambda m: m["type"] == "presence" and m["count"] == per, 60))
    t_pres = time.time()
    # chat: 1 per room from host, measure guest receipt sample
    for h in hosts: h.send({"type": "chat", "text": "loadtest ping"})
    got = sum(1 for _, ws in all_guests[::10]
              if ws.wait_for(lambda m: m["type"] in ("chat", "chat_batch"), 30))
    t_chat = time.time()
    print(f"ROOMS {nrooms}x{per}: hosts {t_hosts-t0:.2f}s knock {len(all_guests)} "
          f"in {t_knock-t_hosts:.2f}s ({len(all_guests)/(t_knock-t_hosts):,.0f}/s) "
          f"accept-all->{ok} accepted in {t_accept-t_knock:.2f}s "
          f"presence-full {full}/{nrooms} in {t_pres-t_accept:.2f}s "
          f"chat sample {got}/{len(all_guests[::10])} in {t_chat-t_pres:.2f}s "
          f"TOTAL {t_chat-t0:.2f}s")
    for r in rooms:
        sim.http("DELETE", f"/rooms/{r['code']}", headers={"x-host-token": r["host_token"]})
    for _, ws in all_guests: ws.close()
    for h in hosts: h.close()

if __name__ == "__main__":
    mode = _mode
    if mode in ("http", "all"):
        for p in ("/health", "/rooms", "/config"): http_bench(p)
    if mode in ("rooms", "all"): rooms_bench()
