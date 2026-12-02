#!/usr/bin/env python3
"""Steady read load, for demos and for filling the Grafana graphs. Standard library only.

  python3 scripts/load.py --duration 120 --rps 40
Uploads --photos photos, then reads random ones at about --rps for --duration seconds,
printing one line per second (reads, errors, p50/p99 ms).
"""
import argparse, json, os, random, statistics, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from haystack_check import make_png, http  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="http://localhost:8080")
ap.add_argument("--photos", type=int, default=50)
ap.add_argument("--rps", type=int, default=40)
ap.add_argument("--duration", type=int, default=120)
ap.add_argument("--threads", type=int, default=8)
a = ap.parse_args()

ids = []
for i in range(a.photos):
    s, b, _ = http("POST", f"{a.base}/photos", make_png(160, 160, 5000 + i), {"Content-Type": "image/png"})
    assert s == 201, s
    ids.append(json.loads(b)["id"])
print(f"uploaded {len(ids)} photos")

lock, bucket, stop = threading.Lock(), [], time.time() + a.duration
def worker():
    rnd = random.Random()
    while time.time() < stop:
        t = time.time()
        try: s = http("GET", f"{a.base}/photos/{rnd.choice(ids)}?size={rnd.choice(['full','thumb'])}", timeout=10)[0]
        except Exception: s = 0
        with lock: bucket.append((s, (time.time() - t) * 1000))
        time.sleep(max(0, a.threads / a.rps - (time.time() - t)))
ts = [threading.Thread(target=worker, daemon=True) for _ in range(a.threads)]
[t.start() for t in ts]
while time.time() < stop:
    time.sleep(1)
    with lock: b, bucket[:] = bucket[:], []
    if b:
        lat = sorted(x[1] for x in b)
        print(f"reads={len(b):3d} errors={sum(1 for x in b if x[0] != 200):2d} "
              f"p50={statistics.median(lat):6.1f}ms p99={lat[int(len(lat)*0.99)-1]:6.1f}ms", flush=True)
