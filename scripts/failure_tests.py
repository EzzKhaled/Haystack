#!/usr/bin/env python3
"""Failure tests for the Haystack system (lab section 6). Standard library only.

While a background reader keeps reading photos, it:
  1. kills store1, uploads a photo meanwhile, restarts store1, waits for the repair worker,
     then clears the cache and kills store2 so every read must be served by the rebuilt store1;
  2. kills cache1 (reads must fall through to the stores with no errors);
  3. cuts store1 off the network (docker network disconnect), uploads meanwhile, heals it,
     waits for repairs and proves store1 holds everything again (same trick as in 1).

Usage:  python3 scripts/failure_tests.py [--base http://localhost:8080]
Writes results/failure_results.json and results/timeline.csv (used by plot_report_graph.py).
Exit status is non-zero if any test fails.
"""
import argparse, hashlib, json, os, random, re, subprocess, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from haystack_check import make_png, http  # noqa: E402


def docker(*a, check=True):
    p = subprocess.run(["docker", *a], capture_output=True, text=True, timeout=120)
    if check and p.returncode != 0:
        raise RuntimeError(f"docker {' '.join(a)} failed: {p.stderr.strip()[:200]}")
    return p.stdout.strip()


def wait_healthy(names, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        if all(docker("inspect", "-f", "{{.State.Health.Status}}", n, check=False) == "healthy" for n in names):
            return
        time.sleep(1)
    raise RuntimeError(f"{names} not healthy after {timeout}s")


class Ctx:
    def __init__(self, a):
        self.base, self.stores, self.cache, self.net = a.base.rstrip("/"), a.stores.split(","), a.cache, a.network
        self.events, self.samples, self.lock = [], [], threading.Lock()
        self.stop = threading.Event()
        self.ids, self.expect = [], {}   # id -> sha256 of the full image
        self.t0 = time.time()

    def mark(self, label):
        self.events.append((time.time(), label)); print(f"  [{time.time()-self.t0:6.1f}s] {label}", flush=True)

    def upload(self, seed):
        s, body, _ = http("POST", f"{self.base}/photos", make_png(160, 160, seed), {"Content-Type": "image/png"})
        assert s == 201, f"upload returned {s}"
        pid = json.loads(body)["id"]
        self.ids.append(pid)
        return pid

    def read(self, pid, size="full"):
        return http("GET", f"{self.base}/photos/{pid}?size={size}", timeout=15)

    def read_all_ok(self, ids=None):
        for pid in ids or self.ids:
            s, body, _ = self.read(pid)
            assert s == 200, f"photo {pid} -> {s}"
            h = hashlib.sha256(body).hexdigest()
            assert self.expect.setdefault(pid, h) == h, f"photo {pid}: bytes changed"

    def pending_repairs(self):
        s, body, _ = http("GET", f"{self.base}/metrics")
        m = re.search(rb"^haystack_pending_repairs\s+(\d+)", body, re.M)
        return int(m.group(1)) if m else -1

    def wait_repairs(self, timeout=90):
        end = time.time() + timeout
        while time.time() < end:
            if self.pending_repairs() == 0:
                return
            time.sleep(1)
        raise RuntimeError("pending_repairs did not drain")

    def reader(self):
        rnd = random.Random(1)
        while not self.stop.is_set():
            if not self.ids:
                time.sleep(0.1); continue
            pid = rnd.choice(self.ids); t = time.time()
            try:
                s, body, _ = self.read(pid)
                ok = s == 200 and hashlib.sha256(body).hexdigest() == self.expect.get(pid, hashlib.sha256(body).hexdigest())
                status = s if ok or s != 200 else "corrupt"
            except Exception as e:  # connection error / timeout
                status = type(e).__name__
            with self.lock:
                self.samples.append((t, status, (time.time() - t) * 1000))
            time.sleep(0.05)

    def errors_since(self, t):
        with self.lock:
            return [s for s in self.samples if s[0] >= t and s[1] != 200]

    def prove_store_has_everything(self, other):
        """Clear the cache, kill the OTHER store: reads can only succeed if this store has every photo."""
        docker("restart", self.cache); wait_healthy([self.cache])
        self.mark(f"cache cleared, killing {other} so only the recovered store can answer")
        docker("kill", other)
        try:
            time.sleep(1); self.read_all_ok()
        finally:
            docker("start", other)
        wait_healthy([other]); self.wait_repairs()


def run(c, name, fn, results, max_errors):
    print(f"\n== {name}", flush=True)
    t = time.time(); c.mark(f"{name}: start")
    try:
        fn()
        errs = c.errors_since(t)
        if len(errs) > max_errors:
            raise AssertionError(f"{len(errs)} client read errors during the test, e.g. {errs[0][1]}")
        results.append({"test": name, "passed": True, "client_read_errors": len(errs)}); print("  PASS")
    except Exception as e:
        results.append({"test": name, "passed": False, "error": str(e)}); print(f"  FAIL: {e}")
    c.mark(f"{name}: end")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8080")
    ap.add_argument("--stores", default="store1,store2")
    ap.add_argument("--cache", default="cache1")
    ap.add_argument("--network", default="haystack_net")
    ap.add_argument("--photos", type=int, default=30)
    ap.add_argument("--max-errors", type=int, default=0, help="tolerated client read errors per test")
    ap.add_argument("--outage", type=float, default=6.0, help="seconds each fault lasts")
    a = ap.parse_args()
    c = Ctx(a); victim, other = c.stores[0], c.stores[1]

    print(f"Seeding {a.photos} photos ..."); c.mark("seed")
    for i in range(a.photos): c.upload(i)
    c.read_all_ok()
    th = threading.Thread(target=c.reader, daemon=True); th.start()
    time.sleep(4)  # warm baseline, caches filled

    def t_store_kill():
        docker("kill", victim); c.mark(f"{victim} killed"); time.sleep(a.outage)
        c.upload(1001); c.mark("photo uploaded while store down (W>=1)")
        docker("start", victim); c.mark(f"{victim} restarted"); wait_healthy([victim]); c.mark(f"{victim} healthy again")
        c.wait_repairs(); c.mark("repairs replayed")
        c.prove_store_has_everything(other)

    def t_cache_kill():
        docker("kill", c.cache); c.mark("cache killed"); time.sleep(a.outage)
        c.read_all_ok()
        docker("start", c.cache); wait_healthy([c.cache]); c.mark("cache restarted"); time.sleep(3)

    def t_partition():
        docker("network", "disconnect", c.net, victim); c.mark(f"{victim} cut off the network"); time.sleep(a.outage)
        c.upload(1002); c.mark("photo uploaded during partition")
        docker("network", "connect", c.net, victim); c.mark("network healed"); wait_healthy([victim])
        c.wait_repairs(); c.mark("repairs replayed")
        c.prove_store_has_everything(other)

    results = []
    run(c, "1. store killed and restarted", t_store_kill, results, a.max_errors)
    run(c, "2. cache killed", t_cache_kill, results, a.max_errors)
    run(c, "3. front end <-> store partition", t_partition, results, a.max_errors)
    time.sleep(4); c.stop.set(); th.join(2)

    os.makedirs("results", exist_ok=True)
    with open("results/timeline.csv", "w") as f:
        f.write("epoch,status,latency_ms\n")
        for t, s, ms in c.samples: f.write(f"{t:.3f},{s},{ms:.1f}\n")
    json.dump({"start": c.t0, "end": time.time(), "events": c.events, "results": results},
              open("results/failure_results.json", "w"), indent=1)

    print("\n== SUMMARY")
    for r in results: print(f"  {'PASS' if r['passed'] else 'FAIL'}  {r['test']}  {r.get('error','')}")
    sys.exit(0 if all(r["passed"] for r in results) else 1)


if __name__ == "__main__":
    main()
