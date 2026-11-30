#!/usr/bin/env python3
"""Generate load, sample /metrics every second, optionally inject faults, and draw the report graph.

    python3 scripts/load_and_graph.py --docker                      # full demo incl. kill store / kill cache
    python3 scripts/load_and_graph.py --duration 40 --no-faults     # just load
    python3 scripts/load_and_graph.py --event "15:docker kill haystack_store1" --event "30:docker start haystack_store1"

Output: report/figures/metrics.png (needs matplotlib) and report/figures/metrics.csv (always).
"""
import argparse, csv, os, random, subprocess, threading, time
from concurrent.futures import ThreadPoolExecutor
from common import http, load_env, metrics, png, upload

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base")
    ap.add_argument("--env", default=os.path.join(HERE, "..", "haystack.env"))
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--photos", type=int, default=150)
    ap.add_argument("--docker", action="store_true", help="kill the cache at 1/5 of the run, then a store at 2/5; restart the store at 4/5-ish and the cache last")
    ap.add_argument("--no-faults", action="store_true")
    ap.add_argument("--event", action="append", default=[], help="'<seconds>:<shell command>' (repeatable)")
    ap.add_argument("--out", default=os.path.join(HERE, "..", "report", "figures", "metrics"))
    a = ap.parse_args()
    env = load_env(a.env) if os.path.exists(a.env) else {}
    base = (a.base or env.get("BASE_URL", "http://localhost:8080")).rstrip("/")
    d = a.duration

    events = []
    if a.docker and not a.no_faults:
        store, cache = env["STORE_CONTAINERS"].split(",")[0], env["CACHE_CONTAINER"]
        # cache first (so every read must reach a store), then a store dies underneath that load
        events = [(d // 5, f"docker kill {cache}", "cache killed"), (d * 2 // 5, f"docker kill {store}", "store killed"),
                  (d * 3 // 4, f"docker start {store}", "store restarted"), (d * 7 // 8, f"docker start {cache}", "cache restarted")]
    for e in a.event:  # "<seconds>:<command>#<label>"
        t, rest = e.split(":", 1)
        cmd, _, label = rest.partition("#")
        events.append((int(t), cmd, label or cmd))

    print(f"uploading {a.photos} photos ...")
    imgs = [png(128, 128, 20000 + i) for i in range(a.photos)]
    with ThreadPoolExecutor(8) as ex:
        ids = list(ex.map(lambda im: upload(base, im), imgs))
    weights = [1.0 / (i + 1) ** 0.9 for i in range(len(ids))]  # a few hot photos, long tail (like real photo traffic)

    stop = threading.Event()
    errors = []
    reads = [0]

    def worker():
        rnd = random.Random()
        while not stop.is_set():
            pid = rnd.choices(ids, weights)[0]
            size = "thumb" if rnd.random() < 0.8 else "full"
            st = http("GET", f"{base}/photos/{pid}?size={size}", timeout=10)[0]
            reads[0] += 1
            if st != 200:
                errors.append(time.time())

    def fire(t0):
        for t, cmd, label in sorted(events):
            time.sleep(max(0, t0 + t - time.time()))
            print(f"[t={t:>3}s] {cmd}")
            subprocess.run(cmd, shell=True, capture_output=True)

    t0 = time.time()
    threads = [threading.Thread(target=worker, daemon=True) for _ in range(a.threads)]
    [t.start() for t in threads]
    threading.Thread(target=fire, args=(t0,), daemon=True).start()

    rows, prev = [], metrics(base)
    prev_err = 0
    for sec in range(1, d + 1):
        time.sleep(max(0, t0 + sec - time.time()))
        m = metrics(base)
        dh = m.get("haystack_cache_hits_total", 0) - prev.get("haystack_cache_hits_total", 0)
        dm = m.get("haystack_cache_misses_total", 0) - prev.get("haystack_cache_misses_total", 0)
        dd = m.get("haystack_store_disk_ops_total", 0) - prev.get("haystack_store_disk_ops_total", 0)
        dr = m.get('haystack_reads_total{status="200"}', 0) - prev.get('haystack_reads_total{status="200"}', 0)
        e = len(errors)
        rows.append({"t": sec, "hit_ratio": dh / (dh + dm) if dh + dm else 0, "p50_ms": m.get('haystack_read_latency_seconds{quantile="0.5"}', 0) * 1000,
                     "p99_ms": m.get('haystack_read_latency_seconds{quantile="0.99"}', 0) * 1000,
                     "disk_ops_per_read": dd / dr if dr else 0, "reads_per_s": dr, "errors": e - prev_err,
                     **{k: v for k, v in m.items() if k.startswith("haystack_store_up") or k == "haystack_cache_up"}})
        prev, prev_err = m, e
    stop.set()
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    keys = sorted({k for r in rows for k in r}, key=lambda k: (k != "t", k))
    with open(a.out + ".csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    total_err = len(errors)
    print(f"done: {reads[0]} reads, {total_err} errors. CSV -> {a.out}.csv")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed: `pip install matplotlib` and re-run to get the PNG (CSV is saved).")
        return
    ts = [r["t"] for r in rows]
    fig, ax = plt.subplots(4, 1, figsize=(10, 10), sharex=True)
    ax[0].plot(ts, [r["hit_ratio"] * 100 for r in rows], color="tab:green")
    ax[0].set_ylabel("cache hit rate (%)")
    ax[0].set_ylim(0, 105)
    ax[1].plot(ts, [r["p50_ms"] for r in rows], label="p50")
    ax[1].plot(ts, [r["p99_ms"] for r in rows], label="p99", color="tab:red")
    ax[1].set_ylabel("read latency (ms)")
    ax[1].legend(loc="upper right")
    ax[2].plot(ts, [r["disk_ops_per_read"] for r in rows], color="tab:purple")
    ax[2].set_ylabel("disk ops per read")
    ax[2].set_ylim(bottom=0)
    ax[3].bar(ts, [r["errors"] for r in rows], color="tab:orange")
    ax[3].set_ylabel("client errors / s")
    ax[3].set_xlabel("seconds")
    for t, cmd, label in events:
        for x in ax:
            x.axvline(t, color="k", linestyle="--", linewidth=0.8)
        ax[0].text(t + 0.3, 102, label, rotation=0, fontsize=8, va="bottom")
    for x in ax:
        x.grid(alpha=0.3)
    fig.suptitle(f"Haystack under load ({a.threads} client threads, {len(ids)} photos) - total errors: {total_err}")
    fig.tight_layout()
    fig.savefig(a.out + ".png", dpi=130)
    print(f"graph -> {a.out}.png")


main()
