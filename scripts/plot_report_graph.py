#!/usr/bin/env python3
"""Draws the report graph from OUR OWN metrics: queries Prometheus (http://localhost:9090) for the time
window of the last scripts/failure_tests.py run and annotates the failure events.
Needs matplotlib (pip install matplotlib). Output: results/failure_graph.png
"""
import json, sys, urllib.parse, urllib.request
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

PROM = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:9090"
info = json.load(open("results/failure_results.json"))
start, end = info["start"] - 10, info["end"] + 10
R = "10s"
hits = f"sum(rate(haystack_cache_hits_total[{R}]))"; miss = f"sum(rate(haystack_cache_misses_total[{R}]))"
hq = lambda x: f"histogram_quantile({x}, sum(rate(haystack_read_latency_seconds_bucket[{R}])) by (le))"
panels = [
    ("Cache hit rate", f"{hits} / ({hits} + {miss})", [("hit rate", None)], (0, 1.05)),
    ("Read latency (s)", None, [("p50", hq(0.5)), ("p99", hq(0.99))], (0, None)),
    ("Store disk ops per store read", f"sum(rate(haystack_store_disk_ops_total[{R}])) / sum(rate(haystack_store_reads_total[{R}]))", [("disk ops/read", None)], (0, None)),
]

def q(expr):
    url = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": 2})
    res = json.load(urllib.request.urlopen(url, timeout=20))["data"]["result"]
    if not res: return [], []
    pts = [(float(t), float(v)) for t, v in res[0]["values"] if v not in ("NaN", "+Inf", "-Inf")]
    return [t - start for t, _ in pts], [v for _, v in pts]

fig, axes = plt.subplots(len(panels), 1, figsize=(10, 9), sharex=True)
for ax, (title, expr, series, ylim) in zip(axes, panels):
    for label, e in series:
        x, y = q(e or expr); ax.plot(x, y, label=label, lw=1.8)
    ax.set_title(title, fontsize=10, loc="left"); ax.set_ylim(*ylim); ax.grid(alpha=.3); ax.legend(loc="upper right", fontsize=8)
    for i, (t, label) in enumerate(info["events"]):
        if any(k in label for k in ("killed", "restarted", "cut off", "healed", "start")) and "photo" not in label:
            ax.axvline(t - start, color="grey", ls=":", lw=.8)
            if ax is axes[0]: ax.text(t - start, 1.02, label.split(":")[-1].strip()[:22], rotation=90, fontsize=6, va="bottom")
axes[-1].set_xlabel("seconds since start of window")
fig.tight_layout(); fig.savefig("results/failure_graph.png", dpi=150)
print("wrote results/failure_graph.png")
