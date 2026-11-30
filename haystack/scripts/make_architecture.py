#!/usr/bin/env python3
"""Draws report/figures/architecture.png (needs matplotlib)."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

fig, ax = plt.subplots(figsize=(12, 8))
ax.set_xlim(0, 120); ax.set_ylim(0, 80); ax.axis("off")

def box(x, y, w, h, text, fc="#eef3fb", ec="#33507a"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.3,rounding_size=1.2", fc=fc, ec=ec, lw=1.4))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=9)

def arrow(a, b, label="", color="#222", rad=0.0, lx=0, ly=0):
    ax.annotate("", xy=b, xytext=a, arrowprops=dict(arrowstyle="-|>", color=color, lw=1.3, connectionstyle=f"arc3,rad={rad}"))
    if label:
        ax.text(lx, ly, label, ha="center", fontsize=8.5, color=color)

box(2, 52, 14, 10, "Client\n(browser / curl)", "#fff6e5", "#a66b00")
box(24, 52, 16, 10, "front\nNGINX :8080", "#e9f7ec", "#2a7a3b")
box(50, 50, 22, 14, "web (FastAPI)\nresize PNG -> WebP\nread / write / delete\nrepair loop, /metrics", "#e9f7ec", "#2a7a3b")
box(92, 70, 20, 8, "dircache (Redis)", "#f3e9f7", "#6a2a7a")
box(92, 56, 20, 9, "directory (PostgreSQL)\nid -> replicas, deleted", "#f3e9f7", "#6a2a7a")
box(92, 42, 20, 8, "cache (Redis, LRU)", "#fdeaea", "#a62a2a")
box(40, 26, 26, 10, "store1\nappend-only volumes + RAM index", "#fdeaea", "#a62a2a")
box(76, 26, 26, 10, "store2\nappend-only volumes + RAM index", "#fdeaea", "#a62a2a")

arrow((16, 57), (24, 57), "1", lx=20, ly=59)
arrow((40, 57), (50, 57))
arrow((72, 62), (92, 74), "2", color="#6a2a7a", lx=80, ly=70)
arrow((72, 59), (92, 60.5), color="#6a2a7a")
arrow((72, 54), (92, 46), "3", color="#a62a2a", lx=82, ly=48)
arrow((58, 50), (53, 36), "4", color="#a62a2a", lx=53, ly=43)
arrow((68, 50), (88, 36), color="#a62a2a", lx=0, ly=0)

ax.text(2, 20, "READ:   1 client -> front -> web.   2 web asks the directory (dir-cache, then PostgreSQL): does it exist? which replicas?\n"
        "              3 web asks the photo cache: hit -> return.   4 miss -> web reads ONE replica (1 disk read), fails over to the other,\n"
        "              fills the cache and returns.", fontsize=9, va="top")
ax.text(2, 12, "WRITE:  web makes full + thumb WebP, PUTs both to BOTH stores in parallel, then inserts the directory row\n"
        "              (replicas = stores that acknowledged).   DELETE: directory row marked deleted FIRST, caches invalidated,\n"
        "              then tombstones appended on the stores.   A background repair loop copies missing replicas / retries deletes.", fontsize=9, va="top")
ax.text(2, 3, "Every box is its own container with its own network namespace; stores and the directory also have their own volume.", fontsize=8.5, color="#555")
out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "report", "figures", "architecture.png")
fig.savefig(out, dpi=140, bbox_inches="tight")
print("wrote", out)
