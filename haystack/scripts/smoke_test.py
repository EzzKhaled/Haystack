#!/usr/bin/env python3
"""Black-box functional checks of the submission contract (no Docker needed).

    python3 scripts/smoke_test.py --base http://localhost:8080
"""
import argparse, json, sys, time
from concurrent.futures import ThreadPoolExecutor
from common import http, metrics, png, pct, upload

results = []


def check(name, fn):
    t = time.time()
    try:
        detail = fn() or ""
        results.append((name, True, detail))
        print(f"PASS  {name:<22} {detail}  ({time.time() - t:.1f}s)")
    except Exception as e:
        results.append((name, False, str(e)))
        print(f"FAIL  {name:<22} {e}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8080")
    ap.add_argument("--json")
    a = ap.parse_args()
    B = a.base.rstrip("/")
    state = {}

    def health():
        assert http("GET", B + "/healthz")[0] == 200

    def upload_read():
        pid = upload(B, png(160, 160, 1))
        full = http("GET", f"{B}/photos/{pid}?size=full")
        thumb = http("GET", f"{B}/photos/{pid}?size=thumb")
        assert full[0] == 200 and thumb[0] == 200, (full[0], thumb[0])
        assert full[2]["content-type"].startswith("image/"), full[2]
        assert len(thumb[1]) < len(full[1]), "thumb must be smaller than full"
        assert full[1][:4] == b"RIFF" and full[1][8:12] == b"WEBP", "not WebP"
        return f"full={len(full[1])}B thumb={len(thumb[1])}B"

    def unknown():
        assert http("GET", B + "/photos/does-not-exist?size=full")[0] == 404

    def bulk():
        imgs = [png(96, 96, 100 + i) for i in range(50)]
        with ThreadPoolExecutor(8) as ex:
            ids = list(ex.map(lambda im: upload(B, im), imgs))
        assert len(set(ids)) == 50, "ids not unique"
        for pid in ids:
            a1 = http("GET", f"{B}/photos/{pid}?size=full")[1]
            a2 = http("GET", f"{B}/photos/{pid}?size=full")[1]
            assert a1 == a2 and a1, "reads differ"
        state["ids"] = ids

    def cache_hits():
        before = metrics(B).get("haystack_cache_hits_total", 0)
        pid = state["ids"][0]
        for _ in range(5):
            http("GET", f"{B}/photos/{pid}?size=thumb")
        after = metrics(B).get("haystack_cache_hits_total", 0)
        assert after > before, f"hits did not rise ({before} -> {after})"
        return f"hits {int(before)} -> {int(after)}"

    def concurrent():
        ids = state["ids"]
        expected = {p: http("GET", f"{B}/photos/{p}?size=full")[1] for p in ids}
        lat = []

        def one(i):
            p = ids[i % len(ids)]
            t = time.perf_counter()
            st, body, _ = http("GET", f"{B}/photos/{p}?size=full")
            lat.append(time.perf_counter() - t)
            return st == 200 and body == expected[p]

        with ThreadPoolExecutor(16) as ex:
            ok = list(ex.map(one, range(200)))
        assert all(ok), f"{ok.count(False)} wrong/failed reads"
        return f"p50={pct(lat, .5) * 1000:.1f}ms p99={pct(lat, .99) * 1000:.1f}ms"

    def delete():
        pid = upload(B, png(80, 80, 999))
        for s in ("full", "thumb"):
            assert http("GET", f"{B}/photos/{pid}?size={s}")[0] == 200
            assert http("GET", f"{B}/photos/{pid}?size={s}")[0] == 200  # warm the cache
        assert http("DELETE", f"{B}/photos/{pid}")[0] in (200, 204)
        for s in ("full", "thumb"):
            assert http("GET", f"{B}/photos/{pid}?size={s}")[0] == 404, f"{s} still served after delete"
        assert http("DELETE", f"{B}/photos/nope")[0] == 404

    def metrics_check():
        m = metrics(B)
        for k in ("haystack_cache_hits_total", "haystack_cache_misses_total"):
            assert k in m, f"{k} missing"
        return f"disk ops/read={m.get('haystack_disk_ops_per_read', 0):.3f}"

    for n, f in [("health", health), ("upload+read", upload_read), ("unknown id", unknown), ("bulk upload", bulk),
                 ("cache hits", cache_hits), ("concurrent reads", concurrent), ("delete", delete),
                 ("metrics", metrics_check)]:
        check(n, f)
    if a.json:
        json.dump([{"name": n, "ok": ok, "detail": d} for n, ok, d in results], open(a.json, "w"), indent=2)
    failed = [n for n, ok, _ in results if not ok]
    print("\nALL PASSED" if not failed else f"\nFAILED: {', '.join(failed)}")
    sys.exit(1 if failed else 0)


main()
