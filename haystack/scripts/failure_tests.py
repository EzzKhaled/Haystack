#!/usr/bin/env python3
"""Fault-injection tests (need the Docker CLI and a running `docker compose up`).

    python3 scripts/failure_tests.py                 # reads ../haystack.env
    python3 scripts/failure_tests.py --json failures.json

1. store killed (SIGKILL) and restarted -> reads continue, index rebuilt, missed writes/deletes repaired
2. cache killed                          -> reads fall through to the stores, no errors
3. network to one store cut, then healed -> reads continue, system recovers
(also: kill + restart of ALL stores, data intact and deleted photos stay deleted)
"""
import argparse, json, os, sys, time
from common import http, load_env, metrics, png, sh, upload, wait_until

HERE = os.path.dirname(os.path.abspath(__file__))
results = []


def say(msg):
    print(msg, flush=True)


def record(name, ok, detail):
    results.append({"name": name, "ok": ok, "detail": detail})
    say(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")


class Ctx:
    pass


def healthy(c):
    p = sh("docker", "inspect", "-f", "{{.State.Health.Status}}", c)
    return p.stdout.strip() == "healthy"


def start_and_wait(c):
    sh("docker", "start", c)
    assert wait_until(lambda: healthy(c), 90), f"{c} did not become healthy"


def web_ok(base):
    return wait_until(lambda: http("GET", base + "/healthz")[0] == 200, 60)


def needle_present(container, pid, size):
    return sh("docker", "exec", container, "wget", "-q", "-O", "/dev/null",
              f"http://127.0.0.1:9000/needle/{pid}_{size}").returncode == 0


def store_stats(container):
    p = sh("docker", "exec", container, "wget", "-qO-", "http://127.0.0.1:9000/stats")
    return json.loads(p.stdout)


def read_all(base, live, baseline):
    """Return (ok, total, max_latency_s, errors)."""
    ok = total = 0
    worst = 0.0
    errs = []
    for pid in live:
        for size in ("full", "thumb"):
            t = time.perf_counter()
            st, body, _ = http("GET", f"{base}/photos/{pid}?size={size}")
            worst = max(worst, time.perf_counter() - t)
            total += 1
            if st == 200 and body == baseline[(pid, size)]:
                ok += 1
            else:
                errs.append((pid, size, st))
    return ok, total, worst, errs


def deleted_all_404(base, dead):
    return all(http("GET", f"{base}/photos/{p}?size={s}")[0] == 404 for p in dead for s in ("full", "thumb"))


def snapshot(base, live):
    return {(p, s): http("GET", f"{base}/photos/{p}?size={s}")[1] for p in live for s in ("full", "thumb")}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=os.path.join(HERE, "..", "haystack.env"))
    ap.add_argument("--base")
    ap.add_argument("--json")
    ap.add_argument("--photos", type=int, default=30)
    a = ap.parse_args()
    env = load_env(a.env)
    base = (a.base or env["BASE_URL"]).rstrip("/")
    stores = [s.strip() for s in env["STORE_CONTAINERS"].split(",")]
    cache, net = env["CACHE_CONTAINER"], env["NETWORK"]
    assert len(stores) >= 2, "need two store containers"

    say("== setup: upload photos, delete a few, warm the cache")
    assert web_ok(base), "system is not healthy"
    ids = [upload(base, png(120, 120, 5000 + i)) for i in range(a.photos)]
    dead, live = ids[:5], ids[5:]
    for p in dead:
        http("GET", f"{base}/photos/{p}?size=full")  # warm the cache first on purpose
        assert http("DELETE", f"{base}/photos/{p}")[0] in (200, 204)
    baseline = snapshot(base, live)
    assert all(baseline.values()), "baseline read failed"
    assert deleted_all_404(base, dead)
    say(f"   {len(live)} live photos, {len(dead)} deleted")

    # ---------------------------------------------------------------- 0. kill + restart ALL stores
    try:
        for s in stores:
            sh("docker", "kill", s)
        time.sleep(1)
        ok, total, _, _ = read_all(base, live[:3], baseline)
        for s in stores:
            start_and_wait(s)
        assert web_ok(base)
        ok, total, worst, errs = read_all(base, live, baseline)
        dead_ok = deleted_all_404(base, dead)
        keys = [store_stats(s)["Keys"] for s in stores]
        rebuild = [round(store_stats(s)["RebuildSeconds"], 3) for s in stores]
        resurrected = [s for s in stores for p in dead if needle_present(s, p, "full")]
        record("restart all stores", ok == total and dead_ok and not resurrected,
               f"{ok}/{total} reads intact, deleted stay deleted={dead_ok}, resurrected needles={len(resurrected)}, "
               f"index keys per store={keys}, rebuild seconds={rebuild}")
    except Exception as e:
        record("restart all stores", False, repr(e))

    # ---------------------------------------------------------------- 1. kill ONE store
    victim, other = stores[0], stores[1]
    try:
        before_keys = store_stats(victim)["Keys"]
        sh("docker", "kill", victim)
        time.sleep(0.5)
        ok, total, worst, errs = read_all(base, live, baseline)
        reads_ok = ok == total
        during = [upload(base, png(120, 120, 7000 + i)) for i in range(5)]   # writes while a replica is down
        victim_del = live[0]                                                  # delete while a replica is down
        assert http("DELETE", f"{base}/photos/{victim_del}")[0] in (200, 204)
        assert http("GET", f"{base}/photos/{victim_del}?size=full")[0] == 404
        start_and_wait(victim)
        assert web_ok(base)
        st = store_stats(victim)
        # live[0] is the photo deleted during the outage; every other photo that existed before the kill must be served
        # by the restarted store, i.e. its index was rebuilt from the volume files (key count can differ: deletes/repairs run meanwhile)
        rebuilt = all(needle_present(victim, p, s) for p in live[1:] for s in ("full", "thumb"))
        say("   waiting for background repair ...")
        repaired = wait_until(lambda: all(needle_present(victim, p, "full") and needle_present(victim, p, "thumb")
                                          for p in during), 90, 1.0)
        purged = wait_until(lambda: not needle_present(victim, victim_del, "full"), 90, 1.0)
        under = metrics(base).get("haystack_under_replicated_photos", -1)
        record("kill one store", reads_ok and rebuilt and repaired and purged,
               f"reads during outage {ok}/{total} (slowest {worst * 1000:.0f} ms), index rebuilt={rebuilt} "
               f"({before_keys} keys before the kill, {st['Keys']} after restart, rebuild {st['RebuildSeconds']:.3f}s), missed writes repaired={repaired}, "
               f"missed delete applied={purged}, under-replicated now={int(under)}")
        live = [p for p in live if p != victim_del] + during
        baseline = snapshot(base, live)
    except Exception as e:
        record("kill one store", False, repr(e))
        start_and_wait(victim) if not healthy(victim) else None

    # ---------------------------------------------------------------- 2. kill the cache
    try:
        read_all(base, live, baseline)  # warm
        h0 = metrics(base).get("haystack_cache_hits_total", 0)
        sh("docker", "kill", cache)
        time.sleep(0.5)
        ok, total, worst, errs = read_all(base, live, baseline)
        dead_ok = deleted_all_404(base, dead)
        newp = upload(base, png(100, 100, 9001))
        new_ok = http("GET", f"{base}/photos/{newp}?size=thumb")[0] == 200
        start_and_wait(cache)
        ok2, total2, _, _ = read_all(base, live, baseline)
        read_all(base, live, baseline)
        h1 = metrics(base).get("haystack_cache_hits_total", 0)
        record("kill cache", ok == total and dead_ok and new_ok and ok2 == total2 and h1 > h0,
               f"reads with cache down {ok}/{total} (slowest {worst * 1000:.0f} ms), deleted still 404={dead_ok}, "
               f"upload+read ok={new_ok}, after restart {ok2}/{total2}, cache hits rising again={h1 > h0}")
    except Exception as e:
        record("kill cache", False, repr(e))
        start_and_wait(cache) if not healthy(cache) else None

    # ---------------------------------------------------------------- 3. partition one store
    cut = stores[1]
    try:
        sh("docker", "network", "disconnect", net, cut, check=True)
        time.sleep(0.5)
        ok, total, worst, errs = read_all(base, live, baseline)
        during = [upload(base, png(120, 120, 8000 + i)) for i in range(3)]
        ok_during = all(http("GET", f"{base}/photos/{p}?size=full")[0] == 200 for p in during)
        health_during = http("GET", base + "/healthz")[0] == 200
        sh("docker", "network", "connect", net, cut, check=True)
        assert wait_until(lambda: healthy(cut), 60)
        say("   network healed, waiting for repair ...")
        recovered = wait_until(lambda: all(needle_present(cut, p, "full") for p in during), 90, 1.0)
        ok2, total2, worst2, _ = read_all(base, live, baseline)
        record("partition one store", ok == total and ok_during and health_during and recovered and ok2 == total2,
               f"reads while cut {ok}/{total} (slowest {worst * 1000:.0f} ms), uploads while cut ok={ok_during}, "
               f"/healthz while cut={health_during}, after heal: replica caught up={recovered}, reads {ok2}/{total2}")
    except Exception as e:
        record("partition one store", False, repr(e))
        sh("docker", "network", "connect", net, cut)

    failed = [r["name"] for r in results if not r["ok"]]
    say("\nALL FAILURE TESTS PASSED" if not failed else f"\nFAILED: {', '.join(failed)}")
    if a.json:
        json.dump(results, open(a.json, "w"), indent=2)
    sys.exit(1 if failed else 0)


main()
