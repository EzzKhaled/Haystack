"""Haystack web server: the application tier between NGINX and the Directory / Cache / Store.

Upload : PNG -> WebP (full + thumb) -> every Store replica -> Directory row.
Read   : Directory (dir-cache first) -> photo Cache -> Store replica (failover) -> fill cache.
Delete : Directory is the source of truth (marked deleted first), then caches are
         invalidated, then needles are tombstoned in the stores (retried in background).
"""
import io, json, os, random, threading, time, uuid, logging
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import psycopg2
import redis
import requests
from fastapi import FastAPI, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, PlainTextResponse
from PIL import Image
from psycopg2 import pool

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("haystack")

# ------------------------------------------------------------------ config
STORES = {}
for item in os.environ.get("STORES", "store1=http://localhost:9001,store2=http://localhost:9002").split(","):
    n, u = item.split("=", 1)
    STORES[n.strip()] = u.strip().rstrip("/")
CACHE_URL = os.environ.get("CACHE_URL", "redis://localhost:6379/0")
DIRCACHE_URL = os.environ.get("DIRCACHE_URL", "redis://localhost:6380/0")
PG_DSN = os.environ.get("PG_DSN", "dbname=haystack user=haystack password=haystack host=localhost")
FULL_MAX = int(os.environ.get("FULL_MAX", "1600"))
THUMB_MAX = int(os.environ.get("THUMB_MAX", "160"))
PHOTO_TTL = int(os.environ.get("PHOTO_TTL", "600"))
DIR_TTL = int(os.environ.get("DIR_TTL", "30"))
REPAIR_INTERVAL = float(os.environ.get("REPAIR_INTERVAL", "3"))
CACHE_MAX_ITEM = 8 << 20
SIZES = ("full", "thumb")
MAX_UPLOAD = 32 << 20


# ------------------------------------------------------------------ helpers
class Breaker:
    """Remember for `cooldown` seconds that a node failed, so we stop paying its timeout."""

    def __init__(self, cooldown):
        self.cooldown, self.until = cooldown, 0.0

    def ok(self):
        return time.time() >= self.until

    def fail(self):
        self.until = time.time() + self.cooldown

    def succeed(self):
        self.until = 0.0


STORE_BR = {n: Breaker(3.0) for n in STORES}
CACHE_BR, DIRCACHE_BR = Breaker(2.0), Breaker(2.0)

BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.c = {}
        self.lat = deque(maxlen=5000)
        self.lat_sum = 0.0
        self.lat_count = 0
        self.buckets = [0] * len(BUCKETS)
        self.gauges = {}

    def inc(self, name, v=1):
        with self.lock:
            self.c[name] = self.c.get(name, 0) + v

    def get(self, name):
        return self.c.get(name, 0)

    def observe(self, secs):
        with self.lock:
            self.lat.append(secs)
            self.lat_sum += secs
            self.lat_count += 1
            for i, b in enumerate(BUCKETS):
                if secs <= b:
                    self.buckets[i] += 1

    def render(self):
        with self.lock:
            lat = sorted(self.lat)
            c = dict(self.c)
            buckets, lsum, lcount = list(self.buckets), self.lat_sum, self.lat_count
            gauges = dict(self.gauges)
        out = []

        def counter(name, help_=""):
            out.append(f"# TYPE {name} counter")
            out.append(f"{name} {c.get(name, 0)}")

        for n in ("haystack_cache_hits_total", "haystack_cache_misses_total", "haystack_dir_cache_hits_total",
                  "haystack_dir_cache_misses_total", "haystack_cache_errors_total", "haystack_store_fetches_total",
                  "haystack_store_disk_ops_total", "haystack_uploads_total", "haystack_deletes_total",
                  "haystack_repairs_total", "haystack_store_failovers_total"):
            counter(n)
        out.append("# TYPE haystack_reads_total counter")
        for st in ("200", "404", "503"):
            out.append(f'haystack_reads_total{{status="{st}"}} {c.get("reads_" + st, 0)}')
        fetches, disk = c.get("haystack_store_fetches_total", 0), c.get("haystack_store_disk_ops_total", 0)
        ok_reads = c.get("reads_200", 0)
        out.append("# TYPE haystack_disk_ops_per_read gauge")
        out.append(f"haystack_disk_ops_per_read {disk / ok_reads if ok_reads else 0.0:.6f}")
        out.append("# TYPE haystack_disk_ops_per_store_fetch gauge")
        out.append(f"haystack_disk_ops_per_store_fetch {disk / fetches if fetches else 0.0:.6f}")
        hits, miss = c.get("haystack_cache_hits_total", 0), c.get("haystack_cache_misses_total", 0)
        out.append("# TYPE haystack_cache_hit_ratio gauge")
        out.append(f"haystack_cache_hit_ratio {hits / (hits + miss) if hits + miss else 0.0:.6f}")
        out.append("# TYPE haystack_read_latency_seconds summary")
        for q in (0.5, 0.9, 0.99):
            v = lat[min(len(lat) - 1, int(q * len(lat)))] if lat else 0.0
            out.append(f'haystack_read_latency_seconds{{quantile="{q}"}} {v:.6f}')
        out.append(f"haystack_read_latency_seconds_sum {lsum:.6f}")
        out.append(f"haystack_read_latency_seconds_count {lcount}")
        out.append("# TYPE haystack_read_duration_seconds histogram")
        for b, n in zip(BUCKETS, buckets):
            out.append(f'haystack_read_duration_seconds_bucket{{le="{b}"}} {n}')
        out.append(f'haystack_read_duration_seconds_bucket{{le="+Inf"}} {lcount}')
        out.append(f"haystack_read_duration_seconds_sum {lsum:.6f}")
        out.append(f"haystack_read_duration_seconds_count {lcount}")
        out.append("# TYPE haystack_store_up gauge")
        for n, br in STORE_BR.items():
            out.append(f'haystack_store_up{{store="{n}"}} {1 if br.ok() else 0}')
        out.append("# TYPE haystack_cache_up gauge")
        out.append(f"haystack_cache_up {1 if CACHE_BR.ok() else 0}")
        out.append("# TYPE haystack_under_replicated_photos gauge")
        out.append(f"haystack_under_replicated_photos {gauges.get('under_replicated', 0)}")
        return "\n".join(out) + "\n"


M = Metrics()

# ------------------------------------------------------------------ directory (PostgreSQL)
class DB:
    def __init__(self, dsn):
        self.pool = pool.ThreadedConnectionPool(1, 24, dsn, connect_timeout=2)

    @contextmanager
    def cursor(self):
        conn = self.pool.getconn()
        broken = False
        try:
            with conn.cursor() as cur:
                yield cur
            conn.commit()
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            broken = True
            raise
        except Exception:
            conn.rollback()
            raise
        finally:
            self.pool.putconn(conn, close=broken)


SCHEMA = """
CREATE TABLE IF NOT EXISTS photos (
    id             TEXT PRIMARY KEY,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted        BOOLEAN NOT NULL DEFAULT false,
    replicas       TEXT[]  NOT NULL,
    pending_delete TEXT[]  NOT NULL DEFAULT '{}',
    width INT, height INT, full_bytes INT, thumb_bytes INT
);
CREATE INDEX IF NOT EXISTS photos_repair_idx ON photos (created_at) WHERE NOT deleted;
"""
db = None


def init_db():
    global db
    for attempt in range(60):
        try:
            db = DB(PG_DSN)
            with db.cursor() as cur:
                cur.execute(SCHEMA)
            return
        except Exception as e:  # postgres still starting
            log.warning("waiting for directory: %s", e)
            time.sleep(1)
    raise RuntimeError("directory unavailable")


# ------------------------------------------------------------------ caches (Redis / Valkey)
rc = redis.Redis.from_url(CACHE_URL, socket_connect_timeout=0.3, socket_timeout=0.5)
rd = redis.Redis.from_url(DIRCACHE_URL, socket_connect_timeout=0.3, socket_timeout=0.5)


def cache_get(key):
    if not CACHE_BR.ok():
        return None
    try:
        v = rc.get(key)
        CACHE_BR.succeed()
        return v
    except redis.RedisError:
        CACHE_BR.fail()
        M.inc("haystack_cache_errors_total")
        return None


def cache_set(key, val):
    if CACHE_BR.ok() and len(val) <= CACHE_MAX_ITEM:
        try:
            rc.set(key, val, ex=PHOTO_TTL)
        except redis.RedisError:
            CACHE_BR.fail()


def cache_del(*keys):
    try:
        rc.delete(*keys)
    except redis.RedisError:
        CACHE_BR.fail()


def dir_get(key):
    if not DIRCACHE_BR.ok():
        return None
    try:
        v = rd.get(key)
        DIRCACHE_BR.succeed()
        return v
    except redis.RedisError:
        DIRCACHE_BR.fail()
        return None


def dir_setnx(key, val, ttl):  # readers only ever fill with NX so they can never undo a delete tombstone
    if DIRCACHE_BR.ok():
        try:
            rd.set(key, val, ex=ttl, nx=True)
        except redis.RedisError:
            DIRCACHE_BR.fail()


def dir_set(key, val, ttl):
    try:
        rd.set(key, val, ex=ttl)
    except redis.RedisError:
        DIRCACHE_BR.fail()


def dir_del(key):
    try:
        rd.delete(key)
    except redis.RedisError:
        DIRCACHE_BR.fail()


def dir_lookup(pid):
    key = f"d:{pid}"
    raw = dir_get(key)
    if raw is not None:
        M.inc("haystack_dir_cache_hits_total")
        return json.loads(raw)
    M.inc("haystack_dir_cache_misses_total")
    with db.cursor() as cur:
        cur.execute("SELECT deleted, replicas FROM photos WHERE id=%s", (pid,))
        row = cur.fetchone()
    if row is None:
        rec, ttl = {"missing": True}, 10
    else:
        rec, ttl = {"deleted": row[0], "replicas": row[1]}, DIR_TTL
    dir_setnx(key, json.dumps(rec), ttl)
    return rec


# ------------------------------------------------------------------ stores
HTTP = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=64)
HTTP.mount("http://", adapter)
TIMEOUT = (1.0, 5.0)
POOL = ThreadPoolExecutor(max_workers=32)


def store_put(name, pid, size, data):
    r = HTTP.put(f"{STORES[name]}/needle/{pid}_{size}", data=data, timeout=TIMEOUT)
    return r.status_code == 201


def store_delete(name, pid, size):
    r = HTTP.delete(f"{STORES[name]}/needle/{pid}_{size}", timeout=TIMEOUT)
    return r.status_code in (200, 204)


def fetch_from_stores(pid, size, replicas, count=True):
    key = f"{pid}_{size}"
    order = [r for r in replicas if r in STORES]
    random.shuffle(order)
    order.sort(key=lambda n: 0 if STORE_BR[n].ok() else 1)  # stores known to be down go last
    for i, name in enumerate(order):
        try:
            r = HTTP.get(f"{STORES[name]}/needle/{key}", timeout=TIMEOUT)
        except requests.RequestException:
            STORE_BR[name].fail()
            M.inc("haystack_store_failovers_total")
            continue
        if r.status_code == 200:
            STORE_BR[name].succeed()
            if count:
                M.inc("haystack_store_fetches_total")
                M.inc("haystack_store_disk_ops_total", int(r.headers.get("X-Disk-Ops", "1")))
            return r.content, name
        if r.status_code != 404:
            STORE_BR[name].fail()
        M.inc("haystack_store_failovers_total")
    return None, None


# ------------------------------------------------------------------ image processing
def _encode(im, q):
    buf = io.BytesIO()
    im.save(buf, "WEBP", quality=q, method=4)
    return buf.getvalue()


def make_variants(body):
    im = Image.open(io.BytesIO(body))
    im.load()
    has_alpha = "A" in im.getbands() or "transparency" in im.info
    im = im.convert("RGBA" if has_alpha else "RGB")
    w, h = im.size
    if max(w, h) > FULL_MAX:
        im.thumbnail((FULL_MAX, FULL_MAX), Image.LANCZOS)
    full = _encode(im, 85)
    side = max(8, min(THUMB_MAX, max(im.size) // 2))  # thumbnail is always <= half the full size
    tim = im.copy()
    tim.thumbnail((side, side), Image.LANCZOS)
    thumb = _encode(tim, 70)
    while len(thumb) >= len(full) and max(tim.size) > 1:  # guarantee "thumb smaller than full"
        tim = tim.resize((max(1, tim.width // 2), max(1, tim.height // 2)))
        thumb = _encode(tim, 60)
    return {"full": full, "thumb": thumb}, (w, h)


# ------------------------------------------------------------------ operations
def do_upload(body):
    try:
        variants, (w, h) = make_variants(body)
    except Exception:
        return JSONResponse({"error": "body is not a valid image"}, status_code=400)
    pid = uuid.uuid4().hex

    def write_replica(name):
        try:
            ok = all(store_put(name, pid, s, variants[s]) for s in SIZES)
            if ok:
                STORE_BR[name].succeed()
            return name if ok else None
        except requests.RequestException:
            STORE_BR[name].fail()
            return None

    futs = [POOL.submit(write_replica, n) for n in STORES]
    replicas = [r for r in (f.result() for f in futs) if r]
    if not replicas:
        return JSONResponse({"error": "no store available"}, status_code=503)
    try:
        with db.cursor() as cur:
            cur.execute(
                "INSERT INTO photos (id, replicas, width, height, full_bytes, thumb_bytes) VALUES (%s,%s,%s,%s,%s,%s)",
                (pid, replicas, w, h, len(variants["full"]), len(variants["thumb"])),
            )
    except psycopg2.Error:
        for n in replicas:  # never leave needles the directory does not know about
            for s in SIZES:
                try:
                    store_delete(n, pid, s)
                except requests.RequestException:
                    pass
        return JSONResponse({"error": "directory unavailable"}, status_code=503)
    M.inc("haystack_uploads_total")
    if len(replicas) < len(STORES):
        log.warning("photo %s written to %s only; repair loop will add the rest", pid, replicas)
    return JSONResponse({"id": pid}, status_code=201)


def do_read(pid, size):
    t0 = time.perf_counter()
    status = 503
    try:
        try:
            rec = dir_lookup(pid)
        except psycopg2.Error:
            return JSONResponse({"error": "directory unavailable"}, status_code=503)
        if rec.get("missing") or rec.get("deleted"):
            status = 404
            return JSONResponse({"error": "not found"}, status_code=404)
        ck = f"p:{pid}:{size}"
        data = cache_get(ck)
        if data is not None:
            M.inc("haystack_cache_hits_total")
            status = 200
            return Response(data, media_type="image/webp", headers={"X-Cache": "HIT"})
        M.inc("haystack_cache_misses_total")
        data, name = fetch_from_stores(pid, size, rec["replicas"])
        if data is None:
            return JSONResponse({"error": "no replica available"}, status_code=503)
        cache_set(ck, data)
        status = 200
        return Response(data, media_type="image/webp", headers={"X-Cache": "MISS", "X-Store": name})
    finally:
        M.inc(f"reads_{status}")
        M.observe(time.perf_counter() - t0)


def do_delete(pid):
    try:
        with db.cursor() as cur:
            cur.execute("SELECT deleted, replicas FROM photos WHERE id=%s FOR UPDATE", (pid,))
            row = cur.fetchone()
            if row is None:
                return JSONResponse({"error": "not found"}, status_code=404)
            if not row[0]:
                cur.execute("UPDATE photos SET deleted=true, pending_delete=replicas WHERE id=%s", (pid,))
            replicas = row[1]
    except psycopg2.Error:
        return JSONResponse({"error": "directory unavailable"}, status_code=503)
    # 1) the directory already says "deleted"; 2) make every cache agree; 3) reclaim the bytes.
    dir_set(f"d:{pid}", json.dumps({"deleted": True, "replicas": replicas}), DIR_TTL)
    cache_del(*[f"p:{pid}:{s}" for s in SIZES])
    purge_needles(pid, replicas)
    M.inc("haystack_deletes_total")
    return Response(status_code=204)


def purge_needles(pid, stores):
    def one(name):
        try:
            if all(store_delete(name, pid, s) for s in SIZES):
                with db.cursor() as cur:
                    cur.execute("UPDATE photos SET pending_delete=array_remove(pending_delete,%s) WHERE id=%s", (name, pid))
        except (requests.RequestException, psycopg2.Error):
            STORE_BR[name].fail()  # stays in pending_delete; the repair loop retries

    for f in [POOL.submit(one, n) for n in stores if n in STORES]:
        f.result()


# ------------------------------------------------------------------ background repair
def repair_once():
    with db.cursor() as cur:
        cur.execute("SELECT count(*) FROM photos WHERE NOT deleted AND cardinality(replicas) < %s", (len(STORES),))
        M.gauges["under_replicated"] = cur.fetchone()[0]
        cur.execute(
            "SELECT id, replicas FROM photos WHERE NOT deleted AND cardinality(replicas) < %s ORDER BY created_at LIMIT 50",
            (len(STORES),),
        )
        todo = cur.fetchall()
        cur.execute("SELECT id, pending_delete FROM photos WHERE deleted AND cardinality(pending_delete) > 0 LIMIT 50")
        dels = cur.fetchall()
    for pid, reps in todo:
        for target in [s for s in STORES if s not in reps]:
            if not STORE_BR[target].ok():
                continue
            try:
                blobs = {}
                for size in SIZES:
                    data, _ = fetch_from_stores(pid, size, reps, count=False)
                    if data is None:
                        raise RuntimeError("source replica unavailable")
                    blobs[size] = data
                if not all(store_put(target, pid, s, blobs[s]) for s in SIZES):
                    raise RuntimeError("put failed")
                with db.cursor() as cur:
                    cur.execute(
                        "UPDATE photos SET replicas=array_append(replicas,%s) WHERE id=%s AND NOT deleted AND NOT (%s = ANY(replicas))",
                        (target, pid, target),
                    )
                    updated = cur.rowcount
                if updated == 0:  # photo was deleted while we copied: do not leave an orphan needle
                    for s in SIZES:
                        store_delete(target, pid, s)
                else:
                    dir_del(f"d:{pid}")
                    M.inc("haystack_repairs_total")
                    log.info("repaired %s -> %s", pid, target)
            except (requests.RequestException, RuntimeError, psycopg2.Error) as e:
                STORE_BR[target].fail()
                log.debug("repair of %s on %s failed: %s", pid, target, e)
    for pid, pending in dels:
        purge_needles(pid, pending)
    if todo or dels:  # refresh the gauge so it reflects the repairs we just did
        with db.cursor() as cur:
            cur.execute("SELECT count(*) FROM photos WHERE NOT deleted AND cardinality(replicas) < %s", (len(STORES),))
            M.gauges["under_replicated"] = cur.fetchone()[0]


def repair_loop():
    while True:
        time.sleep(REPAIR_INTERVAL)
        try:
            repair_once()
        except Exception as e:
            log.warning("repair pass failed: %s", e)


# ------------------------------------------------------------------ HTTP API
app = FastAPI(title="Haystack", docs_url=None, redoc_url=None, openapi_url=None)


@app.on_event("startup")
def startup():
    import anyio.to_thread

    anyio.to_thread.current_default_thread_limiter().total_tokens = 64
    init_db()
    threading.Thread(target=repair_loop, daemon=True).start()
    log.info("haystack web ready; stores=%s", STORES)


@app.post("/photos")
async def upload(request: Request):
    body = await request.body()
    if not body or len(body) > MAX_UPLOAD:
        return JSONResponse({"error": "empty or too large"}, status_code=400)
    return await run_in_threadpool(do_upload, body)


@app.get("/photos/{pid}")
def read(pid: str, size: str = "full"):
    if size not in SIZES:
        return JSONResponse({"error": "size must be full or thumb"}, status_code=400)
    return do_read(pid, size)


@app.delete("/photos/{pid}")
def delete(pid: str):
    return do_delete(pid)


def _check_store(name):
    try:
        return HTTP.get(f"{STORES[name]}/healthz", timeout=(0.5, 1.0)).status_code == 200
    except requests.RequestException:
        return False


@app.get("/healthz")
def healthz():
    try:
        with db.cursor() as cur:
            cur.execute("SELECT 1")
    except Exception:
        return PlainTextResponse("directory down", status_code=503)
    if any(f.result() for f in [POOL.submit(_check_store, n) for n in STORES]):
        return PlainTextResponse("ok")
    return PlainTextResponse("no store reachable", status_code=503)


@app.get("/metrics")
def metrics():
    return PlainTextResponse(M.render(), media_type="text/plain; version=0.0.4")
