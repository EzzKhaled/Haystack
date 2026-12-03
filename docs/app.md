# The app (web tier / API gateway)

`cmd/app` + `app/...` implement tasks T7 to T10 of `docs/plan.md`. It is the only component the
outside world reaches (through NGINX) and it orchestrates the directory, both Redis caches and the stores.

| Package | Role |
|---|---|
| `cmd/app` | wiring, environment, graceful shutdown, `app -healthcheck` |
| `app/server` | HTTP API: upload, read, delete, `/healthz`, `/metrics`, `POST /admin/compact/{vid}` |
| `app/storeclient` | HTTP client for the stores: round-robin, per-store circuit breaker (D3), short timeouts |
| `app/repair` | background worker that replays `pending_repairs` (D2) |
| `app/metrics` | Prometheus text: cache hits/misses, read-latency histogram, re-exported store counters (D10) |
| `app/flight` | tiny singleflight: concurrent cold reads of one photo become one store fetch |

Already in the repo and used as they are: `app/imaging` (PNG to WebP), `app/cache` (cache1 and dir_cache), `app/directory`.

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `LISTEN` | `:8000` | listen address (NGINX proxies to `app:8000`) |
| `DATABASE_URL` | empty | PostgreSQL URL of the directory; empty = in-memory directory (local runs only) |
| `CACHE_ADDR` | `cache1:6379` | photo cache |
| `DIRCACHE_ADDR` | `dir_cache:6379` | directory cache |
| `STORE_URLS` | `http://store1:9001,http://store2:9002` | every store (used by `/healthz` and `/metrics`); volumes list their own replicas in the directory |
| `REPAIR_INTERVAL` | `2s` | repair worker period |

## What it does (matches `docs/arch.md`)

**Read** `GET /photos/{id}?size=full|thumb`: cache1 (hit = no directory, no disk) -> singleflight -> dir_cache/PostgreSQL
(`404` if unknown or deleted; ids that are not decimal numbers are `404`, D11) -> replicas in round-robin order with down stores last,
fail-over on error/timeout/5xx/stale `404` -> backfill cache1 only if no `del:{id}` tombstone exists (atomic Lua script in `app/cache`, D4).
If every reachable replica says 404 the app asks PostgreSQL directly, so a stale dir_cache row never turns a 404 into a 503.
A replica that answered 404 for a live photo gets a read-repair row.

**Write** `POST /photos` (`image/png` only, else `415`; invalid PNG `400`): transcode (full + thumb WebP, thumb strictly smaller) ->
writable volume -> PUT to every replica in parallel -> at least one ack (W >= 1, D2) else `503` -> insert the directory row ->
queue a `put` repair for each replica that missed it -> `201 {"id":"<decimal>"}`. A `507` from a store marks the volume read-only and the
next volume is tried (D7).
*Deviation from arch.md step 4/5:* the repair rows are written **after** the directory commit. Written before it, the worker could see a repair for a photo
that is not in the directory yet and drop it, and the replica would never be repaired.

**Delete** `DELETE /photos/{id}`: mark deleted in PostgreSQL (unknown or already deleted = `404`, D8) -> DELETE on every replica in parallel
(failures get a `delete` repair row) -> cache invalidation (`del:{id}` + both photo keys in one MULTI/EXEC, and the dir_cache row) -> `204`.

**Health** `/healthz`: `200` if PostgreSQL answers and at least one store answers `/healthz`.

**Metrics** `/metrics`: `haystack_cache_hits_total`, `haystack_cache_misses_total`, `haystack_read_latency_seconds` (histogram, use `histogram_quantile`
for p50/p99), `haystack_reads_total{status}`, `haystack_store_reads_total{store}` and `haystack_store_disk_ops_total{store}` (scraped from the stores at most once a second),
`haystack_disk_ops_per_read`, `haystack_store_up{store}`, `haystack_pending_repairs`, uploads/deletes/failovers/repairs.

**Admin** `POST /admin/compact/{vid}` compacts the volume on every replica. `?orphans=drop` also sends the directory's live ids so stores drop needles the
directory does not know; use it only while no uploads are running (an upload that is in flight has its needles on the stores before its directory row exists).

## Run and test

```bash
go test -race ./app/...                       # includes integration tests against REAL store servers, Redis (miniredis) and the in-memory directory
go build -o app ./cmd/app && DATABASE_URL= ./app   # local run with an in-memory directory (needs the stores and two Redis servers)
python3 scripts/haystack_check.py --base http://localhost:8080 --stores store1,store2 --cache cache1 --network haystack_net --json result.json
```

The integration tests (`app/server/server_test.go`) cover: upload/read/delete contract, thumb smaller than full, cache hits, unknown/non-numeric ids,
store killed (reads continue, writes and deletes succeed, restart + repair worker heals), cache killed (no errors, fast), directory down,
`/healthz` rules, stale dir_cache after a delete, 40 concurrent cold reads, required metrics, admin compaction.

## For the deployment owner (compose / nginx)

```yaml
  app:
    build: {context: ., dockerfile: cmd/app/Dockerfile}
    container_name: app
    environment:
      DATABASE_URL: postgres://haystack:haystack@directory:5432/haystack   # match the directory service's credentials
      CACHE_ADDR: cache1:6379
      DIRCACHE_ADDR: dir_cache:6379
      STORE_URLS: http://store1:9001,http://store2:9002
    depends_on:
      directory: {condition: service_healthy}
      cache1: {condition: service_healthy}
      dir_cache: {condition: service_healthy}
      store1: {condition: service_healthy}
      store2: {condition: service_healthy}
    healthcheck: {test: ["CMD", "app", "-healthcheck"], interval: 3s, timeout: 3s, retries: 20}
    mem_limit: 512m
    networks: [haystack_net]
```

```nginx
server {
    listen 8080;
    client_max_body_size 20m;
    resolver 127.0.0.11 valid=5s ipv6=off;
    location / {
        set $up http://app:8000;
        proxy_pass $up;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_connect_timeout 2s;
        proxy_read_timeout 10s;
    }
}
```

## Be ready to explain

1. **Why store first, directory second?** The directory never points at missing data; a crash in between leaves an orphan needle (reclaimed by compaction with `orphans=drop`).
2. **How does a delete stay deleted despite caches?** Directory tombstone first; cache1 gets `del:{id}` and the keys removed atomically; backfill is an atomic "set unless tombstone"; dir_cache row evicted; all TTLs bounded.
3. **What does a dead store cost?** At most 3 failed requests; then its breaker is open for 5 s and it is tried last. After the cooldown one `/healthz` probe decides.
4. **What if cache1 or dir_cache is down?** Every Redis call has a 150 ms timeout and no retry; errors are misses. Reads get slower, never fail.
5. **What do missed writes/deletes do?** `pending_repairs` rows; the worker replays them when the store's `/healthz` is `200` again (put = copy from a healthy replica, delete = re-send tombstone).
6. **What coalesces concurrent cold reads?** `app/flight`: one fetch per `photo:{id}:{size}`.
