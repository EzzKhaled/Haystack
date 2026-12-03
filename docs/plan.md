# Haystack Lab — Implementation Plan

Based on `docs/arch.md` plus the review fixes. Deadline: **1/12/2026** (late = −25%).
Each subtask lists its scope, the review fixes it absorbs, and a "Done when" check.
Order matters: later tasks build on earlier ones. Tasks marked **(parallel)** can be done by another teammate at the same time.

---

## Design decisions locked by the review

These override or clarify `arch.md`:

| # | Decision |
|---|---|
| D1 | **Needle CRC32 covers `Data` only** (not Flags), so delete-in-place never invalidates a checksum. |
| D2 | **Write quorum W ≥ 1**: upload succeeds if at least one replica acks; each missed replica gets a `pending_repairs` row. Same rule for deletes. |
| D3 | **Circuit breaker per store** in `app`: after 3 consecutive failures, mark the store down for 5 s and skip it; probe `/healthz` to close. |
| D4 | **Delete-safe cache backfill**: on DELETE, `SET del:{id} 1 EX 60` in `cache1`; backfill skips `SET` if `del:{id}` exists or directory says `deleted`. Photo keys get `EX 3600`. |
| D5 | **Compaction** runs under the volume lock for the final step, re-applies RAM tombstones to the new index, and drops orphan needles (no live directory row). Admin-triggered only. |
| D6 | **Image encoding**: pure-Go WebP encoder (`github.com/gen2brain/webp`), no cgo. Fallback if it fails: `chai2010/webp` (cgo) with a build stage that installs `libwebp-dev`. |
| D7 | **Volumes**: seeded in Postgres by `init.sql` (`volume_id=1`, replicas `store1,store2`); stores auto-create `haystack_<vid>.dat/.idx` on first write. A volume becomes `read_only` at 1 GB and the next one is used. |
| D8 | **DELETE of an unknown id returns 404**; DELETE of an existing id returns 204. |
| D9 | **One `fsync` per upload** (both needles appended, then one fsync). |
| D10 | Metrics go through **Prometheus + Grafana** containers; `app` `/metrics` also re-exports store disk-op and read counters so the front end shows disk ops per read. |

---

## Repo layout (target)

```
/docker-compose.yml        /haystack.env        /README.md
/nginx/nginx.conf
/app/      (Go: API, transcoding, cache, directory client, failover, repair worker, metrics)
/store/    (Go: volume files, index, recovery, compaction, internal HTTP API)
/directory/init.sql
/monitoring/prometheus.yml  /monitoring/grafana/ (datasource + dashboard JSON)
/scripts/  (failure tests, load generator, haystack_check.py)
/docs/     (arch.md, plan.md, report)
```

---

## Phase 0 — Setup

### T0. Fix `arch.md` and set up the skeleton — ✅ DONE
- Apply D1–D10 to `docs/arch.md` (CRC scope, write quorum, circuit breaker, `del:{id}` tombstone, compaction fix, volume lifecycle, metrics topology with Prometheus/Grafana).
- Create the repo layout, a Go module for `app` and `store` (or one module with two `cmd/`), `.gitignore`, and download `haystack_check.py` into `scripts/`.
- **Decide the encoder now (D6)**: a 10-line Go test that encodes a PNG to WebP inside `golang:alpine`.
- **Done when:** the WebP spike works in Docker and `arch.md` reflects the decisions.

---

## Phase 1 — Store (the core, own code)

### T1. Volume and needle format — ✅ DONE
- Superblock (16 B), needle write/read with header/footer magic, cookie, key, alt key, flags, size, data, CRC32 over `Data` (D1), 8-byte padding.
- 25-byte `.idx` record encode/decode.
- Unit tests: round-trip a needle, detect a bad CRC, detect a torn needle.
- **Done when:** `go test ./store/...` passes for the format.

### T2. Store engine: in-memory index, append, read, delete — ✅ DONE
- `map[(Key,AltKey)]IndexEntry` behind `sync.RWMutex`; FDs held open.
- `Put` (append both needles, one fsync (D9), update map, append to `.idx`), `Get` (map lookup + **one `pread`**, verify magic/cookie/flags/CRC), `Delete` (map flag, `pwrite` flag byte, fsync, append tombstone to `.idx`).
- Counters: `store_reads_total`, `store_disk_ops_total`.
- **Done when:** unit tests show that a read does exactly 1 disk op and that a deleted key returns not-found.

### T3. Startup recovery
- Replay `.idx` (later records win, truncate a partial trailing record), then scan the `.dat` tail from `lastValidEnd`, re-index orphan needles, and truncate a torn tail.
- Readiness flag flips only after recovery.
- **Done when:** tests pass for kill-mid-write (truncated `.dat`, missing `.idx` records) and for a restart that keeps deletes deleted.

### T4. Store HTTP service
- `PUT /internal/volumes/{vid}/photos/{id}` (both variants plus cookie), `GET …?size=&cookie=`, `DELETE …`, `GET /healthz` (200 only after recovery), `GET /metrics`, `POST /admin/compact/{vid}` (T11).
- Auto-create volumes (D7). Dockerfile (multi-stage, static binary, supports a `-healthcheck` flag).
- **Done when:** the container runs, and `curl` put/get/delete work against it.

---

## Phase 2 — Directory and caches (parallel with Phase 1)

### T5. Directory (Postgres) **(parallel)**
- `init.sql`: `photos(id BIGINT PK, volume_id, cookie, deleted BOOL, created_at)`, `volumes(volume_id PK, replicas TEXT[], read_only BOOL, size_bytes)`, `pending_repairs(id, photo_id, volume_id, store, op, created_at)`; seed volume 1 (D7).
- Go directory client in `app`: get meta, get volume, pick a writable volume, insert photo, mark deleted, enqueue/dequeue repairs.
- **Done when:** the client's integration tests pass against the Postgres container.

### T6. Cache layer **(parallel)**
- `go-redis/v9` clients for `cache1` and `dir_cache`: 150 ms timeouts, `MaxRetries: 0`, every error treated as a miss.
- `cache1`: `photo:{id}:{size}` with `EX 3600`; `del:{id}` tombstone (D4).
- `dir_cache`: `meta:{id}`, `vol:{vid}` read-through with best-effort backfill.
- Redis flags from `arch.md` (no persistence, maxmemory, `allkeys-lru`).
- **Done when:** with Redis stopped, the client returns a miss within 200 ms and doesn't error.

---

## Phase 3 — App (API gateway)

### T7. Upload path: `POST /photos`
- Validate `Content-Type: image/png`; decode, resize thumbnail (for example max 256 px) with `golang.org/x/image/draw`, encode full and thumb as WebP (D6); assert `len(thumb) < len(full)`.
- Random 64-bit id (returned as a string) and 32-bit cookie; pick a writable volume; PUT to both replicas in parallel; **W ≥ 1** (D2), logging the missed replica to `pending_repairs`; then commit to Postgres; return `201 {"id": "..."}`.
- **Done when:** an upload stores both variants on both stores and returns 201.

### T8. Read path: `GET /photos/{id}?size=`
- `cache1` lookup, then a hit or miss counter, then `singleflight`, then directory (via `dir_cache`), returning 404 if missing or deleted.
- Replica selection: round-robin plus the circuit breaker (D3); 500 ms connect / 1 s read timeout; fail over on error, 5xx, or a stale 404; enqueue a read-repair.
- Backfill the cache unless `del:{id}` is set (D4). `Content-Type: image/webp`.
- Latency histogram `haystack_read_latency_seconds`.
- **Done when:** a hit returns 200 with 0 store calls; with one store stopped, reads still return 200.

### T9. Delete path: `DELETE /photos/{id}`
- Unknown id returns 404 (D8). Mark deleted in Postgres, send DELETE to both stores (W ≥ 1, missed ones to `pending_repairs`), then `DEL photo:{id}:*`, `SET del:{id}` (D4), `DEL meta:{id}`. Return 204.
- **Done when:** a warm-cache read followed by DELETE gives 404 for both sizes.

### T10. Health, metrics and the repair worker
- `/healthz`: Postgres reachable and at least one store ready.
- `/metrics`: `haystack_cache_hits_total`, `haystack_cache_misses_total`, the latency histogram, plus `haystack_store_disk_ops_total` / `haystack_store_reads_total`, aggregated by scraping the stores' `/metrics` (D10).
- Background worker: every 2 s, for stores whose `/healthz` is 200, replay `pending_repairs` (copy needles from a healthy replica, or re-send deletes) and delete the rows.
- **Done when:** after stopping store1, uploading, and restarting store1, the photo is readable from store1 directly.

---

## Phase 4 — Space reclamation

### T11. Compaction (admin-triggered)
- `POST /admin/compact/{vid}` on the store: copy live needles to `.dat.new` / `.idx.new`, fsync, then under the volume lock: catch up appends, **re-apply tombstones (D5)**, rename, swap FDs and the map.
- Orphan removal: the store asks `app` or the directory for the live id list, or simply skip orphan removal and document it.
- **Done when:** after deleting half the photos and compacting, the `.dat` size drops and every live photo still reads correctly.

---

## Phase 5 — Deployment

### T12. nginx and Compose
- `nginx.conf`: listen 8080, `client_max_body_size 20m`, `proxy_read_timeout 10s`, proxy everything to `app`.
- `docker-compose.yml`: services `nginx, app, cache1, dir_cache, directory, store1, store2, prometheus, grafana`, each with a `container_name`, one named volume per stateful node, network `haystack_net`, **a healthcheck on every service**, `depends_on: service_healthy`, and memory limits (total under 4 GB).
- `haystack.env` as in `arch.md`.
- **Done when:** `docker compose up -d --build --wait` succeeds from a clean clone.

### T13. Run the course check
- `python3 scripts/haystack_check.py --base http://localhost:8080 --stores store1,store2 --cache cache1 --network haystack_net --json result.json`
- Fix failures until **every check passes**: health, upload/read, unknown id, bulk, cache hits, concurrent, delete, restart all, kill store, kill cache, partition.
- **Done when:** the script exits 0. Commit `result.json`.

---

## Phase 6 — Failure scripts and observability

### T14. Our own failure-test script
- `scripts/failure_tests.sh` (or `.py`): seed photos, then:
  1. kill store1 → reads OK → restart → store1 rebuilds and serves its own copies;
  2. kill cache1 → reads OK with no errors;
  3. `docker network disconnect haystack_net store1` → reads OK → reconnect → repairs replay.
- Print pass/fail for each step.
- **Done when:** it runs green end to end.

### T15. Prometheus, Grafana and the graph **(parallel after T10)**
- `prometheus.yml` scrapes `app` and the stores; Grafana provisioned with a dashboard for hit rate, p50/p99 (`histogram_quantile`) and disk ops per read.
- `scripts/load.py`: steady read load while running T14 so the graph shows the failures.
- Export PNG screenshots for the report.
- **Done when:** the graph shows the hit-rate drop at the cache kill and the latency spike at the store kill.

---

## Phase 7 — Deliverables

### T16. README
- Prerequisites, the single command, running `haystack_check.py`, the failure script, Grafana URL and login, and the two-laptop setup (Tailscale / the same Wi-Fi with a split Compose file, if you demo it).

### T17. Report (write it yourselves; AI only for formatting)
1. Team names and IDs (3–4 members).
2. Design: host diagram plus read and write flows (from `arch.md`).
3. Answers to the 5 questions: copies and hosts; RAM contents and 1 disk op per read; caches on delete (D4); restart rebuild (T3); compaction (T11).
4. Trade-offs: W=1 vs W=2, Postgres/app/nginx as single points of failure, store-first write ordering and orphans, look-aside vs read-through caching, comparison with the Haystack paper (no CDN, logical volumes, cookie), and what a real network partition would change.
5. Failure-test results plus the Grafana graph with an interpretation.
6. Challenges.
7. AI tools used and what for (required).

### T18. Package
- Zip of the code, compose and Docker files, scripts and README (without the data volumes) plus the report PDF. Do a final run from a fresh clone.

---

## Suggested split for a 3–4 person team

| Member | Tasks |
|---|---|
| A | T1–T4, T11 (store) |
| B | T5, T6, T9, T10 (directory, caches, delete, repair) |
| C | T7, T8 (upload/read, transcoding, failover) |
| D (or shared) | T12–T15 (deployment, tests, metrics), then T16–T18 together |

Critical path: **T0 → T1 → T2 → T4 → T7/T8 → T12 → T13**. Everything else hangs off it.
