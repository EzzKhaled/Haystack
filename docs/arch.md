# Haystack Photo Storage System — Final Architecture & Request Paths

## 1. System Topology (7 core containers + Prometheus/Grafana on `haystack_net`)

```text
                    Client / haystack_check.py
                                │
        HTTP :8080 (POST / GET / DELETE /healthz /metrics)
                                ▼
                         ┌─────────────┐
                         │    nginx    │  (Reverse Proxy, :8080)
                         └──────┬──────┘
                                ▼
                         ┌─────────────┐
                         │     app     │  (Go API Gateway & Orchestrator)
                         │ singleflight│  (go-redis/v9, PNG -> WebP/AVIF)
                         └──┬───┬───┬──┘
                            │   │   │
        ┌───────────────────┘   │   └───────────────────────┐
        │ (Look-Aside)          │ (Metadata)                │ (Read miss / Write / Delete)
        ▼                       ▼                           ▼
 ┌─────────────┐         ┌─────────────┐         ┌─────────────────────┐
 │   cache1    │         │  dir_cache  │         │  store1  │  store2  │
 │  (Redis 8)  │         │  (Redis 8)  │         │     (Custom Go)     │
 │ photo bytes │         │  meta/vols  │         │  haystack_<v>.dat   │
 └─────────────┘         └──────┬──────┘         │  haystack_<v>.idx   │
                                │ (Miss / Write) │  RAM Map + Open FDs │
                                ▼                └─────────────────────┘
                         ┌─────────────┐           (Isolated Docker
                         │  directory  │            Volumes per Node)
                         │ (PostgreSQL)│
                         └─────────────┘
```

### Component Breakdown

| Container | Role | Image / Stack | State & Configuration |
| :--- | :--- | :--- | :--- |
| `nginx` | Web Front End / Proxy | `nginx:alpine` | Stateless; single entry point on `:8080` (no CDN), proxies all traffic to `app`. |
| `app` | API Gateway & Orchestrator | Custom **Go** (`go-redis/v9`) | Stateless; transcodes PNG to `full`/`thumb` WebP or AVIF, runs look-aside caching, `singleflight` coalescing, replica failover, timeouts, and Prometheus `/metrics`. |
| `cache1` | Photo Cache (`CACHE_CONTAINER`) | `redis:8-alpine` | Ephemeral LRU (`--save "" --appendonly no --maxmemory 256mb --maxmemory-policy allkeys-lru`); stores `photo:{id}:{size} -> image bytes`. |
| `dir_cache` | Directory Cache | `redis:8-alpine` | Ephemeral LRU (`--save "" --appendonly no --maxmemory 64mb --maxmemory-policy allkeys-lru`); stores `meta:{id}` and `vol:{vid}`. |
| `directory` | Metadata Store | `postgres:alpine` | Persistent volume (`pg_data`); tables `photos(id, volume_id, cookie, deleted)`, `volumes(volume_id, replicas, read_only)`, and `pending_repairs`. |
| `store1`, `store2` | Photo Stores (`STORE_CONTAINERS`) | Custom **Go** Store | Isolated persistent volumes (`store1_data`, `store2_data`); each holds paired `.dat` + `.idx` files, permanently open FDs, and a RAM hash map. Exposes `/metrics` (`haystack_store_reads_total`, `haystack_store_disk_ops_total`). |
| `prometheus` | Metrics scraper | `prom/prometheus` | Scrapes `app` and both stores every 5 s; short retention (e.g. 2 h) to stay inside the disk budget. |
| `grafana` | Dashboards | `grafana/grafana` | Provisioned datasource + dashboard: cache hit rate, read p50/p99, disk ops per read. Source of the report graph. |

### Locked Design Decisions (from review)

| # | Decision |
| :--- | :--- |
| D1 | Needle CRC32 covers `Data` only. |
| D2 | Write quorum **W ≥ 1**: uploads and deletes succeed if at least one replica acks; each missed replica gets a `pending_repairs` row. |
| D3 | Per-store **circuit breaker** in `app`: 3 consecutive failures → store marked down for 5 s, then a `/healthz` probe closes it. |
| D4 | Delete-safe cache: DELETE sets `del:{id}` (`EX 60`) in `cache1`; backfill skips `SET` if `del:{id}` exists. Photo keys carry `EX 3600`. |
| D5 | Compaction re-applies RAM tombstones under the volume lock before the swap and drops orphan needles. Admin-triggered. |
| D6 | WebP encoding with pure-Go `github.com/gen2brain/webp` (no cgo). Thumbnail max side 256 px. |
| D7 | Volumes seeded in `init.sql`; stores auto-create `.dat`/`.idx` on first write; a volume turns `read_only` at 1 GiB. |
| D8 | `DELETE` of an unknown id → `404`; of an existing id → `204`. |
| D9 | One `fsync` per upload (both needles appended, then a single `fsync`). |
| D11 | Any id that is not a valid decimal `uint64` (e.g. `no-such-photo-123`, used by `haystack_check.py`) is treated as unknown → `404`, never `400`. |
| D10 | `app` `/metrics` re-exports store read/disk-op counters so the front end shows disk ops per read; Prometheus + Grafana produce the graph. |

---

## 2. Store Storage Layout (`.dat` Volume + `.idx` Index)

Each physical volume consists of `/hay/haystack_<vid>.dat` and `/hay/haystack_<vid>.idx`. Both begin with a **16-byte Superblock** (`Magic 4B | Version 2B | Reserved 2B | VolumeID 8B`), aligning all subsequent records to 8-byte boundaries.

### Volume File Needle Format (`/hay/haystack_<vid>.dat`)

| Offset | Field | Type | Bytes | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `+0` | `HeaderMagic` | `uint32` | 4 | Start-of-needle alignment marker |
| `+4` | `Cookie` | `uint32` | 4 | Upload token validated on reads |
| `+8` | `Key` | `uint64` | 8 | Unique `photo_id` |
| `+16` | `AltKey` | `uint32` | 4 | Variant (`0 = full`, `1 = thumb`) |
| `+20` | `Flags` | `uint8` | 1 | `0x00 = live`, `0x01 = deleted` |
| `+21` | `Size` | `uint32` | 4 | Byte length of `Data` |
| `+25` | `Data` | `[]byte` | `Size` | Encoded WebP/AVIF image bytes |
| `+25+Size` | `FooterMagic` | `uint32` | 4 | End-of-needle completeness marker |
| `+29+Size` | `Checksum` | `uint32` | 4 | CRC32 (IEEE) over `Data` **only** — `Flags` is excluded so an in-place delete never invalidates the checksum |
| `+33+Size` | `Padding` | `[]byte` | `0–7` | Zero padding so `AlignedLen = ((33 + Size + 7) / 8) * 8` |

### Companion Index Record Format (`/hay/haystack_<vid>.idx`, 25 bytes fixed)

| Offset | Field | Type | Bytes | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `+0` | `Key` | `uint64` | 8 | Unique `photo_id` |
| `+8` | `AltKey` | `uint32` | 4 | Variant (`0 = full`, `1 = thumb`) |
| `+12` | `Flags` | `uint8` | 1 | `0x00 = live`, `0x01 = deleted` (tombstone) |
| `+13` | `Offset` | `int64` | 8 | Needle starting byte offset in `.dat` |
| `+21` | `Size` | `uint32` | 4 | Byte length of `Data` in `.dat` |

### In-Memory State (Per Store Node)
* Open file descriptors for every local `.dat` and `.idx` file from startup until shutdown.
* `map[NeedleKey]IndexEntry` mapping `(Key, AltKey) -> (Flags, Size, Offset)` protected by a `sync.RWMutex`.

---

## 3. Request Paths

### Read Path (`GET /photos/{id}?size=full|thumb`)
1. **Ingress:** `nginx` (`:8080`) proxies the request to `app`, starting the read-latency timer.
2. **Photo Cache Lookup (`cache1`):** `app` runs `GET photo:{id}:{size}` (100–200 ms timeout, `MaxRetries: 0`).
   * **Hit:** Increment `haystack_cache_hits_total`, record latency, and return `200` with image bytes (**0 disk I/Os**).
   * **Miss or Redis unreachable:** Increment `haystack_cache_misses_total` and proceed without failing the request.
3. **Request Coalescing:** `app` enters `singleflight.Group` keyed by `photo:{id}:{size}` so concurrent cold reads coalesce into one Store fetch.
4. **Directory Resolution (`dir_cache` → `directory`):** `app` looks up `meta:{id}` (`volume_id`, `cookie`, `deleted`) and `vol:{volume_id}` (`["http://store1:9001", "http://store2:9002"]`) in `dir_cache`, falling back to `directory` (PostgreSQL) on miss or Redis error and backfilling `dir_cache` best-effort. If missing or `deleted = true`, return `404`.
5. **Store Fetch & Failover (`store1` / `store2`):**
   * `app` selects a replica round-robin, skipping any replica whose circuit breaker is open (D3), and calls `GET /internal/volumes/{vid}/photos/{id}?size={size}&cookie={cookie}` (500 ms connect / 1 s read timeout).
   * Store resolves `(Key, AltKey)` in its **RAM hash map** (**0 disk I/Os**); returns `404` if missing or `Flags == 0x01`.
   * Store executes **1 `pread`** of `AlignedLen` bytes at `Offset` on its open `.dat` FD, verifies `HeaderMagic`, `FooterMagic`, `Cookie`, `Flags == 0x00`, and `Checksum`, increments `haystack_store_disk_ops_total`, and returns `Data`.
   * On network error, timeout, `5xx`, or stale-replica `404` (when PostgreSQL says `deleted = false`), `app` fails over to the other replica (and schedules async read-repair if a replica was missing a live needle).
6. **Cache Backfill & Response:** `app` checks `EXISTS del:{id}` on `cache1`; if absent it executes a best-effort `SET photo:{id}:{size} <bytes> EX 3600` (ignoring errors if `cache1` is down). If the tombstone exists, a concurrent `DELETE` won the race and the backfill is skipped (D4). `app` records metrics and returns `200` with `Content-Type: image/webp`.

### Write Path (`POST /photos`, `Content-Type: image/png`)
1. **Transcode:** `app` decodes the PNG body and encodes `full` and `thumb` (max side 256 px) WebP variants (`len(thumb) < len(full)`) (D6).
2. **Allocate:** `app` generates a 64-bit `photo_id` and 32-bit `cookie`, and fetches a write-enabled (`read_only = false`) logical volume and its replicas (`[store1, store2]`) from `directory`. Volumes are seeded by `init.sql`; a Store creates the volume files on first write; a volume is marked `read_only` once it reaches 1 GiB (D7).
3. **Replicate to Stores (Parallel):** `app` sends both needles (`alt_key=0`, `alt_key=1`) to `store1` and `store2`. Under its volume write lock, each Store:
   * Appends both 8-byte-aligned needles to `.dat`, then calls a **single** `fsync` (D9).
   * Updates its RAM hash map `(Key, AltKey) -> (0x00, Size, Offset)`.
   * Appends the 25-byte records to `.idx` (no `fsync`; recovery rebuilds missing records from the `.dat` tail).
4. **Quorum (D2):** The upload proceeds if **at least one** replica acks. For each replica that failed or timed out, `app` inserts a `pending_repairs(photo_id, volume_id, store, op='put')` row. If **no** replica acks, `app` returns `503`.
5. **Metadata Commit:** `app` commits `(photo_id, volume_id, cookie, deleted=false)` to PostgreSQL (`directory`). *(Store-first ordering prevents dangling metadata rows; the cost is possible orphan needles if the commit fails, which compaction removes.)*
6. **Response:** `app` leaves `cache1` untouched (lazy look-aside) and returns `201` with `{"id": "<photo_id>"}` (the id is a decimal string).

### Delete Path (`DELETE /photos/{id}`)
1. **Directory Tombstone:** `app` looks up `(volume_id, replicas)` in `directory` (PostgreSQL). An unknown or already-deleted id returns `404` (D8). Otherwise it updates `deleted = true`.
2. **Store Tombstone (Parallel, W ≥ 1):** `app` sends `DELETE /internal/volumes/{vid}/photos/{id}` to `store1` and `store2` for both `full` and `thumb`. A replica that cannot be reached gets a `pending_repairs(op='delete')` row (D2); the directory tombstone already makes reads return `404`. Each reachable Store:
   * Marks `Flags = 0x01` in its RAM hash map.
   * Writes `0x01` at `Offset + 20` inside `.dat` via `pwrite` and calls `fsync`.
   * Appends a 25-byte tombstone record (`Flags = 0x01`, same `Key`, `AltKey`, `Offset`, `Size`) to `.idx`.
3. **Cache Invalidation:** `app` writes the tombstone `SET del:{id} 1 EX 60` (D4), evicts `photo:{id}:full` and `photo:{id}:thumb` from `cache1`, and evicts `meta:{id}` from `dir_cache` (best-effort if either Redis container is down; the `EX 3600` TTL bounds any staleness left by a failed eviction).
4. **Response:** `app` returns `204`.

### Health & Metrics Paths
* **`GET /healthz`:** Returns `200` when `app` can reach `directory` and at least one Store passes its readiness check.
* **`GET /metrics`:** Exposes Prometheus text metrics for `haystack_cache_hits_total`, `haystack_cache_misses_total`, the read-latency histogram `haystack_read_latency_seconds` (`p50`/`p99` via `histogram_quantile`), and the store counters `haystack_store_reads_total` / `haystack_store_disk_ops_total` re-exported from each store (labelled `store=`), so disk ops per read = `disk_ops_total / reads_total` (D10).

---

## 4. Recovery, Compaction & Deployment Contract

### Store Startup Recovery Path (`.idx` Replay + `.dat` Tail Scan)
1. Open `/hay/haystack_<vid>.dat`, validate the 16-byte Superblock, and set `lastValidEnd = 16`.
2. If `/hay/haystack_<vid>.idx` exists and has a valid Superblock, stream sequential 25-byte records into the RAM hash map (later entries overwrite earlier ones so `Flags = 0x01` tombstones win). Track `lastValidEnd = max(lastValidEnd, Offset + AlignedLen)`. Truncate any trailing partial record (< 25 bytes) on `.idx`.
3. Seek to `lastValidEnd` in `.dat` and scan sequentially to EOF to recover orphan needles written before `.idx` flushed. For each needle passing `HeaderMagic`, `FooterMagic`, and CRC32 `Checksum`, update RAM, append the missing 25-byte record to `.idx`, and advance `lastValidEnd`.
4. If an incomplete or corrupt needle is encountered before EOF (torn write), call `Truncate(lastValidEnd)` on `.dat`.
5. Keep `.dat` and `.idx` FDs open and flip the Store's `/healthz` to `200`.

### Partition & Outage Recovery Path
* **Cache outage (`cache1` / `dir_cache`):** `app` times out within 100–200 ms and falls through to `directory` and Stores; `go-redis` auto-reconnects when Redis restarts and warms lazily.
* **Single Store outage/partition (`store1` down or disconnected):** Reads fail over to `store2` within 500 ms; after 3 consecutive failures the circuit breaker opens and `store1` is skipped entirely for 5 s, so later reads pay no timeout (D3). Writes and deletes succeed with W = 1 (D2). Any write or delete that could not reach `store1` is logged in PostgreSQL's `pending_repairs` table; a background worker in `app` replays missed needles/tombstones once `store1/healthz` returns `200`, backed by read-repair on reads.
* **Directory outage:** PostgreSQL recovers automatically via its WAL on `pg_data`.

### Compaction Path (Space Reclamation)
1. Trigger via the admin endpoint `POST /admin/compact/{vid}` (D5).
2. Scan `.dat` sequentially, copying only live needles (`Flags == 0x00` in RAM, and still present in the directory, so orphans are dropped) into `haystack_<vid>.dat.new` and writing updated 25-byte entries into `haystack_<vid>.idx.new`.
3. `fsync` both `.new` files.
4. Acquire the volume write lock, copy any needles appended during step 2, **re-apply every tombstone now in the RAM map** to needles already copied (so deletes that raced the copy are not lost), `fsync`, atomically `os.Rename` both `.new` files over `.dat` and `.idx`, swap open FDs and the RAM map, and close the old FDs.

### Environment Contract (`haystack.env`)
```env
BASE_URL=http://localhost:8080
STORE_CONTAINERS=store1,store2
CACHE_CONTAINER=cache1
NETWORK=haystack_net
```