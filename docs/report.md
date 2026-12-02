---
title: "Lab 3: Haystack Object Store — Report"
subtitle: "Net-Centric Computing, Fall 2026 — Alexandria University, Faculty of Engineering"
---

# 1. Team

| Name | ID |
|---|---|
| **[FILL IN]** | **[FILL IN]** |
| **[FILL IN]** | **[FILL IN]** |
| **[FILL IN]** | **[FILL IN]** |

Repository: https://github.com/MuhammedAtef14/Haystack

# 2. Design

![Hosts and request flow](img/architecture.png){width=6.3in}

**Nodes (9 containers, one network `haystack_net`, one volume per stateful node).** `nginx` (front end, port 8080), `app` (Go API gateway), `cache1` (Redis, photo cache), `dir_cache` (Redis, directory cache), `directory` (PostgreSQL), `store1` and `store2` (our own Go photo stores), `prometheus` and `grafana`. Nodes talk only over HTTP/TCP.

**Write (`POST /photos`).** nginx → app validates the PNG, makes a *full* and a *thumb* WebP (thumb is strictly smaller), picks a writable volume from the directory, and PUTs both variants to every replica of that volume in parallel. The upload succeeds if at least one replica acknowledges (W ≥ 1); every replica that missed it gets a `pending_repairs` row. Only then is the photo row committed to PostgreSQL and `201 {"id": ...}` returned. Store first, directory second: the directory never points at data that does not exist; a crash in between only leaves an orphan needle, which compaction can drop.

**Read (`GET /photos/{id}?size=`).** app asks `cache1`. On a hit it returns the bytes (no directory, no disk). On a miss, concurrent requests for the same photo are coalesced (singleflight); app resolves the id through `dir_cache` (falling back to PostgreSQL) to a volume and cookie, reads from a replica chosen round-robin (down stores last, per-store circuit breaker), fails over on error, timeout or 5xx, and backfills `cache1` unless a delete tombstone exists. Unknown or deleted ids return 404.

**Delete.** The directory row is marked deleted first, then DELETE is sent to every replica (misses go to `pending_repairs`), then the caches are invalidated, then `204`.

**Store.** Each logical volume is an append-only `.dat` file of needles (header magic, cookie, key, alt key, flags, size, data, CRC32 over the data, footer magic, 8-byte padding) plus an `.idx` file of fixed-size records. The photo bytes are never wrapped in a file system or object store: this is our own code.

# 3. The five required questions

**How many copies of each photo exist, and on which hosts?** Two. The directory seeds 8 logical volumes, each replicated on `store1` and `store2`. Each photo is stored as two needles (full and thumb) per replica, so four needles in total. A photo that was uploaded while one replica was down temporarily has one copy until the repair worker replays the missing `put`.

**What does a store host keep in memory, and how many disk operations does a read cost?** Per volume, a hash map from (key, alt key) to {offset, size, flags}, with the `.dat` and `.idx` file descriptors held open. A read is a map lookup plus **one `pread`** of the whole needle, then the magic, cookie, flag and CRC checks: one disk operation per store read, with no directory lookup on the store. The store counts `store_reads_total` and `store_disk_ops_total`; the app re-exports them, so disk operations per client read are close to 0 with a warm cache and close to 1 when every read reaches a store.

**What happens to the caches when a photo is deleted or replaced?** Photos are immutable (a "replace" is a new upload with a new id plus a delete of the old one), so a stale copy can only come from a delete. The app sets a tombstone key `del:{id}` in `cache1` (with a TTL) and removes `photo:{id}:full` and `photo:{id}:thumb` in one atomic MULTI/EXEC, and removes the `meta:{id}` row in `dir_cache`. A concurrent read that fetched the photo before the delete can no longer re-fill the cache, because backfill is an atomic "set unless tombstone exists" (Lua script). All cache keys have TTLs, so even a missed invalidation is bounded.

**How does a restarted store host rebuild its state?** It listens immediately but answers `/healthz` with 503 until recovery is done. Recovery replays each volume's `.idx` (later records win, deletes stay deleted, a partial trailing record is truncated), then scans the `.dat` tail beyond the last indexed byte and re-indexes needles that were written but not yet indexed, truncating a torn final needle. After recovery the readiness flag flips and the Docker healthcheck turns healthy. Writes and deletes the store missed while it was down are then replayed by the app's repair worker.

**How do we reclaim space from deleted photos?** A delete only flips the flag in the needle and in the index. `POST /admin/compact/{vid}` copies the live needles to new `.dat.new`/`.idx.new` files, fsyncs, then takes the volume lock for the final step: it copies needles appended meanwhile, re-applies every tombstone now in RAM, atomically renames the files over the old ones and swaps the open descriptors and the map. With `?orphans=drop` it also drops orphan needles that have no live directory row (only while no uploads are running).

# 4. Considerations and trade-offs

- **Write quorum W = 1 vs W = 2.** W = 1 keeps uploads and deletes available when one store is down (what the failure tests require); the price is a window with a single copy, closed by `pending_repairs`. W = 2 would be safer for durability but turns every single failure into write unavailability.
- **Single points of failure.** nginx, app and PostgreSQL are single instances. They are stateless (nginx, app) or hold only small metadata (PostgreSQL); a real deployment would run several of each and replicate PostgreSQL. The stores and the caches are the nodes the lab asks us to kill, and the system survives those.
- **Store-first write ordering** protects readers (no dangling directory row) at the cost of possible orphan needles, reclaimed by compaction.
- **Look-aside cache instead of read-through.** The app owns the cache logic (tombstones, singleflight, "every Redis error is a miss", 150 ms timeouts, no retries), so a dead cache makes reads slower, never failing.
- **Repair rows are written after the directory commit.** Written before it, the worker could see a repair for a photo that is not in the directory yet and drop it, leaving the replica never repaired.
- **CRC over the data only**, so flipping the delete flag in place never invalidates a checksum.
- **Circuit breaker per store** (3 failures, 5 s open, then a `/healthz` probe): after a store dies at most three requests pay a timeout, afterwards it is tried last.
- **Compared with the Haystack paper.** We have no CDN, and the app tier replaces the paper's Web Server/Directory logic; the Directory is PostgreSQL with a seeded set of logical volumes (as in the paper, a logical volume maps to replicas on several machines); the store keeps an in-memory index with one disk read per needle and the cookie check as in the paper. The paper's NFS bottleneck came from several disk operations per photo to resolve file system metadata; keeping the index in RAM and packing photos in large files removes them. We use compaction (the paper's "compaction") but run it only on admin request.
- **What a real network failure would change.** On one laptop, `docker network disconnect` is a clean, symmetric cut. On a real network, packets can be dropped or delayed, so requests hang until timeouts instead of being refused immediately: the connect and read timeouts and the breaker matter more, a store may see writes the app considers failed (the same needle can arrive twice, which our idempotent keyed put tolerates), and the app and a store may disagree about who is reachable. A true partition between PostgreSQL and the app would make uploads and deletes fail (we choose consistency of the directory over availability for writes), while cached reads would keep working.

# 5. Failure test results

Run with `python3 scripts/failure_tests.py` (a background reader keeps reading throughout). The course checker was also run: `python3 scripts/haystack_check.py ... --json result.json`.

| Test | Result | Client read errors |
|---|---|---|
| 1. Store killed, uploaded meanwhile, restarted; rebuilt store alone serves everything | **[FILL IN: PASS/FAIL]** | **[FILL IN]** |
| 2. Cache killed; reads fall through to the stores | **[FILL IN: PASS/FAIL]** | **[FILL IN]** |
| 3. Front end ↔ store partition, healed; repairs replayed | **[FILL IN: PASS/FAIL]** | **[FILL IN]** |
| `haystack_check.py` (all checks) | **[FILL IN: x/y passed]** | |

**[INSERT GRAPH: `results/failure_graph.png` (from `scripts/plot_report_graph.py`) or a Grafana screenshot of the dashboard during the run]**

**Interpretation — [WRITE IN YOUR OWN WORDS after looking at your graph].** Things the graph should let you explain: the hit rate falls to about zero when `cache1` is killed and recovers as it refills; read latency (p99 especially) rises while a store is dead or partitioned, until the breaker opens and that store is tried last; disk operations per read go from about 0 (warm cache) towards 1 when reads reach the stores.

# 6. Challenges

**[WRITE IN YOUR OWN WORDS.]** Examples from this project's history that you can describe if they are true for your team: choosing the encoder (pure-Go WebP without cgo), keeping deletes consistent with caches, making recovery correct after a torn write, the order of directory commit and repair rows, and getting Compose healthchecks and the fault tests to work together.

# 7. AI tools used

**[FILL IN: tools and what each was used for — required by the lab's AI policy. Every team member must be able to explain all code.]**
