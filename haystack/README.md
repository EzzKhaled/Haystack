# Haystack Object Store (Net-Centric Computing, Lab 3)

A Haystack-style photo store (Beaver et al., OSDI 2010) running as separate containers:

| node | container | role |
|---|---|---|
| front end | `haystack_front` | NGINX on **:8080**, the only published entry point |
| web | `haystack_web` | FastAPI: PNG -> WebP (full + thumb), read / write / delete logic, repair loop, `/metrics` |
| directory | `haystack_directory` | PostgreSQL: photo id -> replicas, deleted flag (+ `haystack_dircache`, Redis) |
| photo cache | `haystack_cache` | Redis (LRU, no persistence) in front of the stores |
| stores | `haystack_store1`, `haystack_store2` | **our own Go code**: append-only volumes + in-memory index |

Total memory limit of all containers: ~2.4 GB. Disk: a few MB per thousand photos.

## Run

```bash
docker compose up -d --build --wait     # builds and starts everything (needs Docker Compose v2)
curl localhost:8080/healthz              # -> ok
```

Requires internet access once, to pull images (`nginx`, `postgres`, `redis`, `python`, `golang`, `alpine`) and Python packages.
Stop: `docker compose down` (add `-v` to also delete all data).

## API (`http://localhost:8080`)

| request | result |
|---|---|
| `POST /photos` (PNG body, `Content-Type: image/png`) | `201 {"id": "..."}` |
| `GET /photos/{id}?size=full\|thumb` | `200` WebP bytes, `404` unknown/deleted, `400` bad size |
| `DELETE /photos/{id}` | `204`; later reads `404` even if cached |
| `GET /healthz` | `200` when the directory and at least one store are reachable |
| `GET /metrics` | Prometheus text: `haystack_cache_hits_total`, `haystack_cache_misses_total`, `haystack_read_latency_seconds{quantile=..}`, `haystack_disk_ops_per_read`, `haystack_store_up`, ... |

```bash
ID=$(curl -s -X POST -H 'Content-Type: image/png' --data-binary @photo.png localhost:8080/photos | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
curl -s "localhost:8080/photos/$ID?size=thumb" -o thumb.webp
curl -s -X DELETE localhost:8080/photos/$ID -i | head -1
```

`haystack.env` (repo root) holds `BASE_URL`, `STORE_CONTAINERS`, `CACHE_CONTAINER`, `NETWORK` for the grader.

## Tests (Python 3.9+, standard library only, run from the repo root)

```bash
python3 haystack_check.py --base http://localhost:8080 --stores haystack_store1,haystack_store2 \
        --cache haystack_cache --network haystack_net --json result.json     # course script
python3 scripts/smoke_test.py   --base http://localhost:8080                 # our functional checks
python3 scripts/failure_tests.py --json failures.json                        # kill store / kill cache / partition
python3 scripts/load_and_graph.py --docker                                   # load + fault injection -> report/figures/metrics.png
(cd store && go test -race ./...)                                            # unit tests of the store engine
```

`failure_tests.py` (uses `docker kill / start / network disconnect / connect`) checks:
1. all stores killed and restarted: every photo intact, deleted photos stay deleted, index rebuilt;
2. one store killed: reads continue from the other replica; photos uploaded and deleted during the outage are
   repaired on the restarted store by the background repair loop;
3. cache killed: reads fall through to the stores with no errors, deleted photos still `404`;
4. one store cut off with `docker network disconnect`, then healed.

`load_and_graph.py` needs `matplotlib` on the host (`pip install matplotlib`); without it only the CSV is written.

## Store engine (`store/`)

* Volume files `vols/vol-NNNNNN.dat` (rolled at `MAX_VOLUME_MB`, default 64). Needle = `magic | flags | keylen | datalen | key | data | crc32`.
* In-memory index `key -> (volume, offset, size)`. **A read = one `pread` of data+checksum** (`X-Disk-Ops: 1`).
* Delete appends a tombstone. Restart = sequential scan of the volumes (torn tail detected by magic/CRC and truncated).
* Compaction (`POST /compact`, automatic when garbage >= 40 %): rewrites live needles into new volumes, crash-safe directory swap.
* Configuration (env): `STORE_NAME`, `STORE_DIR=/data`, `PORT=9000`, `MAX_VOLUME_MB`, `FSYNC=true`, `COMPACT_RATIO`, `COMPACT_MIN_BYTES`, `COMPACT_INTERVAL`.
* Debug: `docker exec haystack_store1 wget -qO- http://127.0.0.1:9000/stats`

## Two laptops (demo)

The graded setup is the single-machine compose file. To spread nodes over two laptops (same Wi-Fi / hotspot / Tailscale):

1. Laptop B: `docker compose up -d --build --wait store2` (publishes `:9002`; compose also starts nothing else it does not depend on).
2. Laptop A: `STORE2_URL=http://<laptop-B-ip>:9002 docker compose up -d --build --wait`
   (`web` then talks to `store2` over the real network; the unused local `haystack_store2` can be stopped).
3. Run the partition demo by unplugging / blocking the link, or `docker network disconnect` on the laptop that hosts the store.

What a *real* network failure changes is discussed in the report (timeouts instead of instant refusals; our circuit breaker
and 1 s connect timeout bound the cost).

## Layout

```
docker-compose.yml  haystack.env  README.md
nginx/default.conf            store/ (Go)      webapp/ (FastAPI)
scripts/ (tests, load, graphs)  report/figures/ (architecture + metrics graphs)
```
