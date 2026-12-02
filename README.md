# Haystack object store (Net-Centric Computing, Lab 3)

A Haystack-style photo store: own append-only volume files (Go), PostgreSQL directory, two Redis caches,
an app tier (transcoding to WebP, failover, repair worker) and nginx in front. Design: `docs/arch.md`,
decisions and tasks: `docs/plan.md`, app tier: `docs/app.md`, report: `docs/Haystack_Report.docx`.

```
client -> nginx:8080 -> app -> cache1 (photos) | dir_cache + directory (PostgreSQL) | store1, store2 (own code)
                         \-> prometheus -> grafana
```

## Prerequisites
Docker with Compose v2, Python 3.9+ (standard library only; `matplotlib` only for the report graph).

## Run (one command, from the repository root)
```bash
docker compose up -d --build --wait
```
Front end: http://localhost:8080 · Grafana: http://localhost:3000 (no login needed; admin/admin) · Prometheus: http://localhost:9090  
Reset everything, including data: `docker compose down -v`.

## Use it
```bash
curl -s -X POST --data-binary @photo.png -H 'Content-Type: image/png' localhost:8080/photos   # {"id":"..."}
curl -s -o thumb.webp 'localhost:8080/photos/<id>?size=thumb'
curl -s -o full.webp  'localhost:8080/photos/<id>?size=full'
curl -s -X DELETE localhost:8080/photos/<id>                                                  # 204
curl -s localhost:8080/metrics | grep haystack_
curl -s -X POST localhost:8080/admin/compact/1        # reclaim space of deleted photos in volume 1
```

## Tests
```bash
go test -race ./...                                    # unit + integration tests (stores, app, Redis via miniredis)
python3 scripts/haystack_check.py --base http://localhost:8080 \
    --stores store1,store2 --cache cache1 --network haystack_net --json result.json   # course checker
python3 scripts/failure_tests.py                       # our failure tests (kill store, kill cache, partition)
python3 scripts/load.py --duration 120                 # steady read load, to watch Grafana
pip install matplotlib && python3 scripts/plot_report_graph.py   # report graph -> results/failure_graph.png
```
`failure_tests.py` keeps a background reader running and checks that (1) a killed store is restarted,
rebuilds its state and, after repairs, can serve every photo alone; (2) a killed cache causes no read errors;
(3) a store cut off from the network is healed and repaired. It exits non-zero on failure.

## Two laptops
Demo layout: laptop B runs `store2`, laptop A the rest (the grader always uses the single-machine
`docker-compose.yml`). Put both laptops on the same Tailscale network / Wi-Fi, then:
```bash
# laptop B (repo root)
docker compose -f deploy/laptop-b.compose.yml up -d --build --wait
# laptop A (repo root)
export LAPTOP_B_IP=<laptop B address>
docker compose -f docker-compose.yml -f deploy/laptop-a.override.yml up -d --build --no-deps \
    nginx app cache1 dir_cache directory store1 prometheus grafana
```
The app reaches `store2` through the address in `extra_hosts`; killing laptop B's container or unplugging its network is then a real network failure.
