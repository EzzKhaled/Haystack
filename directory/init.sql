-- Haystack directory schema. Runs once, on the first start of the
-- `directory` container (docker-entrypoint-initdb.d).

-- Logical volumes: each one is replicated on every store in `replicas`.
CREATE TABLE volumes (
    volume_id  BIGINT PRIMARY KEY,
    replicas   TEXT[]  NOT NULL,              -- store base URLs
    read_only  BOOLEAN NOT NULL DEFAULT FALSE -- set when a store reports the volume full
);

-- One row per photo. Photo ids are random 63-bit integers (they fit BIGINT).
CREATE TABLE photos (
    id         BIGINT PRIMARY KEY,
    volume_id  BIGINT  NOT NULL REFERENCES volumes (volume_id),
    cookie     BIGINT  NOT NULL,              -- uint32, checked by the store on every read
    deleted    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX photos_live_by_volume ON photos (volume_id) WHERE NOT deleted;

-- Writes and deletes a replica missed (it was down or partitioned). The
-- app's repair worker replays them once the replica is healthy again.
CREATE TABLE pending_repairs (
    id         BIGSERIAL PRIMARY KEY,
    photo_id   BIGINT NOT NULL,
    volume_id  BIGINT NOT NULL,
    store      TEXT   NOT NULL,
    op         TEXT   NOT NULL CHECK (op IN ('put', 'delete')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (photo_id, store, op)
);

-- Seed: 8 logical volumes, each on both stores (2 copies of every photo).
INSERT INTO volumes (volume_id, replicas)
SELECT v, ARRAY['http://store1:9001', 'http://store2:9002']
FROM generate_series(1, 8) AS v;
