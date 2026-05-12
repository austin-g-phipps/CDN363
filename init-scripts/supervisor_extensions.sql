CREATE TABLE IF NOT EXISTS node (
    id       SERIAL PRIMARY KEY,
    region   TEXT NOT NULL UNIQUE,
    api_url  TEXT NOT NULL,
    weight   SMALLINT NOT NULL DEFAULT 10 CHECK (weight BETWEEN 0 AND 100)
);

CREATE TABLE IF NOT EXISTS health_check (
    id             BIGSERIAL PRIMARY KEY,
    node_id        INTEGER NOT NULL REFERENCES node(id),
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_healthy     BOOLEAN NOT NULL,
    cached_chunks  INTEGER NOT NULL CHECK (cached_chunks >= 0),
    cache_bytes    BIGINT NOT NULL CHECK (cache_bytes >= 0)
);

CREATE INDEX IF NOT EXISTS health_check_node_id_idx
    ON health_check(node_id);

CREATE INDEX IF NOT EXISTS health_check_checked_at_idx
    ON health_check(checked_at);
