-- Existing init.sql defines chunks(id), not chunk(id), so these edge-local
-- cache tables store chunk_id as TEXT instead of declaring a chunk(id) FK.

CREATE TABLE IF NOT EXISTS cache_record (
    id          BIGSERIAL PRIMARY KEY,
    chunk_id    TEXT NOT NULL,
    cached_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    size_bytes  BIGINT NOT NULL CHECK (size_bytes > 0),
    file_path   TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS cache_record_chunk_id_idx
    ON cache_record(chunk_id);

CREATE TABLE IF NOT EXISTS access_log (
    id            BIGSERIAL PRIMARY KEY,
    chunk_id      TEXT NOT NULL,
    requested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cache_hit     BOOLEAN NOT NULL,
    bytes_served  BIGINT NOT NULL CHECK (bytes_served >= 0),
    region        TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS access_log_chunk_id_idx
    ON access_log(chunk_id);

CREATE INDEX IF NOT EXISTS access_log_requested_at_idx
    ON access_log(requested_at);
