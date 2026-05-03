DROP TABLE IF EXISTS access_logs CASCADE;
DROP TABLE IF EXISTS cache_nodes CASCADE;
DROP TABLE IF EXISTS chunks CASCADE;
DROP TABLE IF EXISTS resolutions CASCADE;
DROP TABLE IF EXISTS movies CASCADE;

CREATE TABLE movies (
    id              SERIAL PRIMARY KEY,
    title           VARCHAR(255) NOT NULL,
    genre           VARCHAR(100),
    release_year    INT,
    duration_sec    INT,
    manifest_path   TEXT,
    created_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE resolutions (
    id             SERIAL PRIMARY KEY,
    movie_id       INT REFERENCES movies(id) ON DELETE CASCADE,
    label          VARCHAR(20) NOT NULL,
    width          INT,
    height         INT,
    bitrate_kbps   INT
);

CREATE TABLE chunks (
    id               SERIAL PRIMARY KEY,
    resolution_id    INT REFERENCES resolutions(id) ON DELETE CASCADE,
    chunk_index      INT NOT NULL,
    file_path        TEXT NOT NULL,
    duration_sec     FLOAT,
    file_size_bytes  BIGINT,
    created_at       TIMESTAMP DEFAULT NOW(),
    UNIQUE (resolution_id, chunk_index)
);

CREATE TABLE cache_nodes (
    id              SERIAL PRIMARY KEY,
    region_id       INT NOT NULL,
    movie_id        INT NOT NULL,
    local_path      TEXT,
    is_compressed   BOOLEAN DEFAULT FALSE,
    cached_at       TIMESTAMP DEFAULT NOW(),
    last_accessed   TIMESTAMP DEFAULT NOW(),
    hit_count       INT DEFAULT 0,
    UNIQUE (region_id, movie_id)
);

CREATE TABLE access_logs (
    id            SERIAL PRIMARY KEY,
    user_id       INT,
    movie_id      INT,
    region_id     INT,
    served_from   VARCHAR(50) CHECK (served_from IN ('cache', 'origin')),
    accessed_at   TIMESTAMP DEFAULT NOW(),
    response_ms   INT,
    chunk_index   INTEGER
);
