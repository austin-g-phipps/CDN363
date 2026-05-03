DROP TABLE IF EXISTS cache_status CASCADE;
DROP TABLE IF EXISTS users CASCADE;
DROP TABLE IF EXISTS regions CASCADE;

CREATE TABLE regions (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    db_host     VARCHAR(255),
    db_port     INTEGER,
    is_origin   BOOLEAN DEFAULT FALSE
);

CREATE TABLE users (
    id                  SERIAL PRIMARY KEY,
    username            VARCHAR(100) NOT NULL UNIQUE,
    email               VARCHAR(255) NOT NULL UNIQUE,
    preferred_region    INTEGER REFERENCES regions(id),
    created_at          TIMESTAMP DEFAULT NOW()
);

CREATE TABLE cache_status (
    id          SERIAL PRIMARY KEY,
    region_id   INTEGER REFERENCES regions(id),
    movie_id    INTEGER NOT NULL,
    is_cached   BOOLEAN DEFAULT FALSE,
    cached_at   TIMESTAMP,
    last_hit    TIMESTAMP,
    hit_count   INTEGER DEFAULT 0,
    UNIQUE (region_id, movie_id)
);

INSERT INTO regions (id, name, db_host, db_port, is_origin) VALUES
    (1, 'Origin', 'cdn-origin', 5432, TRUE),
    (2, 'US-West', 'cdn-node1', 5432, FALSE),
    (3, 'US-East', 'cdn-node2', 5432, FALSE);

SELECT setval('regions_id_seq', (SELECT MAX(id) FROM regions));

INSERT INTO users (username, email, preferred_region) VALUES
    ('alice', 'alice@example.com', 2),
    ('bob', 'bob@example.com', 3),
    ('charlie', 'charlie@example.com', 1);
