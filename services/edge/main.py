import asyncio
import os
from pathlib import Path

import httpx
import psycopg2
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from psycopg2.extras import RealDictCursor


CACHE_DIR = Path("/cache")

app = FastAPI(title="CDN Edge API")


def get_region() -> str:
    return os.environ["REGION"]


def get_latency_ms() -> int:
    return int(os.getenv("LATENCY_MS", "0"))


async def apply_latency() -> None:
    await asyncio.sleep(get_latency_ms() / 1000)


def get_connection():
    return psycopg2.connect(
        host=os.environ["EDGE_DB_HOST"],
        dbname=os.environ["EDGE_DB_NAME"],
        user=os.environ["EDGE_DB_USER"],
        password=os.environ["EDGE_DB_PASSWORD"],
        connect_timeout=3,
    )


def ensure_child_path(root: Path, relative_path: str) -> Path:
    resolved_root = root.resolve()
    resolved_path = resolved_root.joinpath(relative_path).resolve()
    if not resolved_path.is_relative_to(resolved_root):
        raise HTTPException(status_code=400, detail="Invalid cache path")
    return resolved_path


def ensure_schema() -> None:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS cache_record (
                        id          BIGSERIAL PRIMARY KEY,
                        chunk_id    TEXT NOT NULL,
                        cached_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        size_bytes  BIGINT NOT NULL CHECK (size_bytes > 0),
                        file_path   TEXT NOT NULL
                    )
                    """
                )
                cursor.execute(
                    """
                    CREATE INDEX IF NOT EXISTS cache_record_chunk_id_idx
                    ON cache_record(chunk_id)
                    """
                )
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS access_log (
                        id            BIGSERIAL PRIMARY KEY,
                        chunk_id      TEXT NOT NULL,
                        requested_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        cache_hit     BOOLEAN NOT NULL,
                        bytes_served  BIGINT NOT NULL CHECK (bytes_served >= 0),
                        region        TEXT NOT NULL
                    )
                    """
                )
                cursor.execute(
                    """
                    CREATE INDEX IF NOT EXISTS access_log_chunk_id_idx
                    ON access_log(chunk_id)
                    """
                )
                cursor.execute(
                    """
                    CREATE INDEX IF NOT EXISTS access_log_requested_at_idx
                    ON access_log(requested_at)
                    """
                )
    finally:
        connection.close()


def lookup_cached_chunk(chunk_id: str) -> str | None:
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT file_path
                FROM cache_record
                WHERE chunk_id = %s
                ORDER BY cached_at DESC, id DESC
                LIMIT 1
                """,
                (chunk_id,),
            )
            row = cursor.fetchone()
            return row[0] if row else None
    finally:
        connection.close()


def insert_access_log(chunk_id: str, cache_hit: bool, bytes_served: int) -> None:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO access_log (chunk_id, cache_hit, bytes_served, region)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (chunk_id, cache_hit, bytes_served, get_region()),
                )
    finally:
        connection.close()


def insert_cache_record(chunk_id: str, size_bytes: int, file_path: str) -> None:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO cache_record (chunk_id, size_bytes, file_path)
                    VALUES (%s, %s, %s)
                    """,
                    (chunk_id, size_bytes, file_path),
                )
    finally:
        connection.close()


def fetch_cache_status() -> tuple[list[str], int]:
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT chunk_id, MAX(size_bytes)
                FROM cache_record
                GROUP BY chunk_id
                ORDER BY chunk_id
                """
            )
            rows = cursor.fetchall()
    finally:
        connection.close()

    cached_chunks = [row[0] for row in rows]
    total_bytes = sum(int(row[1] or 0) for row in rows)
    return cached_chunks, total_bytes


def fetch_access_log(limit: int) -> list[dict]:
    connection = get_connection()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT id, chunk_id, requested_at, cache_hit, bytes_served, region
                FROM access_log
                ORDER BY requested_at DESC, id DESC
                LIMIT %s
                """,
                (limit,),
            )
            return cursor.fetchall()
    finally:
        connection.close()


async def fetch_from_origin(chunk_id: str) -> bytes:
    origin_url = os.environ["ORIGIN_API_URL"].rstrip("/")
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{origin_url}/chunk/{chunk_id}")
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="Origin unreachable") from exc

    if response.status_code == 404:
        raise HTTPException(status_code=404, detail="Chunk not found")
    if response.status_code >= 400:
        raise HTTPException(status_code=502, detail="Origin returned an error")
    return response.content


@app.on_event("startup")
async def startup_event() -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    ensure_schema()


@app.get("/chunk/{chunk_id}")
async def get_chunk(chunk_id: str):
    await apply_latency()

    cached_file = lookup_cached_chunk(chunk_id)
    if cached_file:
        cache_path = ensure_child_path(CACHE_DIR, cached_file)
        if cache_path.exists():
            content = cache_path.read_bytes()
            insert_access_log(chunk_id, True, len(content))
            return Response(
                content=content,
                media_type="video/mp2t",
                headers={"X-CDN-Region": get_region(), "X-CDN-Cache": "hit"},
            )

    content = await fetch_from_origin(chunk_id)
    cache_path = ensure_child_path(CACHE_DIR, chunk_id)
    cache_path.write_bytes(content)
    insert_cache_record(chunk_id, len(content), chunk_id)
    insert_access_log(chunk_id, False, len(content))
    return Response(
        content=content,
        media_type="video/mp2t",
        headers={"X-CDN-Region": get_region(), "X-CDN-Cache": "miss"},
    )


@app.get("/cache-status")
async def get_cache_status():
    await apply_latency()
    cached_chunks, total_bytes = fetch_cache_status()
    return {
        "region": get_region(),
        "cached_chunks": cached_chunks,
        "total_bytes": total_bytes,
        "latency_ms": get_latency_ms(),
    }


@app.get("/access-log")
async def get_access_log(limit: int = 50):
    await apply_latency()
    bounded_limit = max(1, min(limit, 200))
    return fetch_access_log(bounded_limit)


@app.get("/health")
async def healthcheck():
    await apply_latency()
    return {"status": "ok", "region": get_region()}
