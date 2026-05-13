import os
from pathlib import Path
from typing import Any

import httpx
import psycopg2
from fastapi import FastAPI
from psycopg2.extras import RealDictCursor


app = FastAPI(title="CDN Supervisor API")


def get_connection():
    return psycopg2.connect(
        host=os.environ["SUPERVISOR_DB_HOST"],
        dbname=os.environ["SUPERVISOR_DB_NAME"],
        user=os.environ["SUPERVISOR_DB_USER"],
        password=os.environ["SUPERVISOR_DB_PASSWORD"],
        connect_timeout=3,
    )


def edge_nodes() -> list[dict[str, str]]:
    return [
        {"region": "west", "api_url": os.environ["EDGE_WEST_URL"]},
        {"region": "east", "api_url": os.environ["EDGE_EAST_URL"]},
    ]


def ensure_schema() -> None:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS node (
                        id       SERIAL PRIMARY KEY,
                        region   TEXT NOT NULL UNIQUE,
                        api_url  TEXT NOT NULL,
                        weight   SMALLINT NOT NULL DEFAULT 10 CHECK (weight BETWEEN 0 AND 100)
                    )
                    """
                )
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS health_check (
                        id             BIGSERIAL PRIMARY KEY,
                        node_id        INTEGER NOT NULL REFERENCES node(id),
                        checked_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        is_healthy     BOOLEAN NOT NULL,
                        cached_chunks  INTEGER NOT NULL CHECK (cached_chunks >= 0),
                        cache_bytes    BIGINT NOT NULL CHECK (cache_bytes >= 0)
                    )
                    """
                )
                cursor.execute(
                    """
                    CREATE INDEX IF NOT EXISTS health_check_node_id_idx
                    ON health_check(node_id)
                    """
                )
                cursor.execute(
                    """
                    CREATE INDEX IF NOT EXISTS health_check_checked_at_idx
                    ON health_check(checked_at)
                    """
                )
    finally:
        connection.close()


def upsert_node(region: str, api_url: str) -> int:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO node (region, api_url, weight)
                    VALUES (%s, %s, 10)
                    ON CONFLICT (region)
                    DO UPDATE SET api_url = EXCLUDED.api_url
                    RETURNING id
                    """,
                    (region, api_url),
                )
                return cursor.fetchone()[0]
    finally:
        connection.close()


def insert_health_check(
    node_id: int,
    is_healthy: bool,
    cached_chunks: int,
    cache_bytes: int,
) -> None:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO health_check (
                        node_id,
                        is_healthy,
                        cached_chunks,
                        cache_bytes
                    )
                    VALUES (%s, %s, %s, %s)
                    """,
                    (node_id, is_healthy, cached_chunks, cache_bytes),
                )
    finally:
        connection.close()


def update_node_weight(region: str, weight: int) -> bool:
    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE node
                    SET weight = %s
                    WHERE region = %s
                      AND weight <> %s
                    """,
                    (weight, region, weight),
                )
                return cursor.rowcount > 0
    finally:
        connection.close()


def fetch_routing_rows() -> list[dict[str, Any]]:
    connection = get_connection()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT region, api_url, weight
                FROM node
                ORDER BY region
                """
            )
            return cursor.fetchall()
    finally:
        connection.close()


def upstream_line(row: dict[str, Any]) -> str:
    target = row["api_url"].replace("http://", "").replace("https://", "")
    if int(row["weight"]) <= 0:
        return f"    server 127.0.0.1:9 down; # {target}"
    return f"    server {target} weight={int(row['weight'])};"


def write_nginx_upstream_config() -> None:
    rows = fetch_routing_rows()
    config_path = Path(os.environ["NGINX_CONFIG_PATH"])
    config_path.parent.mkdir(parents=True, exist_ok=True)
    contents = ["upstream cdn_edge_pool {"]
    contents.extend(upstream_line(row) for row in rows)
    contents.append("}")
    config_path.write_text("\n".join(contents) + "\n", encoding="utf-8")


async def reload_nginx() -> dict[str, Any]:
    reload_url = os.environ["NGINX_RELOAD_URL"]
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.post(reload_url)
            return {"status_code": response.status_code, "body": response.text}
    except httpx.HTTPError as exc:
        return {"status_code": None, "error": str(exc)}


async def inspect_edge(region: str, api_url: str) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.get(f"{api_url.rstrip('/')}/cache-status")
            response.raise_for_status()
            payload = response.json()
            return {
                "region": region,
                "api_url": api_url,
                "is_healthy": True,
                "cached_chunks": payload.get("cached_chunks", []),
                "cache_bytes": int(payload.get("total_bytes", 0)),
                "latency_ms": payload.get("latency_ms"),
            }
    except Exception as exc:
        return {
            "region": region,
            "api_url": api_url,
            "is_healthy": False,
            "cached_chunks": [],
            "cache_bytes": 0,
            "error": str(exc),
        }


@app.on_event("startup")
async def startup_event() -> None:
    ensure_schema()
    for node in edge_nodes():
        upsert_node(node["region"], node["api_url"])
    write_nginx_upstream_config()


@app.get("/health")
async def healthcheck():
    results = []
    changed = False

    for edge in edge_nodes():
        status = await inspect_edge(edge["region"], edge["api_url"])
        node_id = upsert_node(edge["region"], edge["api_url"])
        insert_health_check(
            node_id,
            status["is_healthy"],
            len(status["cached_chunks"]),
            status["cache_bytes"],
        )

        desired_weight = 10 if status["is_healthy"] else 0
        changed = update_node_weight(edge["region"], desired_weight) or changed
        status["weight"] = desired_weight
        results.append(status)

    reload_result = None
    if changed:
        write_nginx_upstream_config()
        reload_result = await reload_nginx()

    return {"edges": results, "routing_changed": changed, "reload": reload_result}


@app.get("/routing")
async def get_routing():
    return fetch_routing_rows()
