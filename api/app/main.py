import asyncio
import os
import random
import re
import shutil
import time
from pathlib import Path

import aiofiles
import psycopg2
from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel


DB_USER = os.getenv("DB_USER", "admin")
DB_PASSWORD = os.getenv("DB_PASSWORD", "yourpassword")
DB_NAME = os.getenv("DB_NAME", "movie_cdn")

BASE_DB_CONFIG = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "dbname": DB_NAME,
    "connect_timeout": int(os.getenv("DB_CONNECT_TIMEOUT", "2")),
}

DB_CONFIG = {
    **BASE_DB_CONFIG,
    "host": os.getenv("DB_HOST", "cdn-origin"),
    "port": int(os.getenv("DB_PORT", "5432")),
}

SUPERVISOR_DB_CONFIG = {
    **BASE_DB_CONFIG,
    "host": os.getenv("SUPERVISOR_HOST", "cdn-supervisor"),
    "port": int(os.getenv("SUPERVISOR_PORT", "5432")),
}

NODE_DB_CONFIGS = {
    2: {
        **BASE_DB_CONFIG,
        "host": os.getenv("NODE1_HOST", "cdn-node1"),
        "port": int(os.getenv("NODE1_PORT", "5432")),
    },
    3: {
        **BASE_DB_CONFIG,
        "host": os.getenv("NODE2_HOST", "cdn-node2"),
        "port": int(os.getenv("NODE2_PORT", "5432")),
    },
}

ORIGIN_REGION_ID = 1
EDGE_REGION_IDS = tuple(NODE_DB_CONFIGS.keys())

REGION_PROFILES = {
    1: {
        "name": "Origin",
        "location": "Local Docker host",
        "short_location": "local",
        "host": DB_CONFIG["host"],
        "base_latency_ms": 2,
        "jitter_ms": 2,
    },
    2: {
        "name": "US-West",
        "location": "Los Angeles, CA",
        "short_location": "LA",
        "host": NODE_DB_CONFIGS[2]["host"],
        "base_latency_ms": 15,
        "jitter_ms": 5,
    },
    3: {
        "name": "US-East",
        "location": "New York, NY",
        "short_location": "NY",
        "host": NODE_DB_CONFIGS[3]["host"],
        "base_latency_ms": 65,
        "jitter_ms": 5,
    },
}

ACTIVE_REGION_ID = int(os.getenv("DEFAULT_ACTIVE_REGION_ID", "2"))

VIDEO_DIR = Path(os.getenv("VIDEO_DIR", "/videos"))
RAW_DIR = VIDEO_DIR / "raw"
MOVIES_DIR = VIDEO_DIR / "movies"
CACHE_DIR = VIDEO_DIR / "cache"

RESOLUTIONS = [
    {"label": "1080p", "width": 1920, "height": 1080, "bitrate_kbps": 5000},
    {"label": "720p", "width": 1280, "height": 720, "bitrate_kbps": 2500},
    {"label": "480p", "width": 854, "height": 480, "bitrate_kbps": 1200},
    {"label": "360p", "width": 640, "height": 360, "bitrate_kbps": 600},
]

CHUNK_INDEX_RE = re.compile(r"chunk_(\d+)\.ts$")

app = FastAPI(title="Mini Netflix CDN")


class CacheEvictRequest(BaseModel):
    region_id: int
    movie_id: int


def get_db_connection():
    return psycopg2.connect(**DB_CONFIG)


def get_supervisor_connection():
    return psycopg2.connect(**SUPERVISOR_DB_CONFIG)


def get_node_connection(region_id: int):
    config = NODE_DB_CONFIGS.get(region_id)
    if config is None:
        raise ValueError(f"Region {region_id} is not configured as an edge cache node")
    return psycopg2.connect(**config)


def get_region_connection(region_id: int):
    if region_id == ORIGIN_REGION_ID:
        return get_db_connection()
    return get_node_connection(region_id)


def normalize_access_log_schema(connection) -> None:
    with connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                ALTER TABLE access_logs
                DROP CONSTRAINT IF EXISTS access_logs_served_from_check
                """
            )
            cursor.execute(
                """
                UPDATE access_logs
                SET served_from = 'edge'
                WHERE served_from = 'cache'
                """
            )
            cursor.execute(
                """
                ALTER TABLE access_logs
                ADD CONSTRAINT access_logs_served_from_check
                CHECK (served_from IN ('edge', 'origin'))
                """
            )


def normalize_access_log_schemas() -> None:
    for region_id in REGION_PROFILES:
        connection = None
        try:
            connection = get_region_connection(region_id)
            normalize_access_log_schema(connection)
        except Exception as exc:
            print(f"Failed to normalize access_logs schema for region {region_id}: {exc}")
        finally:
            if connection:
                connection.close()


def build_region_payload(region_id: int, name: str | None = None) -> dict:
    profile = REGION_PROFILES.get(region_id, REGION_PROFILES[ORIGIN_REGION_ID])
    return {
        "region_id": region_id,
        "name": name or profile["name"],
        "location": profile["location"],
        "short_location": profile["short_location"],
    }


def get_supervisor_region(region_id: int) -> dict | None:
    connection = get_supervisor_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, name
                FROM regions
                WHERE id = %s
                """,
                (region_id,),
            )
            row = cursor.fetchone()
            return build_region_payload(row[0], row[1]) if row else None
    finally:
        connection.close()


def get_supervisor_regions() -> dict[int, dict]:
    connection = get_supervisor_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, name
                FROM regions
                ORDER BY id
                """
            )
            return {row[0]: build_region_payload(row[0], row[1]) for row in cursor.fetchall()}
    finally:
        connection.close()


async def simulate_region_latency(region_id: int) -> float:
    profile = REGION_PROFILES.get(region_id, REGION_PROFILES[ORIGIN_REGION_ID])
    base_latency = profile["base_latency_ms"]
    jitter = profile["jitter_ms"]
    latency_ms = max(0.0, base_latency + random.uniform(-jitter, jitter))
    await asyncio.sleep(latency_ms / 1000)
    return latency_ms


def ensure_directories() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MOVIES_DIR.mkdir(parents=True, exist_ok=True)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)


async def run_command(*args: str) -> str:
    process = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await process.communicate()
    if process.returncode != 0:
        raise RuntimeError(stderr.decode().strip() or f"Command failed: {' '.join(args)}")
    return stdout.decode().strip()


async def probe_duration_seconds(file_path: Path) -> int:
    output = await run_command(
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    return int(float(output))


def parse_chunk_durations(playlist_path: Path) -> list[float]:
    durations: list[float] = []
    for line in playlist_path.read_text(encoding="utf-8").splitlines():
        if line.startswith("#EXTINF:"):
            durations.append(float(line.split(":", 1)[1].split(",", 1)[0]))
    return durations


def build_master_manifest(movie_id: int) -> str:
    lines = ["#EXTM3U", "#EXT-X-VERSION:3"]
    for config in RESOLUTIONS:
        bandwidth = config["bitrate_kbps"] * 1000
        lines.append(
            f'#EXT-X-STREAM-INF:BANDWIDTH={bandwidth},RESOLUTION={config["width"]}x{config["height"]}'
        )
        lines.append(f"/stream/{movie_id}/{config['label']}/index.m3u8")
    return "\n".join(lines) + "\n"


async def save_upload_file(upload: UploadFile, destination: Path) -> None:
    async with aiofiles.open(destination, "wb") as output:
        while chunk := await upload.read(1024 * 1024):
            await output.write(chunk)
    await upload.close()


async def generate_hls_variants(source_file: Path, movie_id: int) -> None:
    for config in RESOLUTIONS:
        output_dir = MOVIES_DIR / str(movie_id) / config["label"]
        output_dir.mkdir(parents=True, exist_ok=True)
        await run_command(
            "ffmpeg",
            "-y",
            "-i",
            str(source_file),
            "-vf",
            f"scale={config['width']}:-2",
            "-c:v",
            "libx264",
            "-c:a",
            "aac",
            "-b:v",
            f"{config['bitrate_kbps']}k",
            "-hls_time",
            "4",
            "-hls_playlist_type",
            "vod",
            "-hls_segment_filename",
            str(output_dir / "chunk_%03d.ts"),
            str(output_dir / "index.m3u8"),
        )


def insert_resolution_and_chunks(cursor, movie_id: int) -> None:
    for config in RESOLUTIONS:
        cursor.execute(
            """
            INSERT INTO resolutions (movie_id, label, width, height, bitrate_kbps)
            VALUES (%s, %s, %s, %s, %s)
            RETURNING id
            """,
            (
                movie_id,
                config["label"],
                config["width"],
                config["height"],
                config["bitrate_kbps"],
            ),
        )
        resolution_id = cursor.fetchone()[0]

        playlist_path = MOVIES_DIR / str(movie_id) / config["label"] / "index.m3u8"
        chunk_durations = parse_chunk_durations(playlist_path)
        chunk_files = sorted(playlist_path.parent.glob("chunk_*.ts"))

        for chunk_index, chunk_path in enumerate(chunk_files):
            relative_path = chunk_path.relative_to(VIDEO_DIR).as_posix()
            duration = chunk_durations[chunk_index] if chunk_index < len(chunk_durations) else None
            cursor.execute(
                """
                INSERT INTO chunks (resolution_id, chunk_index, file_path, duration_sec, file_size_bytes)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    resolution_id,
                    chunk_index,
                    relative_path,
                    duration,
                    chunk_path.stat().st_size,
                ),
            )


def get_master_manifest_path(movie_id: int) -> Path:
    return MOVIES_DIR / str(movie_id) / "master.m3u8"


def get_movie_dir(movie_id: int) -> Path:
    return MOVIES_DIR / str(movie_id)


def get_cache_movie_dir(region_id: int, movie_id: int) -> Path:
    return CACHE_DIR / str(region_id) / str(movie_id)


def ensure_child_path(root: Path, *parts: str) -> Path:
    resolved_root = root.resolve()
    resolved_path = resolved_root.joinpath(*parts).resolve()
    if not resolved_path.is_relative_to(resolved_root):
        raise HTTPException(status_code=400, detail="Invalid media path")
    return resolved_path


def validate_cache_root(region_id: int, movie_id: int, local_path: str | None = None) -> Path:
    expected_root = get_cache_movie_dir(region_id, movie_id).resolve()
    if local_path:
        candidate = Path(local_path)
        if not candidate.is_absolute():
            candidate = VIDEO_DIR / candidate
        resolved_candidate = candidate.resolve()
        if resolved_candidate != expected_root:
            raise ValueError("Cache node local_path does not match the configured cache directory")
        return resolved_candidate
    return expected_root


def parse_chunk_index(chunk_filename: str) -> int | None:
    chunk_match = CHUNK_INDEX_RE.search(chunk_filename)
    return int(chunk_match.group(1)) if chunk_match else None


async def read_file_bytes(path: Path) -> bytes:
    async with aiofiles.open(path, "rb") as chunk_file:
        return await chunk_file.read()


def get_cached_regions(movie_id: int) -> list[int]:
    connection = get_supervisor_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT region_id
                FROM cache_status
                WHERE movie_id = %s
                  AND is_cached = TRUE
                ORDER BY last_hit DESC NULLS LAST, cached_at ASC NULLS LAST
                """,
                (movie_id,),
            )
            return [row[0] for row in cursor.fetchall() if row[0] in EDGE_REGION_IDS]
    finally:
        connection.close()


def is_movie_cached_for_region(region_id: int, movie_id: int) -> bool:
    if region_id not in EDGE_REGION_IDS:
        return False

    connection = get_supervisor_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT is_cached
                FROM cache_status
                WHERE region_id = %s
                  AND movie_id = %s
                """,
                (region_id, movie_id),
            )
            row = cursor.fetchone()
            return bool(row and row[0])
    finally:
        connection.close()


def get_node_cached_local_path(region_id: int, movie_id: int) -> str | None:
    connection = get_node_connection(region_id)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT local_path
                FROM cache_nodes
                WHERE region_id = %s
                  AND movie_id = %s
                """,
                (region_id, movie_id),
            )
            row = cursor.fetchone()
            return row[0] if row else None
    finally:
        connection.close()


def safe_mark_cache_uncached(region_id: int, movie_id: int) -> None:
    try:
        mark_cache_uncached(region_id, movie_id)
    except Exception as exc:
        print(f"Failed to mark cache stale for region {region_id}, movie {movie_id}: {exc}")


def find_cached_chunk_for_region(
    region_id: int,
    movie_id: int,
    resolution: str,
    chunk_filename: str,
) -> Path | None:
    if region_id not in EDGE_REGION_IDS or not is_movie_cached_for_region(region_id, movie_id):
        return None

    try:
        local_path = get_node_cached_local_path(region_id, movie_id)
    except Exception as exc:
        print(f"Failed to inspect cache node {region_id} for movie {movie_id}: {exc}")
        safe_mark_cache_uncached(region_id, movie_id)
        return None

    if not local_path:
        safe_mark_cache_uncached(region_id, movie_id)
        return None

    try:
        cache_root = validate_cache_root(region_id, movie_id, local_path)
    except ValueError:
        safe_mark_cache_uncached(region_id, movie_id)
        return None

    chunk_path = ensure_child_path(cache_root, resolution, chunk_filename)
    if chunk_path.exists():
        return chunk_path

    safe_mark_cache_uncached(region_id, movie_id)
    return None


def find_cached_chunk(movie_id: int, resolution: str, chunk_filename: str) -> tuple[int, Path] | None:
    for region_id in get_cached_regions(movie_id):
        try:
            local_path = get_node_cached_local_path(region_id, movie_id)
        except Exception as exc:
            print(f"Failed to inspect cache node {region_id} for movie {movie_id}: {exc}")
            safe_mark_cache_uncached(region_id, movie_id)
            continue

        if not local_path:
            safe_mark_cache_uncached(region_id, movie_id)
            continue

        try:
            cache_root = validate_cache_root(region_id, movie_id, local_path)
        except ValueError:
            safe_mark_cache_uncached(region_id, movie_id)
            continue

        chunk_path = ensure_child_path(cache_root, resolution, chunk_filename)
        if chunk_path.exists():
            return region_id, chunk_path

        safe_mark_cache_uncached(region_id, movie_id)

    return None


def log_origin_access(movie_id: int, response_ms: int, chunk_index: int | None) -> None:
    connection = get_db_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO access_logs (movie_id, region_id, served_from, response_ms, chunk_index)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (movie_id, ORIGIN_REGION_ID, "origin", response_ms, chunk_index),
                )
    finally:
        connection.close()


def log_cache_hit(region_id: int, movie_id: int, response_ms: int, chunk_index: int | None) -> None:
    node_connection = get_node_connection(region_id)
    try:
        with node_connection:
            with node_connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO access_logs (movie_id, region_id, served_from, response_ms, chunk_index)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (movie_id, region_id, "edge", response_ms, chunk_index),
                )
                cursor.execute(
                    """
                    UPDATE cache_nodes
                    SET last_accessed = NOW(),
                        hit_count = hit_count + 1
                    WHERE region_id = %s
                      AND movie_id = %s
                    """,
                    (region_id, movie_id),
                )
    finally:
        node_connection.close()

    supervisor_connection = get_supervisor_connection()
    try:
        with supervisor_connection:
            with supervisor_connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO cache_status (region_id, movie_id, is_cached, cached_at, last_hit, hit_count)
                    VALUES (%s, %s, TRUE, NOW(), NOW(), 1)
                    ON CONFLICT (region_id, movie_id)
                    DO UPDATE SET
                        is_cached = TRUE,
                        last_hit = NOW(),
                        hit_count = cache_status.hit_count + 1
                    """,
                    (region_id, movie_id),
                )
    finally:
        supervisor_connection.close()


def mark_cache_cached(region_id: int, movie_id: int) -> None:
    connection = get_supervisor_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO cache_status (region_id, movie_id, is_cached, cached_at, hit_count)
                    VALUES (%s, %s, TRUE, NOW(), 0)
                    ON CONFLICT (region_id, movie_id)
                    DO UPDATE SET
                        is_cached = TRUE,
                        cached_at = CASE
                            WHEN cache_status.is_cached THEN cache_status.cached_at
                            ELSE NOW()
                        END
                    """,
                    (region_id, movie_id),
                )
    finally:
        connection.close()


def mark_cache_uncached(region_id: int, movie_id: int) -> None:
    connection = get_supervisor_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO cache_status (region_id, movie_id, is_cached, cached_at, last_hit, hit_count)
                    VALUES (%s, %s, FALSE, NULL, NULL, 0)
                    ON CONFLICT (region_id, movie_id)
                    DO UPDATE SET
                        is_cached = FALSE,
                        cached_at = NULL,
                        last_hit = NULL,
                        hit_count = 0
                    """,
                    (region_id, movie_id),
                )
    finally:
        connection.close()


def upsert_node_cache(region_id: int, movie_id: int, local_path: Path) -> None:
    connection = get_node_connection(region_id)
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO cache_nodes (region_id, movie_id, local_path, cached_at, last_accessed)
                    VALUES (%s, %s, %s, NOW(), NOW())
                    ON CONFLICT (region_id, movie_id)
                    DO UPDATE SET
                        local_path = EXCLUDED.local_path,
                        cached_at = NOW(),
                        last_accessed = NOW()
                    """,
                    (region_id, movie_id, local_path.as_posix()),
                )
    finally:
        connection.close()


def copy_movie_directory(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(source, destination, dirs_exist_ok=True)


async def populate_cache_for_movie(movie_id: int) -> None:
    source_dir = get_movie_dir(movie_id)
    if not source_dir.exists():
        return

    for region_id in EDGE_REGION_IDS:
        try:
            cache_dir = get_cache_movie_dir(region_id, movie_id)
            await asyncio.to_thread(copy_movie_directory, source_dir, cache_dir)
            upsert_node_cache(region_id, movie_id, cache_dir)
            mark_cache_cached(region_id, movie_id)
        except Exception as exc:
            print(f"Failed to populate cache for region {region_id}, movie {movie_id}: {exc}")
            try:
                mark_cache_uncached(region_id, movie_id)
            except Exception as status_exc:
                print(f"Failed to mark cache miss for region {region_id}, movie {movie_id}: {status_exc}")


def delete_cache_directory(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def fetch_movie_titles(movie_ids: list[int]) -> dict[int, str]:
    if not movie_ids:
        return {}

    connection = get_db_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, title
                FROM movies
                WHERE id = ANY(%s)
                """,
                (movie_ids,),
            )
            return {row[0]: row[1] for row in cursor.fetchall()}
    finally:
        connection.close()


def ping_region_database(region_id: int) -> float:
    started = time.perf_counter()
    connection = get_region_connection(region_id)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            cursor.fetchone()
    finally:
        connection.close()

    return (time.perf_counter() - started) * 1000


async def ping_region(region_id: int) -> dict:
    profile = REGION_PROFILES[region_id]
    result = {
        "region_id": region_id,
        "name": profile["name"],
        "location": profile["location"],
        "host": profile["host"],
        "latency_ms": None,
        "status": "unreachable",
    }

    try:
        database_latency_ms = await asyncio.to_thread(ping_region_database, region_id)
        simulated_latency_ms = await simulate_region_latency(region_id)
    except Exception:
        return result

    result["latency_ms"] = round(database_latency_ms + simulated_latency_ms, 1)
    result["status"] = "ok"
    return result


def normalize_served_from(value: str | None) -> str:
    return "edge" if value == "cache" else (value or "origin")


def fetch_region_access_logs(region_id: int, limit: int) -> list[dict]:
    connection = get_region_connection(region_id)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, movie_id, region_id, served_from, response_ms, chunk_index, accessed_at
                FROM access_logs
                ORDER BY accessed_at DESC, id DESC
                LIMIT %s
                """,
                (limit,),
            )
            return [
                {
                    "id": row[0],
                    "movie_id": row[1],
                    "region_id": row[2] or region_id,
                    "served_from": normalize_served_from(row[3]),
                    "response_ms": row[4],
                    "chunk_index": row[5],
                    "accessed_at": row[6],
                }
                for row in cursor.fetchall()
            ]
    finally:
        connection.close()


def get_recent_chunk_traces(limit: int) -> list[dict]:
    rows: list[dict] = []
    for region_id in REGION_PROFILES:
        try:
            rows.extend(fetch_region_access_logs(region_id, limit))
        except Exception as exc:
            print(f"Failed to read access_logs for region {region_id}: {exc}")

    rows.sort(
        key=lambda row: (
            row["accessed_at"].timestamp() if row["accessed_at"] else 0,
            row["id"] or 0,
        ),
        reverse=True,
    )
    rows = rows[:limit]
    titles = fetch_movie_titles([row["movie_id"] for row in rows if row["movie_id"]])
    regions = get_supervisor_regions()

    return [
        {
            "chunk_index": row["chunk_index"],
            "movie_id": row["movie_id"],
            "movie_title": titles.get(row["movie_id"], "Unknown movie"),
            "region_id": row["region_id"],
            "region_name": regions.get(row["region_id"], build_region_payload(row["region_id"]))["name"],
            "served_from": row["served_from"],
            "response_ms": row["response_ms"],
            "accessed_at": row["accessed_at"].isoformat() if row["accessed_at"] else None,
        }
        for row in rows
    ]


@app.on_event("startup")
async def startup_event() -> None:
    ensure_directories()
    await asyncio.to_thread(normalize_access_log_schemas)


@app.post("/upload")
async def upload_video(
    file: UploadFile = File(...),
    title: str = Form(...),
    genre: str = Form(""),
    release_year: int = Form(...),
):
    ensure_directories()

    file_extension = Path(file.filename or "video.mp4").suffix or ".mp4"
    connection = get_db_connection()

    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO movies (title, genre, release_year)
                    VALUES (%s, %s, %s)
                    RETURNING id
                    """,
                    (title, genre or None, release_year),
                )
                movie_id = cursor.fetchone()[0]

        raw_dir = RAW_DIR / str(movie_id)
        raw_dir.mkdir(parents=True, exist_ok=True)
        source_file = raw_dir / f"original{file_extension}"
        await save_upload_file(file, source_file)

        await generate_hls_variants(source_file, movie_id)
        duration_sec = await probe_duration_seconds(source_file)

        master_manifest_path = get_master_manifest_path(movie_id)
        master_manifest_path.parent.mkdir(parents=True, exist_ok=True)
        master_manifest_path.write_text(build_master_manifest(movie_id), encoding="utf-8")
        manifest_path = master_manifest_path.relative_to(VIDEO_DIR).as_posix()

        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE movies
                    SET duration_sec = %s, manifest_path = %s
                    WHERE id = %s
                    """,
                    (duration_sec, manifest_path, movie_id),
                )
                insert_resolution_and_chunks(cursor, movie_id)

        return {"movie_id": movie_id, "manifest_path": f"/manifest/{movie_id}"}
    except Exception as exc:
        if "movie_id" in locals():
            shutil.rmtree(RAW_DIR / str(movie_id), ignore_errors=True)
            shutil.rmtree(MOVIES_DIR / str(movie_id), ignore_errors=True)
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute("DELETE FROM movies WHERE id = %s", (movie_id,))
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        connection.close()


@app.get("/manifest/{movie_id}")
async def get_manifest(movie_id: int):
    manifest_path = get_master_manifest_path(movie_id)
    if not manifest_path.exists():
        raise HTTPException(status_code=404, detail="Manifest not found")
    return FileResponse(manifest_path, media_type="application/vnd.apple.mpegurl")


@app.get("/stream/{movie_id}/{resolution}/index.m3u8")
async def get_resolution_playlist(movie_id: int, resolution: str):
    playlist_path = ensure_child_path(get_movie_dir(movie_id), resolution, "index.m3u8")
    if not playlist_path.exists():
        raise HTTPException(status_code=404, detail="Playlist not found")
    return FileResponse(playlist_path, media_type="application/vnd.apple.mpegurl")


@app.get("/stream/{movie_id}/{resolution}/{chunk_filename}")
async def get_chunk(
    movie_id: int,
    resolution: str,
    chunk_filename: str,
    background_tasks: BackgroundTasks,
):
    chunk_index = parse_chunk_index(chunk_filename)
    started = time.perf_counter()
    serving_region_id = ACTIVE_REGION_ID

    if serving_region_id in EDGE_REGION_IDS:
        cached_chunk = find_cached_chunk_for_region(
            serving_region_id,
            movie_id,
            resolution,
            chunk_filename,
        )
        if cached_chunk:
            chunk_content = await read_file_bytes(cached_chunk)
            await simulate_region_latency(serving_region_id)
            response_ms = int((time.perf_counter() - started) * 1000)
            log_cache_hit(serving_region_id, movie_id, response_ms, chunk_index)
            return Response(content=chunk_content, media_type="video/mp2t")

    origin_chunk_path = ensure_child_path(get_movie_dir(movie_id), resolution, chunk_filename)
    if not origin_chunk_path.exists():
        raise HTTPException(status_code=404, detail="Chunk not found")

    chunk_content = await read_file_bytes(origin_chunk_path)
    await simulate_region_latency(ORIGIN_REGION_ID)
    response_ms = int((time.perf_counter() - started) * 1000)
    log_origin_access(movie_id, response_ms, chunk_index)

    if serving_region_id in EDGE_REGION_IDS:
        background_tasks.add_task(populate_cache_for_movie, movie_id)

    return Response(content=chunk_content, media_type="video/mp2t")


@app.get("/cache/status")
async def get_cache_status():
    connection = get_supervisor_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    cs.region_id,
                    r.name,
                    cs.movie_id,
                    cs.is_cached,
                    cs.cached_at,
                    cs.last_hit,
                    cs.hit_count
                FROM cache_status cs
                JOIN regions r ON r.id = cs.region_id
                ORDER BY cs.movie_id, cs.region_id
                """
            )
            rows = cursor.fetchall()
    finally:
        connection.close()

    titles = fetch_movie_titles([row[2] for row in rows])
    return JSONResponse(
        [
            {
                "region_id": row[0],
                "region_name": row[1],
                "movie_id": row[2],
                "movie_title": titles.get(row[2]),
                "is_cached": row[3],
                "cached_at": row[4].isoformat() if row[4] else None,
                "last_hit": row[5].isoformat() if row[5] else None,
                "hit_count": row[6],
            }
            for row in rows
        ]
    )


@app.post("/cache/evict")
async def evict_cache(request: CacheEvictRequest):
    if request.region_id not in EDGE_REGION_IDS:
        raise HTTPException(status_code=400, detail="region_id must be an edge cache region")

    local_path_value = None
    node_connection = get_node_connection(request.region_id)
    try:
        with node_connection:
            with node_connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT local_path
                    FROM cache_nodes
                    WHERE region_id = %s
                      AND movie_id = %s
                    """,
                    (request.region_id, request.movie_id),
                )
                row = cursor.fetchone()
                local_path_value = row[0] if row else None

                cursor.execute(
                    """
                    DELETE FROM cache_nodes
                    WHERE region_id = %s
                      AND movie_id = %s
                    """,
                    (request.region_id, request.movie_id),
                )
    finally:
        node_connection.close()

    try:
        cache_path = validate_cache_root(request.region_id, request.movie_id, local_path_value)
    except ValueError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    await asyncio.to_thread(delete_cache_directory, cache_path)
    mark_cache_uncached(request.region_id, request.movie_id)

    return {
        "region_id": request.region_id,
        "movie_id": request.movie_id,
        "evicted": True,
    }


@app.get("/debug/trace")
async def get_debug_trace(limit: int = 50):
    bounded_limit = max(1, min(limit, 200))
    traces = await asyncio.to_thread(get_recent_chunk_traces, bounded_limit)
    return JSONResponse(traces)


@app.get("/debug/region")
async def get_debug_region():
    region = await asyncio.to_thread(get_supervisor_region, ACTIVE_REGION_ID)
    if not region:
        raise HTTPException(status_code=404, detail="Active region not found")
    return region


@app.post("/debug/region/{region_id}")
async def set_debug_region(region_id: int):
    global ACTIVE_REGION_ID

    region = await asyncio.to_thread(get_supervisor_region, region_id)
    if not region:
        raise HTTPException(status_code=404, detail="Region not found")

    ACTIVE_REGION_ID = region_id
    return region


@app.get("/latency/ping")
async def get_latency_ping():
    region_pings = await asyncio.gather(
        *(ping_region(region_id) for region_id in REGION_PROFILES)
    )
    return JSONResponse(region_pings)


@app.get("/movies")
async def list_movies():
    connection = get_db_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT id, title, genre, release_year, duration_sec, manifest_path, created_at
                FROM movies
                ORDER BY id DESC
                """
            )
            rows = cursor.fetchall()
    finally:
        connection.close()

    movies = [
        {
            "id": row[0],
            "title": row[1],
            "genre": row[2],
            "release_year": row[3],
            "duration_sec": row[4],
            "manifest_path": row[5],
            "created_at": row[6].isoformat() if row[6] else None,
        }
        for row in rows
    ]
    return JSONResponse(movies)


@app.get("/health")
async def healthcheck():
    return {"status": "ok"}


app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
