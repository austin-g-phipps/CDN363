import asyncio
import os
import re
import shutil
from pathlib import Path
from typing import Any

import psycopg2
from fastapi import FastAPI, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from psycopg2.extras import RealDictCursor


DATA_DIR = Path("/data")
RAW_DIR = DATA_DIR / "raw"
MOVIES_DIR = DATA_DIR / "movies"
DEMO_CHUNK_ID = 1
DEMO_CHUNK_BYTES = b"demo-origin-chunk-1\n"
CHUNK_RE = re.compile(r"chunk_(\d+)\.ts$")

RESOLUTIONS = [
    {"label": "720p", "width": 1280, "height": 720, "bitrate_kbps": 2500},
    {"label": "480p", "width": 854, "height": 480, "bitrate_kbps": 1200},
    {"label": "360p", "width": 640, "height": 360, "bitrate_kbps": 600},
]

app = FastAPI(title="CDN Origin API")


def get_connection():
    return psycopg2.connect(
        host=os.environ["ORIGIN_DB_HOST"],
        dbname=os.environ["ORIGIN_DB_NAME"],
        user=os.environ["ORIGIN_DB_USER"],
        password=os.environ["ORIGIN_DB_PASSWORD"],
        connect_timeout=3,
    )


def ensure_directories() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MOVIES_DIR.mkdir(parents=True, exist_ok=True)


def ensure_child_path(root: Path, relative_path: str) -> Path:
    resolved_root = root.resolve()
    resolved_path = resolved_root.joinpath(relative_path).resolve()
    if not resolved_path.is_relative_to(resolved_root):
        raise HTTPException(status_code=400, detail="Invalid media path")
    return resolved_path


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


async def save_upload(upload: UploadFile, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("wb") as output:
        while chunk := await upload.read(1024 * 1024):
            output.write(chunk)
    await upload.close()


async def probe_duration_seconds(file_path: Path) -> int | None:
    try:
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
    except Exception:
        return None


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
            "-preset",
            "veryfast",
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


def parse_chunk_durations(playlist_path: Path) -> list[float]:
    durations: list[float] = []
    for line in playlist_path.read_text(encoding="utf-8").splitlines():
        if line.startswith("#EXTINF:"):
            durations.append(float(line.split(":", 1)[1].split(",", 1)[0]))
    return durations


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
        durations = parse_chunk_durations(playlist_path)

        for index, chunk_path in enumerate(sorted(playlist_path.parent.glob("chunk_*.ts"))):
            duration = durations[index] if index < len(durations) else None
            relative_path = chunk_path.relative_to(DATA_DIR).as_posix()
            cursor.execute(
                """
                INSERT INTO chunks (
                    resolution_id,
                    chunk_index,
                    file_path,
                    duration_sec,
                    file_size_bytes
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    resolution_id,
                    index,
                    relative_path,
                    duration,
                    chunk_path.stat().st_size,
                ),
            )


def seed_demo_chunk() -> None:
    ensure_directories()
    demo_path = DATA_DIR / str(DEMO_CHUNK_ID)
    if not demo_path.exists():
        demo_path.write_bytes(DEMO_CHUNK_BYTES)

    connection = get_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1 FROM chunks WHERE id = %s", (DEMO_CHUNK_ID,))
                if cursor.fetchone():
                    return

                cursor.execute(
                    """
                    INSERT INTO movies (title, genre, release_year, duration_sec, manifest_path)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    ("Demo CDN Chunk", "Demo", 2026, 1, None),
                )
                movie_id = cursor.fetchone()[0]
                cursor.execute(
                    """
                    INSERT INTO resolutions (movie_id, label, width, height, bitrate_kbps)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (movie_id, "source", 1, 1, 1),
                )
                resolution_id = cursor.fetchone()[0]
                cursor.execute(
                    """
                    INSERT INTO chunks (
                        id,
                        resolution_id,
                        chunk_index,
                        file_path,
                        duration_sec,
                        file_size_bytes
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        DEMO_CHUNK_ID,
                        resolution_id,
                        0,
                        str(DEMO_CHUNK_ID),
                        1,
                        len(DEMO_CHUNK_BYTES),
                    ),
                )
                cursor.execute("SELECT setval('chunks_id_seq', (SELECT MAX(id) FROM chunks))")
    finally:
        connection.close()


def fetch_chunk_file_path(chunk_id: int) -> Path:
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT file_path FROM chunks WHERE id = %s", (chunk_id,))
            row = cursor.fetchone()
    finally:
        connection.close()

    if row:
        schema_path = ensure_child_path(DATA_DIR, row[0])
        if schema_path.exists():
            return schema_path

    direct_path = ensure_child_path(DATA_DIR, str(chunk_id))
    if direct_path.exists():
        return direct_path

    raise HTTPException(status_code=404, detail="Chunk not found")


def fetch_movies() -> list[dict[str, Any]]:
    connection = get_connection()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT id, title, genre, release_year, duration_sec, manifest_path, created_at
                FROM movies
                ORDER BY id DESC
                """
            )
            rows = cursor.fetchall()
            return [
                {
                    **dict(row),
                    "is_playable": bool(row["manifest_path"]),
                }
                for row in rows
            ]
    finally:
        connection.close()


def fetch_movie(movie_id: int) -> dict[str, Any] | None:
    connection = get_connection()
    try:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(
                """
                SELECT id, title, genre, release_year, duration_sec, manifest_path, created_at
                FROM movies
                WHERE id = %s
                """,
                (movie_id,),
            )
            movie = cursor.fetchone()
            if not movie:
                return None

            cursor.execute(
                """
                SELECT
                    r.id AS resolution_id,
                    r.label,
                    r.width,
                    r.height,
                    r.bitrate_kbps,
                    c.id AS chunk_id,
                    c.chunk_index,
                    c.file_path,
                    c.duration_sec,
                    c.file_size_bytes
                FROM resolutions r
                LEFT JOIN chunks c ON c.resolution_id = r.id
                WHERE r.movie_id = %s
                ORDER BY r.bitrate_kbps DESC NULLS LAST, r.id, c.chunk_index
                """,
                (movie_id,),
            )
            rows = cursor.fetchall()
    finally:
        connection.close()

    resolutions: dict[int, dict[str, Any]] = {}
    for row in rows:
        resolution_id = row["resolution_id"]
        resolution = resolutions.setdefault(
            resolution_id,
            {
                "id": resolution_id,
                "label": row["label"],
                "width": row["width"],
                "height": row["height"],
                "bitrate_kbps": row["bitrate_kbps"],
                "chunks": [],
            },
        )
        if row["chunk_id"] is not None:
            resolution["chunks"].append(
                {
                    "id": row["chunk_id"],
                    "chunk_index": row["chunk_index"],
                    "file_path": row["file_path"],
                    "duration_sec": row["duration_sec"],
                    "file_size_bytes": row["file_size_bytes"],
                }
            )

    payload = dict(movie)
    payload["resolutions"] = list(resolutions.values())
    payload["is_playable"] = bool(movie["manifest_path"])
    return payload


def fetch_resolution(movie_id: int, label: str) -> dict[str, Any] | None:
    movie = fetch_movie(movie_id)
    if not movie:
        return None
    for resolution in movie["resolutions"]:
        if resolution["label"] == label:
            return resolution
    return None


def build_master_manifest(movie: dict[str, Any], region: str) -> str:
    lines = ["#EXTM3U", "#EXT-X-VERSION:3"]
    for resolution in movie["resolutions"]:
        if not resolution["chunks"]:
            continue
        bandwidth = int(resolution["bitrate_kbps"] or 1) * 1000
        width = int(resolution["width"] or 1)
        height = int(resolution["height"] or 1)
        label = resolution["label"]
        lines.append(
            f"#EXT-X-STREAM-INF:BANDWIDTH={bandwidth},RESOLUTION={width}x{height}"
        )
        lines.append(f"/playlist/{movie['id']}/{label}.m3u8?region={region}")
    return "\n".join(lines) + "\n"


def build_media_playlist(resolution: dict[str, Any], region: str) -> str:
    chunks = resolution["chunks"]
    max_duration = max((float(chunk["duration_sec"] or 1) for chunk in chunks), default=1)
    target_duration = max(1, int(max_duration + 0.999))
    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:3",
        f"#EXT-X-TARGETDURATION:{target_duration}",
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
    ]
    for chunk in chunks:
        duration = float(chunk["duration_sec"] or target_duration)
        lines.append(f"#EXTINF:{duration:.3f},")
        lines.append(f"/{region}/chunk/{chunk['id']}")
    lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


@app.on_event("startup")
async def startup_event() -> None:
    seed_demo_chunk()


@app.post("/upload")
async def upload_video(
    file: UploadFile = File(...),
    title: str = Form(...),
    genre: str = Form(""),
    release_year: int = Form(...),
):
    ensure_directories()
    connection = get_connection()
    movie_id: int | None = None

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

        extension = Path(file.filename or "video.mp4").suffix or ".mp4"
        source_file = RAW_DIR / str(movie_id) / f"original{extension}"
        await save_upload(file, source_file)
        await generate_hls_variants(source_file, movie_id)
        duration = await probe_duration_seconds(source_file)

        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE movies
                    SET duration_sec = %s,
                        manifest_path = %s
                    WHERE id = %s
                    """,
                    (duration, f"/manifest/{movie_id}", movie_id),
                )
                insert_resolution_and_chunks(cursor, movie_id)

        return {
            "movie_id": movie_id,
            "manifest_path": f"/manifest/{movie_id}",
        }
    except Exception as exc:
        if movie_id is not None:
            shutil.rmtree(RAW_DIR / str(movie_id), ignore_errors=True)
            shutil.rmtree(MOVIES_DIR / str(movie_id), ignore_errors=True)
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute("DELETE FROM movies WHERE id = %s", (movie_id,))
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        connection.close()


@app.get("/chunk/{chunk_id}")
async def get_chunk(chunk_id: int):
    return FileResponse(fetch_chunk_file_path(chunk_id), media_type="video/mp2t")


@app.get("/manifest/{movie_id}")
async def get_manifest(
    movie_id: int,
    region: str = Query("west", pattern="^(west|east)$"),
):
    movie = fetch_movie(movie_id)
    if not movie:
        raise HTTPException(status_code=404, detail="Movie not found")
    if not movie["is_playable"]:
        raise HTTPException(status_code=404, detail="Movie does not have an HLS manifest")
    return Response(
        content=build_master_manifest(movie, region),
        media_type="application/vnd.apple.mpegurl",
    )


@app.get("/playlist/{movie_id}/{label}.m3u8")
async def get_playlist(
    movie_id: int,
    label: str,
    region: str = Query("west", pattern="^(west|east)$"),
):
    resolution = fetch_resolution(movie_id, label)
    if not resolution:
        raise HTTPException(status_code=404, detail="Resolution not found")
    return Response(
        content=build_media_playlist(resolution, region),
        media_type="application/vnd.apple.mpegurl",
    )


@app.get("/movies")
async def list_movies():
    return fetch_movies()


@app.get("/movies/{movie_id}")
async def get_movie(movie_id: int):
    movie = fetch_movie(movie_id)
    if not movie:
        raise HTTPException(status_code=404, detail="Movie not found")
    return movie


@app.get("/health")
async def healthcheck():
    return {"status": "ok"}


app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
