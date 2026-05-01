import asyncio
import os
import re
import shutil
import time
from pathlib import Path

import aiofiles
import psycopg2
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles


DB_CONFIG = {
    "host": os.getenv("DB_HOST", "cdn-origin"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "yourpassword"),
    "dbname": os.getenv("DB_NAME", "movie_cdn"),
}

VIDEO_DIR = Path(os.getenv("VIDEO_DIR", "/videos"))
RAW_DIR = VIDEO_DIR / "raw"
MOVIES_DIR = VIDEO_DIR / "movies"

RESOLUTIONS = [
    {"label": "720p", "width": 1280, "height": 720, "bitrate_kbps": 2500},
    {"label": "480p", "width": 854, "height": 480, "bitrate_kbps": 1200},
]

CHUNK_INDEX_RE = re.compile(r"chunk_(\d+)\.ts$")

app = FastAPI(title="Mini Netflix CDN")


def get_db_connection():
    return psycopg2.connect(**DB_CONFIG)


def ensure_directories() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    MOVIES_DIR.mkdir(parents=True, exist_ok=True)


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


@app.on_event("startup")
async def startup_event() -> None:
    ensure_directories()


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
    playlist_path = MOVIES_DIR / str(movie_id) / resolution / "index.m3u8"
    if not playlist_path.exists():
        raise HTTPException(status_code=404, detail="Playlist not found")
    return FileResponse(playlist_path, media_type="application/vnd.apple.mpegurl")


@app.get("/stream/{movie_id}/{resolution}/{chunk_filename}")
async def get_chunk(movie_id: int, resolution: str, chunk_filename: str):
    chunk_path = MOVIES_DIR / str(movie_id) / resolution / chunk_filename
    if not chunk_path.exists():
        raise HTTPException(status_code=404, detail="Chunk not found")

    started = time.perf_counter()
    async with aiofiles.open(chunk_path, "rb") as chunk_file:
        chunk_content = await chunk_file.read()
    chunk_match = CHUNK_INDEX_RE.search(chunk_filename)
    chunk_index = int(chunk_match.group(1)) if chunk_match else None
    response_ms = int((time.perf_counter() - started) * 1000)

    connection = get_db_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO access_logs (movie_id, region_id, served_from, response_ms, chunk_index)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (movie_id, 1, "origin", response_ms, chunk_index),
                )
    finally:
        connection.close()

    return Response(content=chunk_content, media_type="video/mp2t")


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
