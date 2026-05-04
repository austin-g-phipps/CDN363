# CDN363 Mini CDN

CDN363 is a Dockerized mini CDN demo for Netflix-style HLS streaming. It uses FastAPI, PostgreSQL, `ffmpeg`, a shared Docker video volume, a supervisor database, an origin database, and two simulated edge cache nodes.

The app lets you upload a video, transcode it into HLS variants, stream chunks through the CDN API, simulate geographic latency, inspect cache status, switch active regions, and watch a live chunk request trace in the browser.

## Stack

| Container | Role | Host port |
| --- | --- | --- |
| `cdn-origin` | PostgreSQL source of truth for movies, resolutions, chunks, origin access logs | `5433` |
| `cdn-node1` | PostgreSQL edge metadata/log DB for US-West / Los Angeles | `5434` |
| `cdn-node2` | PostgreSQL edge metadata/log DB for US-East / New York | `5435` |
| `cdn-supervisor` | PostgreSQL supervisor DB for regions, users, and cache status | `5436` |
| `cdn-api` | FastAPI upload, streaming, cache routing, debug endpoints, browser UI | `8000` |

The shared Docker volume `video-storage` stores raw uploads, generated HLS files, and simulated cached copies under `/videos`.

## Start

Prerequisite: Docker Desktop.

```bash
docker compose up -d --build
```

If schemas changed or you are coming from an older version, reset the database volumes first. This deletes local database data.

```bash
docker compose down -v
docker compose up -d --build
```

Check containers:

```bash
docker compose ps
```

## Upload A Video

```bash
curl -X POST http://localhost:8000/upload ^
  -F "file=@myvideo.mp4" ^
  -F "title=My Video" ^
  -F "genre=Home" ^
  -F "release_year=2025"
```

The upload endpoint saves the raw file, then runs `ffmpeg` sequentially for `1080p`, `720p`, `480p`, and `360p`. The request does not return until transcoding and metadata inserts finish, so short demo clips are recommended.

Watch API logs while processing:

```bash
docker logs -f cdn-api
```

## Browser UI

Open:

```text
http://localhost:8000
```

The UI includes:

- Movie list and HLS.js playback.
- Node latency panel for Origin, US-West, and US-East.
- Active region switcher for Origin (local), US-West (LA), and US-East (NY).
- Request trace panel with recent chunk requests, route label, latency, serving region, and timestamp.

When you switch to a new edge region while a movie is playing, the UI evicts that movie from the newly selected edge node. The next chunk visibly routes through Origin first, then later chunks route from the edge after the cache is stored.

## Cache Routing Model

Origin is the permanent source of truth and always has the media files.

For chunk requests:

- If the active edge region has the movie cached, the API serves the chunk from that edge cache and logs `served_from = edge`.
- If the active edge region does not have the movie cached, the API serves from Origin, logs `served_from = origin`, then asynchronously copies the movie into the edge cache.
- If Origin is the active region, chunks are served directly from Origin.

UI route labels:

- `cached -> serve` means the selected edge served the chunk.
- `not cached -> origin -> serve -> store` means the selected edge was cold, so Origin served it and cache fill started.

## Useful Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/upload` | Upload and transcode a video |
| `GET` | `/movies` | List uploaded movies |
| `GET` | `/manifest/{movie_id}` | Return the HLS master manifest |
| `GET` | `/stream/{movie_id}/{resolution}/index.m3u8` | Return a resolution playlist |
| `GET` | `/stream/{movie_id}/{resolution}/{chunk_filename}` | Serve one HLS chunk through CDN routing |
| `GET` | `/cache/status` | Show supervisor cache state by region/movie |
| `POST` | `/cache/evict` | Evict one movie from one edge region |
| `GET` | `/latency/ping` | Measure/simulate latency for all regions |
| `GET` | `/debug/region` | Get active debug region |
| `POST` | `/debug/region/{region_id}` | Set active debug region |
| `GET` | `/debug/trace?limit=50` | Return recent enriched chunk access logs |

Example cache eviction:

```bash
curl -X POST http://localhost:8000/cache/evict ^
  -H "Content-Type: application/json" ^
  -d "{\"region_id\":2,\"movie_id\":1}"
```

## Database Connections

Use these PostgreSQL settings in DataGrip or another SQL client:

- Host: `localhost`
- User: `admin`
- Password: `yourpassword`
- Database: `movie_cdn`

Ports:

- Origin: `5433`
- US-West edge: `5434`
- US-East edge: `5435`
- Supervisor: `5436`

Important tables:

- Origin: `movies`, `resolutions`, `chunks`, `access_logs`
- Edge nodes: `cache_nodes`, `access_logs`
- Supervisor: `regions`, `users`, `cache_status`

## Validation Commands

```bash
py -3 -m py_compile .\api\app\main.py
docker compose config --quiet
```

Live checks after the stack is running:

```bash
curl http://localhost:8000/latency/ping
curl http://localhost:8000/debug/region
curl "http://localhost:8000/debug/trace?limit=10"
```

## File Map

- `init.sql`: schema loaded by Origin and both edge node databases.
- `supervisor.sql`: schema and seed data loaded by the supervisor database.
- `docker-compose.yml`: container, volume, port, and environment configuration.
- `api/app/main.py`: FastAPI upload, streaming, cache, latency, and debug logic.
- `api/app/static/index.html`: browser UI.
- `codex-logs.txt`: implementation changelog.

## Teammate Sync Notes

Commit source files rather than relying on local Docker volumes. The key files are:

- `init.sql`
- `supervisor.sql`
- `docker-compose.yml`
- `api/app/main.py`
- `api/app/static/index.html`
- `README.md`
- `codex-logs.txt`

If you change schema initialization, teammates should recreate volumes with `docker compose down -v` before starting the stack again.
