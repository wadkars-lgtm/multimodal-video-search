"""
FastAPI application.

Search endpoints:
  GET /                             — HTML search UI (Jinja2 + HTMX)
  GET /health                       — liveness probe
  GET /search?q=<query>&size=<n>    — BM25 full-text search over video buckets (JSON)
  GET /ui/search?q=<query>          — BM25 full-text search (HTML fragment for HTMX)
  GET /clip/{video_id}/{bucket_sec} — reconstruct and serve a 5-second clip

Admin endpoints:
  GET  /admin                       — pipeline management UI
  GET  /admin/status                — pipeline status JSON
  GET  /admin/status-html           — pipeline status HTML fragment (HTMX)
  GET  /admin/logs/{job_id}         — SSE stream of job output
  POST /admin/download              — download videos via yt-dlp
  POST /admin/ingest                — run ingest pipeline
  POST /admin/annotate/start        — start CPU annotation workers (Docker)
  POST /admin/annotate/stop         — stop CPU annotation workers (Docker)
  POST /admin/fuse                  — run Bytewax temporal fusion (Docker)
  POST /admin/index/start           — start index worker (Docker)
  POST /admin/index/stop            — stop index worker (Docker)
  POST /admin/reset                 — delete ES index / Kafka topics / MongoDB
"""

import asyncio
import json as _json
import logging
import os
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from src.clipper import clip_around_bucket
from src.config import get_settings
from src.elastic import make_client

logger = logging.getLogger(__name__)

app = FastAPI(
    title="Multimodal Video Search",
    description="Netflix-style multimodal video search — YOLO + Whisper + spaCy + Elasticsearch",
    version="0.1.0",
)

# ---------------------------------------------------------------------------
# Static files and templates
# ---------------------------------------------------------------------------
_BASE_DIR = Path(__file__).parent

app.mount("/static", StaticFiles(directory=str(_BASE_DIR / "static")), name="static")
_templates = Jinja2Templates(directory=str(_BASE_DIR / "templates"))

# Module-level Elasticsearch client — instantiated lazily on first request.
# The client object does not open a connection until the first API call.
_es: Any = None


def _get_es() -> Any:
    global _es
    if _es is None:
        _es = make_client(get_settings().es_host)
    return _es


# ---------------------------------------------------------------------------
# Response models
# ---------------------------------------------------------------------------


class SearchHit(BaseModel):
    video_id: str
    bucket_sec: int
    score: float
    search_text: str
    objects: list[str]
    entities: list[dict]


class SearchResponse(BaseModel):
    query: str
    total: int
    hits: list[SearchHit]


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "multimodal-video-search", "version": "0.1.0"}


# ---------------------------------------------------------------------------
# HTML UI routes
# ---------------------------------------------------------------------------


@app.get("/", response_class=HTMLResponse)
async def index(request: Request) -> HTMLResponse:
    """Serve the main search page."""
    # New Starlette 1.x signature: TemplateResponse(request, name, context).
    # `request` is passed as the first positional arg; do NOT include it in context.
    return _templates.TemplateResponse(request, "index.html")


@app.get("/ui/search", response_class=HTMLResponse)
def ui_search(
    request: Request,
    q: str = Query("", description="Search query"),
    size: int = Query(10, ge=1, le=100, description="Maximum number of results"),
) -> HTMLResponse:
    """
    HTMX endpoint — returns an HTML fragment (not JSON) for the results area.

    Returns an empty fragment when q is blank so typing into the search box
    and then clearing it leaves the results area empty rather than showing an error.
    """
    q = q.strip()
    if not q:
        return _templates.TemplateResponse(
            request,
            "_results.html",
            {"hits": [], "query": "", "total": 0, "error": None, "es_info": None},
        )

    settings = get_settings()
    es_info = {"host": settings.es_host, "index": settings.es_index}

    try:
        es = _get_es()
        # Query mode detection:
        #   "quoted phrase"  → exact match_phrase with slop=2 (allows minor gaps)
        #   multiple words   → most words must match (75%) + phrase boost for ranking
        #   single word      → plain BM25 match
        if q.startswith('"') and q.endswith('"') and len(q) > 2:
            phrase = q[1:-1].strip()
            # Quoted: same 75% word-match threshold as unquoted so bucket-boundary
            # splits don't kill results; match_phrase boost ranks exact hits higher.
            es_query = {
                "bool": {
                    "must": {
                        "match": {
                            "search_text": {
                                "query": phrase,
                                "operator": "or",
                                "minimum_should_match": "75%",
                            }
                        }
                    },
                    "should": {
                        "match_phrase": {"search_text": {"query": phrase, "slop": 3}}
                    },
                }
            }
        elif " " in q:
            es_query = {
                "bool": {
                    "must": {
                        "match": {
                            "search_text": {
                                "query": q,
                                "operator": "or",
                                "minimum_should_match": "75%",
                            }
                        }
                    },
                    "should": {
                        "match_phrase": {"search_text": {"query": q, "slop": 2}}
                    },
                }
            }
        else:
            es_query = {"match": {"search_text": q}}

        result = es.search(
            index=settings.es_index,
            query=es_query,
            size=size,
            # collapse ensures one result per video (best-scoring bucket).
            # video_id is type:keyword so collapsing is supported.
            collapse={"field": "video_id"},
        )
    except Exception as exc:
        logger.error(f"Elasticsearch search failed for query={q!r}: {exc}")
        return _templates.TemplateResponse(
            request,
            "_results.html",
            {
                "hits": [],
                "query": q,
                "total": 0,
                "error": str(exc),
                "es_info": es_info,
            },
        )

    hits = []
    for hit in result["hits"]["hits"]:
        src = hit["_source"]
        hits.append(
            {
                "video_id": src["video_id"],
                "bucket_sec": src["bucket_sec"],
                "score": round(float(hit["_score"]), 3),
                "search_text": src.get("search_text", ""),
                "objects": src.get("objects", []),
                "entities": src.get("entities", []),
            }
        )

    # With collapse, len(hits) == unique videos returned.
    # total.value is the pre-collapse match count; use it to indicate
    # "X unique videos from Y matching seconds".
    total_buckets = result["hits"]["total"]["value"]
    logger.info(
        f"ui_search q={q!r} → {total_buckets} matching buckets, "
        f"{len(hits)} unique video(s) returned"
    )

    return _templates.TemplateResponse(
        request,
        "_results.html",
        {
            "hits": hits,
            "query": q,
            "total": total_buckets,
            "error": None,
            "es_info": es_info,
        },
    )


@app.get("/search", response_model=SearchResponse)
def search(
    q: str = Query(..., min_length=1, description="Full-text search query"),
    size: int = Query(10, ge=1, le=100, description="Maximum number of results to return"),
) -> SearchResponse:
    """
    Search video buckets using BM25 full-text search on the search_text field.

    Each hit corresponds to a 1-second temporal bucket in a video.
    Use the video_id and bucket_sec from the response to request a clip
    via GET /clip/{video_id}/{bucket_sec}.
    """
    settings = get_settings()
    es = _get_es()

    result = es.search(
        index=settings.es_index,
        query={"match": {"search_text": q}},
        size=size,
        collapse={"field": "video_id"},
    )

    hits = []
    for hit in result["hits"]["hits"]:
        src = hit["_source"]
        hits.append(
            SearchHit(
                video_id=src["video_id"],
                bucket_sec=src["bucket_sec"],
                score=float(hit["_score"]),
                search_text=src.get("search_text", ""),
                objects=src.get("objects", []),
                entities=src.get("entities", []),
            )
        )

    return SearchResponse(
        query=q,
        total=result["hits"]["total"]["value"],
        hits=hits,
    )


# ---------------------------------------------------------------------------
# Admin — job tracking (one-shot tasks)
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).parent.parent

# job_id → list of output lines; None sentinel appended when the job finishes.
_job_logs: dict[str, list] = {}


async def _run_subprocess_job(
    job_id: str,
    cmd: list[str],
    *,
    track_as: str | None = None,
) -> None:
    """Run a short-lived subprocess, capture stdout+stderr into _job_logs.

    If *track_as* is given the process is also registered in _worker_procs under
    that name so the status bar reflects its running / exited state.
    """
    _job_logs[job_id] = []
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            cwd=str(_REPO_ROOT),
            env={**os.environ},
        )
        if track_as:
            _worker_procs[track_as] = proc
        async for line_bytes in proc.stdout:  # type: ignore[union-attr]
            line = line_bytes.decode("utf-8", errors="replace").rstrip()
            _job_logs[job_id].append(line)
            if track_as:
                _worker_logs.setdefault(track_as, []).append(line)
        await proc.wait()
        _job_logs[job_id].append(f"[exit {proc.returncode}]")
    except Exception as exc:
        _job_logs[job_id].append(f"[ERROR] {exc}")
    _job_logs[job_id].append(None)  # sentinel


# ---------------------------------------------------------------------------
# Admin — long-running worker processes
# ---------------------------------------------------------------------------

# Workers started by the admin UI and managed in-process (no Docker needed).
# Each runs as a background asyncio subprocess; output streams into _worker_logs.
_ANNOTATION_WORKERS = [
    "object-worker",
    "transcription-worker",
    "ner-worker",
    "raw-annotation-sink",
]
_INDEX_WORKERS = ["index-worker"]
_FUSE_WORKERS = ["fuse-worker"]

_WORKER_CMDS: dict[str, list[str]] = {
    "object-worker":        [sys.executable, "-m", "workers.object_worker"],
    "transcription-worker": [sys.executable, "-m", "workers.transcription_worker"],
    "ner-worker":           [sys.executable, "-m", "workers.ner_worker"],
    "raw-annotation-sink":  [sys.executable, "-m", "workers.raw_annotation_sink"],
    "fuse-worker":          [sys.executable, "-m", "fusion.bytewax_fusion"],
    "index-worker":         [sys.executable, "-m", "workers.index_worker"],
}

# name → running Process (None if never started or already exited)
_worker_procs: dict[str, Any] = {}
# name → rolling list of output lines
_worker_logs: dict[str, list] = {}


async def _launch_worker(name: str) -> str:
    """Start a worker process. Returns a one-line status message."""
    proc = _worker_procs.get(name)
    if proc is not None and proc.returncode is None:
        return f"{name}: already running (PID {proc.pid})"
    cmd = _WORKER_CMDS[name]
    _worker_logs[name] = []
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            cwd=str(_REPO_ROOT),
            env={**os.environ},
        )
        _worker_procs[name] = proc
        asyncio.create_task(_drain_worker(name, proc))
        return f"{name}: started (PID {proc.pid})"
    except Exception as exc:
        return f"{name}: FAILED to start — {exc}"


async def _drain_worker(name: str, proc: Any) -> None:
    """Continuously read worker stdout into _worker_logs."""
    async for line_bytes in proc.stdout:  # type: ignore[union-attr]
        _worker_logs.setdefault(name, []).append(
            line_bytes.decode("utf-8", errors="replace").rstrip()
        )
    await proc.wait()
    _worker_logs.setdefault(name, []).append(f"[exit {proc.returncode}]")


async def _stop_worker(name: str) -> str:
    """Terminate a worker process. Returns a one-line status message."""
    proc = _worker_procs.get(name)
    if proc is None or proc.returncode is not None:
        return f"{name}: not running"
    try:
        proc.terminate()
        await asyncio.wait_for(proc.wait(), timeout=10)
        return f"{name}: stopped (was PID {proc.pid})"
    except asyncio.TimeoutError:
        proc.kill()
        return f"{name}: killed (was PID {proc.pid})"
    except Exception as exc:
        return f"{name}: error — {exc}"


# ---------------------------------------------------------------------------
# Admin — HTML page
# ---------------------------------------------------------------------------


@app.get("/admin", response_class=HTMLResponse)
async def admin_page(request: Request) -> HTMLResponse:
    return _templates.TemplateResponse(request, "admin.html")


# ---------------------------------------------------------------------------
# Admin — status
# ---------------------------------------------------------------------------


@app.get("/admin/status")
async def admin_status() -> dict:
    """Return pipeline status: ES bucket count, video file count, worker states."""
    result: dict = {"es": {}, "video_count": 0, "workers": {}}
    settings = get_settings()

    # ES bucket count
    try:
        es = _get_es()
        if es.indices.exists(index=settings.es_index):
            count_resp = es.count(index=settings.es_index)
            result["es"] = {"status": "ok", "bucket_count": int(count_resp["count"])}
        else:
            result["es"] = {"status": "no_index", "bucket_count": 0}
    except Exception as exc:
        result["es"] = {"status": "error", "error": str(exc), "bucket_count": 0}

    # Video files on disk
    try:
        result["video_count"] = len(list(Path(settings.data_dir).glob("*.mp4")))
    except Exception:
        result["video_count"] = 0

    # Worker process states
    for name in list(_WORKER_CMDS.keys()):
        proc = _worker_procs.get(name)
        if proc is None:
            result["workers"][name] = "not started"
        elif proc.returncode is None:
            result["workers"][name] = f"running (PID {proc.pid})"
        else:
            result["workers"][name] = f"exited ({proc.returncode})"

    return result


@app.get("/admin/status-html", response_class=HTMLResponse)
async def admin_status_html(request: Request) -> HTMLResponse:
    status = await admin_status()
    return _templates.TemplateResponse(
        request,
        "_admin_status.html",
        {
            "es": status["es"],
            "video_count": status["video_count"],
            "workers": status["workers"],
        },
    )


# ---------------------------------------------------------------------------
# Admin — SSE log streams
# ---------------------------------------------------------------------------


@app.get("/admin/logs/{job_id}")
async def admin_logs(job_id: str) -> StreamingResponse:
    """SSE stream of output lines from a one-shot job."""
    async def _generate():
        pos = 0
        for _ in range(20):           # wait up to 2 s for the job to register
            if job_id in _job_logs:
                break
            await asyncio.sleep(0.1)

        while True:
            if job_id not in _job_logs:
                yield "data: [job not found]\n\n"
                return
            logs = _job_logs[job_id]
            while pos < len(logs):
                line = logs[pos]
                pos += 1
                if line is None:
                    yield "data: [DONE]\n\n"
                    return
                yield f"data: {line.replace(chr(10), ' ')}\n\n"
            await asyncio.sleep(0.1)

    return StreamingResponse(_generate(), media_type="text/event-stream")


@app.get("/admin/worker-logs/{name}")
async def admin_worker_logs(name: str) -> StreamingResponse:
    """SSE stream of live output from a long-running worker process."""
    if name not in _WORKER_CMDS:
        raise HTTPException(status_code=404, detail=f"Unknown worker: {name!r}")

    async def _generate():
        pos = 0
        while True:
            logs = _worker_logs.get(name, [])
            while pos < len(logs):
                line = logs[pos]
                pos += 1
                yield f"data: {line.replace(chr(10), ' ')}\n\n"
            await asyncio.sleep(0.2)

    return StreamingResponse(_generate(), media_type="text/event-stream")


# ---------------------------------------------------------------------------
# Admin — pipeline operations
# ---------------------------------------------------------------------------


@app.post("/admin/download")
async def admin_download(
    movie_name: str = Query(..., description="Movie name (e.g. 'Forrest Gump')"),
    count: int = Query(5, ge=1, le=50),
    max_duration: int = Query(180, ge=10, le=600),
) -> dict:
    settings = get_settings()
    job_id = str(uuid.uuid4())
    asyncio.create_task(_run_subprocess_job(job_id, [
        sys.executable,
        str(_REPO_ROOT / "scripts" / "download_audio_videos.py"),
        "--movie", movie_name,
        "--count", str(count),
        "--max-duration", str(max_duration),
        "--dest", settings.data_dir,
    ]))
    return {"job_id": job_id}


@app.post("/admin/ingest")
async def admin_ingest(
    movie_name: str | None = Query(None, description="Ingest only this movie (default: all)"),
) -> dict:
    job_id = str(uuid.uuid4())
    cmd = [sys.executable, "-m", "pipelines.ingest_videos"]
    if movie_name:
        cmd += ["--movie", movie_name]
    asyncio.create_task(_run_subprocess_job(job_id, cmd))
    return {"job_id": job_id}


@app.get("/admin/config/movies")
def admin_config_movies() -> list[str]:
    """Return the movie list from the movies config file (one name per line).

    Reads the file on every request so edits are reflected immediately without
    a container restart.  Returns an empty list if the file is missing.
    """
    settings = get_settings()
    path = Path(settings.movies_config)
    if not path.is_absolute():
        path = _REPO_ROOT / path
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        logger.warning(f"Movies config not found: {path}")
        return []
    return [l.strip() for l in lines if l.strip() and not l.strip().startswith("#")]


@app.get("/admin/movies")
def admin_movies() -> list[dict]:
    """Return the list of movies registered in MongoDB."""
    from src.mongo import get_client, get_db, get_movies  # noqa: PLC0415
    settings = get_settings()
    client = get_client(settings.mongo_uri)
    db = get_db(client, settings.mongo_db)
    movies = get_movies(db)
    client.close()
    return movies


@app.post("/admin/annotate/start")
async def admin_annotate_start() -> dict:
    """Start object-worker, transcription-worker, ner-worker, raw-annotation-sink."""
    job_id = str(uuid.uuid4())
    asyncio.create_task(_start_workers_job(job_id, _ANNOTATION_WORKERS))
    return {"job_id": job_id}


@app.post("/admin/annotate/stop")
async def admin_annotate_stop() -> dict:
    job_id = str(uuid.uuid4())
    asyncio.create_task(_stop_workers_job(job_id, _ANNOTATION_WORKERS))
    return {"job_id": job_id}


@app.post("/admin/fuse")
async def admin_fuse() -> dict:
    """Run Bytewax temporal fusion — streams output inline until the process exits."""
    job_id = str(uuid.uuid4())
    # fuse-worker is one-shot: reads annotation topics to EOF, writes buckets, exits.
    # Use _run_subprocess_job so the client SSE stream stays open and shows all
    # fusion output, ending with [DONE] only when the process actually exits.
    # This is different from long-running workers (annotate/index) which are launched
    # in the background and streamed separately.
    asyncio.create_task(_run_subprocess_job(job_id, _WORKER_CMDS["fuse-worker"], track_as="fuse-worker"))
    return {"job_id": job_id}


@app.post("/admin/index/start")
async def admin_index_start() -> dict:
    job_id = str(uuid.uuid4())
    asyncio.create_task(_start_workers_job(job_id, _INDEX_WORKERS))
    return {"job_id": job_id}


@app.post("/admin/index/stop")
async def admin_index_stop() -> dict:
    job_id = str(uuid.uuid4())
    asyncio.create_task(_stop_workers_job(job_id, _INDEX_WORKERS))
    return {"job_id": job_id}


async def _start_workers_job(job_id: str, names: list[str]) -> None:
    _job_logs[job_id] = []
    for name in names:
        _job_logs[job_id].append(await _launch_worker(name))
    _job_logs[job_id].append(None)


async def _stop_workers_job(job_id: str, names: list[str]) -> None:
    _job_logs[job_id] = []
    for name in names:
        _job_logs[job_id].append(await _stop_worker(name))
    _job_logs[job_id].append(None)


@app.post("/admin/reset")
async def admin_reset(
    delete_es: bool = Query(True),
    delete_topics: bool = Query(True),
    delete_mongo: bool = Query(True),
    delete_movies: bool = Query(False),
    delete_videos: bool = Query(False),
) -> dict:
    job_id = str(uuid.uuid4())
    asyncio.create_task(_run_reset_job(job_id, delete_es, delete_topics, delete_mongo, delete_movies, delete_videos))
    return {"job_id": job_id}


async def _run_reset_job(
    job_id: str, delete_es: bool, delete_topics: bool, delete_mongo: bool, delete_movies: bool, delete_videos: bool,
) -> None:
    _job_logs[job_id] = []

    def _log(msg: str) -> None:
        _job_logs[job_id].append(msg)

    settings = get_settings()

    try:
        # Stop all running workers first so their Kafka group memberships are
        # released before we try to delete topics/groups.  Kafka refuses to
        # delete a group that still has active members.
        all_workers = list(_WORKER_CMDS.keys())
        running = [n for n in all_workers if _worker_procs.get(n) and _worker_procs[n].returncode is None]
        if running:
            _log(f"Stopping {len(running)} running worker(s) before reset: {', '.join(running)}")
            for name in running:
                msg = await _stop_worker(name)
                _log(f"  {msg}")
            # Give librdkafka a moment to close connections and send LeaveGroup.
            await asyncio.sleep(3)
            _log("Workers stopped.")

        if delete_es:
            _log(f"Deleting ES index '{settings.es_index}'…")
            try:
                es = _get_es()
                if es.indices.exists(index=settings.es_index):
                    es.indices.delete(index=settings.es_index)
                    _log("  ✓ ES index deleted.")
                else:
                    _log("  ES index does not exist, skipping.")
            except Exception as exc:
                _log(f"  ERROR: {exc}")

        if delete_topics:
            topics = [
                "video.ingested", "annotation.objects", "annotation.transcripts",
                "annotation.entities", "bucket.fused", "index.completed", "processing.errors",
            ]
            groups = [
                "object-worker-group",
                "transcription-worker-group",
                "ner-worker-group",
                "raw-annotation-sink-group",
                "index-worker-group",
            ]
            # Use the Kafka AdminClient directly — the API container has no Docker
            # binary so docker compose exec rpk ... silently fails every time.
            _log(f"Deleting Kafka topics via AdminClient: {', '.join(topics)}")
            try:
                from confluent_kafka.admin import AdminClient  # noqa: PLC0415
                admin = AdminClient({"bootstrap.servers": settings.redpanda_brokers})

                fs = admin.delete_topics(topics, operation_timeout=15)
                for t, f in fs.items():
                    try:
                        f.result()
                        _log(f"  ✓ topic deleted: {t}")
                    except Exception as exc:
                        _log(f"  topic {t}: {exc}")

                _log(f"Deleting consumer groups: {', '.join(groups)}")
                gfs = admin.delete_groups(groups)
                for g, f in gfs.items():
                    try:
                        f.result()
                        _log(f"  ✓ group deleted: {g}")
                    except Exception as exc:
                        _log(f"  group {g}: {exc}")
            except Exception as exc:
                _log(f"  ERROR: {exc}")

        if delete_mongo:
            _log("Clearing MongoDB collections…")
            try:
                from pymongo import MongoClient  # noqa: PLC0415
                client = MongoClient(settings.mongo_uri)
                db = client[settings.mongo_db]
                for coll in [
                    "videos", "raw_object_annotations", "raw_transcript_annotations",
                    "raw_entity_annotations", "temporal_buckets",
                ]:
                    n = db[coll].delete_many({}).deleted_count
                    _log(f"  {coll}: {n} doc(s) deleted")
                client.close()
            except Exception as exc:
                _log(f"  ERROR: {exc}")

        if delete_movies:
            _log("Clearing movies registry…")
            try:
                from pymongo import MongoClient  # noqa: PLC0415
                client = MongoClient(settings.mongo_uri)
                db = client[settings.mongo_db]
                db.drop_collection("movies")
                _log("  movies collection dropped.")
                client.close()
            except Exception as exc:
                _log(f"  ERROR: {exc}")

        if delete_videos:
            _log(f"Deleting videos from '{settings.data_dir}'…")
            try:
                import glob as _glob  # noqa: PLC0415
                patterns = ["*.mp4", "*.avi", "*.mov", "*.mkv", ".yt_dlp_archive"]
                total = 0
                for pattern in patterns:
                    for f in Path(settings.data_dir).glob(pattern):
                        f.unlink()
                        total += 1
                _log(f"  {total} file(s) deleted.")
            except Exception as exc:
                _log(f"  ERROR: {exc}")

        _log("Reset complete.")
    except Exception as exc:
        _log(f"[FATAL] {exc}")

    _job_logs[job_id].append(None)  # sentinel


# ---------------------------------------------------------------------------
# Clip endpoint
# ---------------------------------------------------------------------------


@app.get("/clip/{video_id}/{bucket_sec}")
def clip(video_id: str, bucket_sec: int) -> FileResponse:
    """
    Reconstruct and serve a 5-second MP4 clip centred on the matched bucket.

    The clip is extracted from the source video using FFmpeg (libx264/aac re-encode)
    and cached in CLIPS_DIR as {video_id}_{bucket_sec}.mp4.
    Subsequent requests for the same clip return the cached file.
    """
    settings = get_settings()

    try:
        clip_path = clip_around_bucket(
            video_id=video_id,
            bucket_sec=bucket_sec,
            data_dir=settings.data_dir,
            clips_dir=settings.clips_dir,
        )
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return FileResponse(
        path=str(clip_path),
        media_type="video/mp4",
        filename=clip_path.name,
    )
