#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
run_pipeline.py — full end-to-end pipeline runner via the admin API.

Calls every admin endpoint in sequence:
  1. Reset       — clear ES index, Kafka topics, MongoDB, downloaded videos
  2. Download    — clips for each movie in config/movies.txt (via yt-dlp)
  3. Ingest      — register videos in MongoDB, emit video.ingested events
  4. Annotate    — start YOLO + Whisper + spaCy workers (Python subprocesses);
                   press Enter when annotation is complete, then stop workers
  5. Fuse        — run Bytewax temporal fusion, wait until it exits
  6. Index       — start index worker, wait until ES count stabilises, stop it

Requirements:
  - API running at BASE_URL (default http://localhost:8000)
  - Python venv with:  pip install -e ".[workers,ui]"

Usage:
  python scripts/run_pipeline.py
  python scripts/run_pipeline.py --base-url http://localhost:8000
  python scripts/run_pipeline.py --skip-reset --skip-download
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# ---------------------------------------------------------------------------
# Movies config — read from config/movies.txt (one name per line)
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parent.parent
_MOVIES_CONFIG = _REPO_ROOT / "config" / "movies.txt"

# Default download settings applied to every movie in the config file.
_DEFAULT_COUNT = 5
_DEFAULT_MAX_DURATION = 180


def _load_movies() -> list[str]:
    """Read movie names from config/movies.txt. Blank lines and # comments ignored."""
    try:
        lines = _MOVIES_CONFIG.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        print(f"WARNING: Movies config not found: {_MOVIES_CONFIG}", file=sys.stderr)
        return []
    return [l.strip() for l in lines if l.strip() and not l.strip().startswith("#")]


DEFAULT_BASE_URL = "http://localhost:8000"

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------


def _build_url(base: str, path: str, params: dict | None = None) -> str:
    url = base.rstrip("/") + path
    if params:
        url += "?" + urllib.parse.urlencode({k: str(v) for k, v in params.items()})
    return url


def api_post(base: str, path: str, params: dict | None = None) -> dict:
    url = _build_url(base, path, params)
    req = urllib.request.Request(url, method="POST", data=b"")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def api_get(base: str, path: str) -> dict:
    url = _build_url(base, path)
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read())


def stream_job(base: str, job_id: str, prefix: str = "  ") -> None:
    """Read a one-shot job's SSE stream, print lines until [DONE]."""
    url = _build_url(base, f"/admin/logs/{job_id}")
    try:
        with urllib.request.urlopen(url, timeout=600) as resp:
            for raw in resp:
                line = raw.decode("utf-8", errors="replace").rstrip()
                if not line.startswith("data:"):
                    continue
                text = line[5:].strip()
                if text == "[DONE]":
                    return
                if text:
                    print(prefix + text, flush=True)
    except Exception as exc:
        print(f"{prefix}[stream error: {exc}]", flush=True)


# ---------------------------------------------------------------------------
# Wait / poll helpers
# ---------------------------------------------------------------------------


def wait_for_api(base: str, max_wait: int = 60) -> bool:
    url = _build_url(base, "/health")
    for i in range(max_wait):
        try:
            urllib.request.urlopen(url, timeout=2)
            return True
        except Exception:
            if i == 0:
                print("  Waiting for API", end="", flush=True)
            print(".", end="", flush=True)
            time.sleep(1)
    print()
    return False


def poll_worker_done(base: str, name: str, timeout: int = 1800, interval: int = 5) -> bool:
    """Poll /admin/status until the named worker has exited. Returns True on success."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            data = api_get(base, "/admin/status")
            state = data.get("workers", {}).get(name, "unknown")
            print(f"  {name}: {state}", flush=True)
            if "exited" in state:
                return True
        except Exception as exc:
            print(f"  [status error: {exc}]", flush=True)
        time.sleep(interval)
    return False


def poll_es_stable(
    base: str,
    min_count: int = 1,
    stable_rounds: int = 3,
    interval: int = 5,
) -> int:
    """Poll ES bucket count until non-zero and stable. Returns final count."""
    prev, stable = 0, 0
    while stable < stable_rounds:
        time.sleep(interval)
        try:
            data = api_get(base, "/admin/status")
            count = data.get("es", {}).get("bucket_count", 0)
            print(f"  ES buckets indexed: {count}", flush=True)
            if count >= min_count and count == prev:
                stable += 1
            else:
                stable = 0
            prev = count
        except Exception as exc:
            print(f"  [status error: {exc}]", flush=True)
    return prev


# ---------------------------------------------------------------------------
# Formatting
# ---------------------------------------------------------------------------


def step_banner(n: int, total: int, label: str) -> None:
    print(f"\n[{n}/{total}] {label}")
    print("─" * 60)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the full multimodal video search pipeline via the admin API.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--base-url", default=DEFAULT_BASE_URL, metavar="URL",
        help=f"Admin API base URL (default: {DEFAULT_BASE_URL})",
    )
    parser.add_argument("--skip-reset",    action="store_true", help="Skip reset step")
    parser.add_argument("--skip-download", action="store_true", help="Skip video download")
    parser.add_argument("--skip-ingest",   action="store_true", help="Skip ingest step")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    total = 6

    print()
    print("╔══════════════════════════════════════════════════════════╗")
    print("║  Multimodal Video Search — Full Pipeline Runner          ║")
    print("╚══════════════════════════════════════════════════════════╝")
    print(f"\n  API: {base}")

    if not wait_for_api(base):
        print("\nERROR: API not responding. Start it first:")
        print("  uvicorn app.api:app --reload --port 8000")
        sys.exit(1)
    print(" ready.\n")

    # ── 1. Reset ─────────────────────────────────────────────────────────────
    step_banner(1, total, "Reset pipeline")
    if args.skip_reset:
        print("  skipped (--skip-reset).")
    else:
        resp = api_post(base, "/admin/reset", {
            "delete_es":     "true",
            "delete_topics": "true",
            "delete_mongo":  "true",
            "delete_videos": "true",
        })
        stream_job(base, resp["job_id"])

    # ── 2. Download ──────────────────────────────────────────────────────────
    step_banner(2, total, "Download video clips")
    if args.skip_download:
        print("  skipped (--skip-download).")
    else:
        movies = _load_movies()
        if not movies:
            print(f"  No movies found in {_MOVIES_CONFIG} — skipping download.")
        else:
            print(f"  Movies from config: {', '.join(movies)}\n")
            for movie_name in movies:
                print(f"\n  ▶ {movie_name}")
                resp = api_post(base, "/admin/download", {
                    "movie_name": movie_name,
                    "count": _DEFAULT_COUNT,
                    "max_duration": _DEFAULT_MAX_DURATION,
                })
                stream_job(base, resp["job_id"])

    # ── 3. Ingest ─────────────────────────────────────────────────────────────
    step_banner(3, total, "Ingest videos → MongoDB + Redpanda")
    if args.skip_ingest:
        print("  skipped (--skip-ingest).")
    else:
        resp = api_post(base, "/admin/ingest")
        stream_job(base, resp["job_id"])

    # ── 4. Annotate ──────────────────────────────────────────────────────────
    step_banner(4, total, "Annotate (YOLO + Whisper + spaCy)")
    resp = api_post(base, "/admin/annotate/start")
    stream_job(base, resp["job_id"])
    print()
    print("  Workers are running. Watch live output in the admin UI:")
    print(f"  {base}/admin  →  Annotate card  →  Live logs links")
    print()
    print("  Press ENTER when all videos have been processed.")
    print("  (object-worker and transcription-worker log 'Done' per video)")
    try:
        input("  > ")
    except (EOFError, KeyboardInterrupt):
        print()

    print("\n  Stopping annotation workers...")
    resp = api_post(base, "/admin/annotate/stop")
    stream_job(base, resp["job_id"])

    # ── 5. Fuse ───────────────────────────────────────────────────────────────
    step_banner(5, total, "Fuse temporal buckets (Bytewax)")
    resp = api_post(base, "/admin/fuse")
    stream_job(base, resp["job_id"])          # streams inline until fusion exits
    print("  Waiting for fusion to complete...")
    if poll_worker_done(base, "fuse-worker", timeout=600):
        print("  ✓ Fusion complete.")
    else:
        print("  WARNING: fusion timed out. Check the admin UI and retry if needed.")

    # ── 6. Index ──────────────────────────────────────────────────────────────
    step_banner(6, total, "Index fused buckets → Elasticsearch")
    resp = api_post(base, "/admin/index/start")
    stream_job(base, resp["job_id"])
    print("  Polling until ES bucket count stabilises...")
    final_count = poll_es_stable(base, min_count=1, stable_rounds=3)
    print(f"\n  ✓ {final_count} temporal buckets indexed.")

    print("\n  Stopping index worker...")
    resp = api_post(base, "/admin/index/stop")
    stream_job(base, resp["job_id"])

    # ── Done ──────────────────────────────────────────────────────────────────
    print()
    print("╔══════════════════════════════════════════════════════════╗")
    print("║  Pipeline complete!                                      ║")
    print("╚══════════════════════════════════════════════════════════╝")
    print()
    print(f"  Search UI:   {base}/")
    print(f"  Admin page:  {base}/admin")
    print()
    print("  Sample queries to try:")
    print('    run                         ← object label')
    print('    "life is like a box"        ← exact phrase')
    print('    Seattle love               ← multi-word BM25')
    print('    Forrest Gump               ← named entity')
    print('    Andy Dufresne              ← named entity')
    print('    prison                     ← speech keyword')
    print()


if __name__ == "__main__":
    main()
