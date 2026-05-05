# Multimodal Video Search

A local proof-of-concept of Netflix-style multimodal video search.

Videos are processed to extract visual objects (YOLO), speech transcripts (Whisper),
and named entities (spaCy), fused into 1-second temporal buckets, indexed in
Elasticsearch, and served through a live-search HTML UI that streams reconstructed
5-second clips on demand.

Inspired by the [Netflix Tech Blog — Powering Multimodal Intelligence for Video Search](https://netflixtechblog.com/powering-multimodal-intelligence-for-video-search-3e0020cf1202).

---

## Quickstart

### 1 — Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Docker Desktop | 4.x+ | for Redpanda, MongoDB, Elasticsearch |
| Python | 3.11+ | run locally; workers are Python subprocesses |
| FFmpeg | any | needed by yt-dlp for video muxing |

**Windows — FFmpeg:** download from [ffmpeg.org](https://ffmpeg.org/download.html), extract to
`C:\ffmpeg`, add `C:\ffmpeg\bin` to your system `PATH`.

### 2 — Clone and configure

```bash
git clone https://github.com/wadkars-lgtm/multimodal-video-search.git
cd multimodal-video-search
cp .env.example .env          # Linux / macOS / Git Bash
# Copy-Item .env.example .env  # Windows PowerShell
```

### 3 — Create and activate a virtual environment

The pipeline script (`scripts/run_pipeline.py`) runs on the host and calls the
admin API, so it needs a small Python environment with `urllib` (stdlib only — no
extra packages required beyond a standard Python install).

If you also want to run workers or the API directly on the host (outside Docker),
install the full extras into the same venv.

**Linux / macOS / Git Bash**

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[workers,ui]"   # full install — needed to run workers on the host
# pip install -e ".[ui]"         # lighter install — only needed for the pipeline script
```

**Windows PowerShell**

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[workers,ui]"
```

> The venv is only required on the **host** for `scripts/run_pipeline.py` and local
> development.  The Docker API container builds its own isolated environment — no
> host venv is needed for `docker compose up -d --build`.

### 4 — Build and start everything

```bash
docker compose up -d --build
```

This builds the API image and starts the infrastructure and API service:

| Service | Port | Role |
|---|---|---|
| `redpanda` | 19092 | Kafka-compatible event bus |
| `redpanda-console` | 8080 | Event bus UI |
| `mongo` | 27017 | Raw annotations store |
| `elasticsearch` | 9200 | BM25 search index |
| `api` | 8000 | FastAPI — search UI, admin UI, pipeline workers |

> **First build is slow** (~10 min) because PyTorch CPU and the ML frameworks are
> installed into the image. Subsequent `docker compose up -d` starts in seconds.

Open **http://localhost:8000** — search UI.  
Open **http://localhost:8000/admin** — pipeline admin.

---

## Running the pipeline

There are two ways to run the pipeline: the automated script or the admin UI.

### Option A — Pipeline script (fully automated)

Runs reset → download → ingest → annotate → fuse → index by calling the admin API
endpoints. Run it from the host while the API container is up (activate your venv first):

```bash
python scripts/run_pipeline.py
```

Downloads 5 clips each from three 1990s classics (Forrest Gump, The Shawshank Redemption,
Sleepless in Seattle), then processes them end-to-end inside the API container.

The script pauses during annotation and asks you to press Enter when the workers finish.
Watch live output at **http://localhost:8000/admin** (Annotate card → Live logs links).

**Flags:**

```bash
python scripts/run_pipeline.py --skip-reset       # keep existing videos / data
python scripts/run_pipeline.py --skip-download    # use existing data/videos/
python scripts/run_pipeline.py --skip-ingest      # skip to annotation
python scripts/run_pipeline.py --base-url http://localhost:8000
```

### Option B — Admin UI (manual, step-by-step)

Open **http://localhost:8000/admin**. The page has six stage cards, each with a log panel
that streams output live via Server-Sent Events.

| Stage | What it does |
|---|---|
| **1 Download** | Search YouTube and download MP4 clips via yt-dlp |
| **2 Ingest** | Register videos in MongoDB, emit `video.ingested` events to Redpanda |
| **3 Annotate** | Start YOLO, Whisper, spaCy, and raw-annotation-sink workers. Click **Live logs** to watch each worker. Stop them when all videos are processed. |
| **4 Fuse** | Run Bytewax temporal fusion — reads raw annotations from MongoDB and merges them into 1-second buckets. Exits automatically. |
| **5 Index** | Start the Elasticsearch index worker. Stop it once the bucket count stabilises (visible in the status bar). |
| **6 Reset** | Delete ES index, Kafka topics, MongoDB collections, and/or downloaded videos for a clean re-run. |

The **status bar** at the top refreshes every 5 seconds showing ES bucket count, video file
count, and the state of every worker process.

---

## Architecture

Inspired by the Netflix paper: the `annotation.*` Kafka topics are **transport only**.
`raw-annotation-sink` persists everything to MongoDB (the durable store).
Bytewax fusion reads from MongoDB — not Kafka — matching the paper's Cassandra → Flink pattern.

```
data/videos/
    │
    ▼
pipelines/ingest_videos.py ──► video.ingested (Redpanda)
                                        │
                   ┌────────────────────┼────────────────────┐
                   ▼                    ▼                    ▼
           object-worker       transcription-worker     (future)
           (YOLO, 1 fps)       (faster-whisper)
                   │                    │
                   ▼                    ▼
         annotation.objects   annotation.transcripts
                                        │
                                        ▼
                                   ner-worker (spaCy)
                                        │
                                        ▼
                               annotation.entities
                                        │
                      ┌─────────────────┘
                      ▼  (all three annotation.* topics)
             raw-annotation-sink
             (MongoDB durable store)
        ┌────────────────────────────┐
        │  raw_object_annotations    │
        │  raw_transcript_annotations│
        │  raw_entity_annotations    │
        └────────────┬───────────────┘
                     │  (reads after annotation completes)
                     ▼
          fusion/bytewax_fusion.py
          (1-second temporal buckets)
                     │
                     ▼
               bucket.fused (Redpanda)
                     │
                     ▼
               index-worker
                     │
                     ▼
            Elasticsearch
            video_buckets
                     │
                     ▼
           FastAPI /search
           FastAPI /clip
                     │
                     ▼
        http://localhost:8000
        Search UI + Admin UI
```

All pipeline workers (annotation, fusion, indexing) run as Python subprocesses
inside the API container, launched and managed by the admin UI. Only the
infrastructure services (Redpanda, MongoDB, Elasticsearch) and the API container
itself are defined in `docker-compose.yml`.

---

## Admin API endpoints

Every operation in the admin UI is also available as a plain HTTP endpoint.
Use these from scripts, CI, or curl:

| Method | Endpoint | Parameters | Description |
|---|---|---|---|
| POST | `/admin/download` | `movie_name`, `count`, `max_duration` | Download clips via yt-dlp |
| POST | `/admin/ingest` | `movie_name` (optional) | Ingest videos → MongoDB + Redpanda |
| POST | `/admin/annotate/start` | — | Start YOLO + Whisper + spaCy + sink workers |
| POST | `/admin/annotate/stop` | — | Stop annotation workers |
| POST | `/admin/fuse` | — | Run Bytewax temporal fusion |
| POST | `/admin/index/start` | — | Start Elasticsearch index worker |
| POST | `/admin/index/stop` | — | Stop index worker |
| POST | `/admin/reset` | `delete_es`, `delete_topics`, `delete_mongo`, `delete_videos` | Delete pipeline data |
| GET | `/admin/status` | — | JSON: ES count, video count, worker states |
| GET | `/admin/logs/{job_id}` | — | SSE: stream output from a one-shot job |
| GET | `/admin/worker-logs/{name}` | — | SSE: live output from a running worker |

All `POST` endpoints return `{"job_id": "..."}`. Stream the job output with:

```bash
# Start a download and stream its output
curl -s -X POST "http://localhost:8000/admin/download?movie_name=Forrest+Gump&count=3"
# → {"job_id": "abc123"}

curl -N "http://localhost:8000/admin/logs/abc123"
# streams: data: Downloading clip 1...
#          data: [exit 0]
#          data: [DONE]
```

---

## Example search queries

BM25 search runs over `search_text`, which concatenates YOLO object labels,
Whisper transcript, and spaCy entity names for every indexed second of video.

### Multi-word (most words must appear, phrase boost)

```
life was like a box of chocolates
hope is a good thing
sleepless in Seattle
prison escape
```

### Exact phrase (wrap in quotes)

```
"life was like a box of chocolates"
"I had to come to prison to be a crook"
"get busy living"
```

### Named entities

```
Forrest Gump
Andy Dufresne
Tom Hanks
```

### Objects visible in frame (YOLO)

```
person bench
car traffic light
laptop person
```

### Single keyword

```
run
prison
love
hope
rain
```

---

## Resetting for a fresh run

From the admin UI at `/admin`, click **Reset** and check the boxes for what to delete.
The reset endpoint automatically stops any running workers before deleting topics and
consumer groups, so Kafka can cleanly remove the groups.

Or via the API:

```bash
# Full reset — ES index + Kafka topics + MongoDB + downloaded videos
curl -X POST "http://localhost:8000/admin/reset?delete_es=true&delete_topics=true&delete_mongo=true&delete_videos=true"

# Keep videos, reset only the index and events
curl -X POST "http://localhost:8000/admin/reset?delete_es=true&delete_topics=true&delete_mongo=true"
```

After reset, re-run the pipeline script or step through the admin UI again.

---

## Project layout

```
multimodal-video-search/
  README.md                    ← this file
  CLAUDE.md                    ← architecture decisions log
  RUNBOOK.md                   ← detailed setup and milestone checklists
  pyproject.toml               ← dependencies and tooling
  docker-compose.yml           ← infra + API (Redpanda, MongoDB, Elasticsearch, API)
  .env.example                 ← environment variable template

  scripts/
    run_pipeline.py            ← end-to-end pipeline runner (calls admin API)
    download_audio_videos.py   ← yt-dlp CLI wrapper (also called by admin UI)
    create_venv.ps1 / .sh      ← venv setup helpers

  docker/
    Dockerfile.cpu             ← API image (ui + cpu_workers extras)
    Dockerfile.cpu-workers     ← annotation worker image (workers extras + PyTorch CPU)
    Dockerfile.gpu             ← GPU worker image (CUDA 12.8)

  data/
    videos/                    ← input video clips (gitignored)
    clips/                     ← reconstructed 5-second clips (gitignored)

  app/
    api.py                     ← FastAPI: search + clip + admin endpoints
    templates/                 ← index.html, _results.html, admin.html, _admin_status.html
    static/                    ← style.css, htmx.min.js

  pipelines/
    ingest_videos.py           ← one-shot: discover videos → MongoDB + video.ingested

  workers/
    object_worker.py           ← YOLO: video.ingested → annotation.objects
    transcription_worker.py    ← Whisper: video.ingested → annotation.transcripts
    ner_worker.py              ← spaCy: annotation.transcripts → annotation.entities
    raw_annotation_sink.py     ← MongoDB: annotation.* → raw collections
    index_worker.py            ← Elasticsearch: bucket.fused → video_buckets

  fusion/
    bytewax_fusion.py          ← Bytewax: MongoDB raw annotations → bucket.fused

  src/
    config.py                  ← pydantic-settings (reads .env)
    schemas.py                 ← Pydantic event and document models
    redpanda.py                ← Kafka producer/consumer helpers
    mongo.py                   ← MongoDB upsert helpers
    elastic.py                 ← Elasticsearch index and upsert helpers
    clipper.py                 ← FFmpeg clip reconstruction
    models/
      object_detector.py       ← YOLO wrapper
      transcriber.py           ← faster-whisper wrapper
      ner.py                   ← spaCy NER wrapper
```

---

## Redpanda topics

The `annotation.*` topics are **transport only** — their sole consumer is
`raw-annotation-sink`, which persists every event to MongoDB.
Bytewax fusion reads from MongoDB, not from these topics.

| Topic | Producer | Consumer |
|---|---|---|
| `video.ingested` | ingest_videos.py | object-worker, transcription-worker |
| `annotation.objects` | object-worker | raw-annotation-sink |
| `annotation.transcripts` | transcription-worker | ner-worker, raw-annotation-sink |
| `annotation.entities` | ner-worker | raw-annotation-sink |
| `bucket.fused` | bytewax-fusion | index-worker |
| `index.completed` | index-worker | (observability only) |

---

## Stopping

```bash
docker compose down           # stop all containers, keep data volumes
docker compose down -v        # stop + destroy all data (Redpanda, MongoDB, ES)
```

Remove generated clips:
```bash
rm -f data/clips/*.mp4        # Linux / macOS / Git Bash
# Remove-Item data\clips\*.mp4  # Windows PowerShell
```
