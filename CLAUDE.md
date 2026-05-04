# CLAUDE.md — Multimodal Video Search POC

This file is the persistent context for Claude Code across all sessions on this project.
Update it as architecture decisions are made, reversed, or refined.

---

## What this project is

A local proof-of-concept of Netflix-style multimodal video search, inspired by:
https://netflixtechblog.com/powering-multimodal-intelligence-for-video-search-3e0020cf1202

The goal is to process short video clips, extract visual objects (YOLO), speech
transcripts (faster-whisper), and named entities (spaCy), fuse them into 1-second
temporal buckets, index those buckets in Elasticsearch, and expose a search UI
that returns the matched scene and reconstructs a 5-second clip around it.

This is a **learning-oriented POC**. Clarity and runnability on a local machine
take priority over production hardening.

---

## Architecture

```
video files
    │
    ▼
ingest_videos.py ──► video.ingested (Redpanda)
                            │
          ┌─────────────────┼─────────────────┐
          ▼                 ▼                 ▼
   object-worker   transcription-worker   (future)
   (YOLO frames)   (faster-whisper)
          │                 │
          ▼                 ▼
  annotation.objects  annotation.transcripts
                            │
                            ▼
                       ner-worker (spaCy)
                            │
                            ▼
                    annotation.entities
                            │
          ┌─────────────────┤
          │                 │
          ▼                 ▼
  raw-annotation-sink   bytewax-fusion-worker
  (MongoDB raw cols)    (1-second bucket state)
                            │
                            ▼
                      bucket.fused (Redpanda)
                            │
                            ▼
                      index-worker
                      ┌─────┴──────┐
                      ▼            ▼
                  MongoDB       Elasticsearch
              temporal_buckets  video_buckets
                                    │
                                    ▼
                              FastAPI /search
                              FastAPI /clip
                                    │
                                    ▼
                          HTML UI (Jinja2 + HTMX)
```

---

## Core design principles

**MongoDB is the source of truth. Elasticsearch is the serving index.**
Never query MongoDB for user-facing scene search. MongoDB stores raw annotations
and fused buckets durably. Elasticsearch is rebuilt from those if needed.

**All writes are upserts.**
Re-running any part of the pipeline must not create duplicates. Stable composite
keys are defined for every collection and index document.

**1-second temporal buckets are the unit of search.**
All modalities are normalised into `(video_id, bucket_sec)` keys. Interval
annotations that span multiple seconds are fanned out across every overlapping
bucket.

**Redpanda carries events between workers.**
Workers are decoupled. Each consumes one or more topics and emits to another.
Consumer group names must be explicit so restart behaviour is predictable.

---

## Technology choices and rationale

| Component | Choice | Why |
|---|---|---|
| Event bus | Redpanda | Kafka-compatible, single binary, no ZooKeeper, easy local Docker |
| Stream processing | Bytewax | Python-native, no JVM, integrates directly with model code |
| Raw + fused store | MongoDB | Schemaless enough for evolving annotation payloads |
| Search index | Elasticsearch | BM25 text search now, dense_vector fields ready for v2 CLIP embeddings |
| Object detection | YOLO (ultralytics) | Fast, accurate, well-maintained Python API |
| Transcription | faster-whisper | CTranslate2 backend, CUDA-accelerated, good timestamp resolution |
| NER | spaCy en_core_web_sm | Lightweight, fast, sufficient for PERSON/ORG/GPE/LOC in v1 |
| API | FastAPI | Async, typed, Jinja2 templating built in |
| UI | FastAPI + Jinja2 + HTMX | Server-rendered HTML, dynamic search without a JS build step or Node.js |
| Clip reconstruction | FFmpeg | Re-encode path (`libx264 + aac`) for frame accuracy |

---

## Decisions log

### 2026-05-04 — UI: Jinja2 + HTMX instead of Streamlit
Streamlit was the original plan. Replaced with FastAPI-served Jinja2 templates
and HTMX for a richer, more controllable HTML UI without introducing a Node.js
build step. HTMX is loaded from CDN — no npm required.

### 2026-05-04 — PyTorch excluded from pyproject.toml
PyTorch requires a CUDA-specific index URL (`--index-url https://download.pytorch.org/whl/cu128`)
that cannot be expressed in standard pyproject.toml dependencies. It must be
installed separately. See RUNBOOK.md § 2.

### 2026-05-04 — types-pymongo removed from dev extras
Package was retired from PyPI. pymongo>=4.0 ships its own PEP 561 type stubs,
so a separate stubs package is unnecessary.

### 2026-05-04 — Bytewax pinned to >=0.21,<0.22
The Bytewax dataflow API changed significantly across minor versions (0.16→0.18→0.21).
Pinning the minor prevents silent API breakage during a fresh install.

### 2026-05-04 — No separate UI Docker service
The original design doc listed a `ui` service separate from `api`. After switching
from Streamlit to FastAPI + Jinja2 + HTMX, the UI is served by the same FastAPI
process as the API. There is one `api` container that handles both API endpoints
and HTML template rendering. No second service is needed.

### 2026-05-04 — Dockerfile split: CPU vs GPU
Two Dockerfiles exist to keep image sizes and dependency sets appropriate per service:
- `Dockerfile.cpu` (`python:3.11-slim` base) — used by `api`, `ner-worker`,
  `raw-annotation-sink`, `index-worker`, `bytewax-fusion-worker`. No ML frameworks.
- `Dockerfile.gpu` (`pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime` base) — used by
  `object-worker` (YOLO) and `transcription-worker` (faster-whisper). GPU workers are
  not yet in docker-compose; they will be added in Milestones 3 and 4 with
  `deploy.resources.reservations.devices` to expose the NVIDIA GPU.

---

## Redpanda topics

| Topic | Producer | Consumers |
|---|---|---|
| `video.ingested` | ingest_videos.py | object-worker, transcription-worker |
| `annotation.objects` | object-worker | raw-annotation-sink, bytewax-fusion-worker |
| `annotation.transcripts` | transcription-worker | ner-worker, raw-annotation-sink, bytewax-fusion-worker |
| `annotation.entities` | ner-worker | raw-annotation-sink, bytewax-fusion-worker |
| `bucket.fused` | bytewax-fusion-worker | index-worker |
| `index.completed` | index-worker | (observability only) |
| `processing.errors` | all workers | (observability only) |

---

## MongoDB collections and idempotency keys

| Collection | Upsert key |
|---|---|
| `videos` | `video_id` |
| `raw_object_annotations` | `video_id + model + model_version + start_sec + end_sec` |
| `raw_transcript_annotations` | `video_id + model + model_version + start_sec + end_sec` |
| `raw_entity_annotations` | `video_id + model + model_version + start_sec + end_sec` |
| `temporal_buckets` | `video_id + bucket_sec` |

---

## Elasticsearch index

Index name: `video_buckets`
Document id: `{video_id}:{bucket_sec}`

BM25 text search in v1. Fields `text_embedding` and `visual_embedding` are
reserved as `dense_vector` for v2 hybrid search (not mapped yet).

---

## Temporal fusion rules

- Bucket size: 1 second.
- Point detection (single frame): maps to `floor(timestamp_sec)`.
- Interval annotation `[start_sec, end_sec)`: maps to every bucket `b` where
  `start_sec < b+1 AND end_sec > b`.
- Merge behaviour per bucket:
  - `objects`: dedupe by label, keep highest confidence.
  - `transcript_text`: concatenate, dedupe exact repeated segments.
  - `entities`: dedupe by `(text, label)`.
  - `search_text`: concatenation of object labels + entity text + transcript text.

**Open question (unresolved):** When does Bytewax emit a `bucket.fused` event?
Options: (a) flush on end-of-stream, (b) timer-based watermark, (c) explicit
flush signal after all workers for a video complete. Not yet decided — this needs
a concrete answer before implementing `bytewax_fusion.py`.

---

## GPU environment

Hardware: NVIDIA RTX 5090 (Blackwell, SM_120)
Required driver: 570.0 or later
CUDA version: 12.8
PyTorch base image (Docker GPU containers): `pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime`

As of 2026-05-04 the GPU driver is not yet installed. `nvidia-smi` fails.
PyTorch reports `cuda.is_available() == False`.

---

## v1 non-goals

Do not implement until v1 works end to end:

- Face recognition / character identity
- CLIP visual embeddings
- Vector / hybrid search
- Scene or shot boundary detection
- Object tracking across frames
- Multi-language translation
- Exactly-once Kafka semantics
- Authentication
- Kubernetes / distributed deployment

---

## v2 ideas (do not build yet)

1. CLIP embeddings for visual semantic search.
2. Sentence-transformer embeddings on `search_text`.
3. Hybrid BM25 + vector search in Elasticsearch.
4. Shot boundary detection.
5. Vision-language model scene labels.
6. Confidence-aware search ranking.
7. Reranking over top hits.
8. Video timeline visualisation in the UI.

---

## Repo layout

```
multimodal-video-search/
  CLAUDE.md               ← this file
  RUNBOOK.md              ← setup and operational steps
  pyproject.toml          ← dependencies and tooling config
  docker-compose.yml      ← infrastructure services (Milestone 1)
  .env.example            ← environment variable template (Milestone 1)

  scripts/
    create_venv.ps1       ← Windows venv setup
    create_venv.sh        ← Linux/macOS venv setup

  docker/
    Dockerfile.cpu        ← base image for CPU containers
    Dockerfile.gpu        ← base image for GPU containers (CUDA 12.8)

  data/
    videos/               ← input video clips
    clips/                ← reconstructed 5-second output clips (gitignored)

  app/
    api.py                ← FastAPI app: /health, /search, /clip, template routes
    templates/            ← Jinja2 HTML templates (populated in Milestone 10)
    static/               ← CSS and JS assets (populated in Milestone 10)

  pipelines/
    ingest_videos.py      ← discovers videos, writes to Mongo, emits video.ingested

  workers/
    object_worker.py      ← YOLO consumer/producer
    transcription_worker.py
    ner_worker.py
    raw_annotation_sink.py
    index_worker.py

  fusion/
    bytewax_fusion.py     ← temporal bucket fusion dataflow

  src/
    config.py             ← settings loaded from .env
    schemas.py            ← Pydantic event and document models
    redpanda.py           ← producer/consumer helpers
    mongo.py              ← MongoDB client and collection accessors
    elastic.py            ← Elasticsearch client and index helpers
    video_utils.py        ← ffprobe metadata extraction
    clipper.py            ← FFmpeg clip reconstruction
    models/
      object_detector.py
      transcriber.py
      ner.py
      embedder.py         ← placeholder for v2 CLIP/sentence-transformer

  tests/
    test_bucket_mapping.py
    test_temporal_overlap.py
    test_clip_reconstruction.py
```

---

## Milestones

| # | Name | Status |
|---|---|---|
| 0 | Repo skeleton, pyproject.toml, scripts | Done |
| 1 | docker-compose.yml, Dockerfiles, .env.example, /health | Done |
| 2 | Video ingestion pipeline | Not started |
| 3 | Object detection worker | Not started |
| 4 | Transcription worker | Not started |
| 5 | NER worker | Not started |
| 6 | Raw annotation persistence | Not started |
| 7 | Bytewax temporal fusion | Not started |
| 8 | Elasticsearch indexing | Not started |
| 9 | Search API + clip reconstruction | Not started |
| 10 | HTML UI (Jinja2 + HTMX) | Not started |
| 11 | README and demo script | Not started |
