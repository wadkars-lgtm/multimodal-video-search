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
                            │  (transport only — Kafka is not the store)
                            ▼
                  raw-annotation-sink
                  (MongoDB durable store)
             ┌──────────────────────────────┐
             │  raw_object_annotations      │
             │  raw_transcript_annotations  │
             │  raw_entity_annotations      │
             └──────────────┬───────────────┘
                            │  (reads after annotation completes)
                            ▼
                  bytewax-fusion-worker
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
                  HTML UI (Jinja2 + HTMX)
```

---

## Core design principles

**MongoDB is the source of truth. Elasticsearch is the serving index.**
Never query MongoDB for user-facing scene search. MongoDB stores raw annotations
durably. Elasticsearch is rebuilt from `bucket.fused` (Kafka) by the index worker,
which seeks to OFFSET_BEGINNING automatically when the index is empty.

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

### 2026-05-04 — Dockerfile.cpu installs full [workers,ui] extras
`Dockerfile.cpu` now installs `.[workers,ui]` (previously `.[ui,cpu_workers]`).
`ultralytics` and `faster-whisper` pull in CPU PyTorch transitively from PyPI —
no CUDA index URL needed for CPU-only inference. The image is larger (~2 GB extra)
but enables the admin UI to start all pipeline workers as `sys.executable -m …`
subprocesses inside the single API container.

### 2026-05-04 — ner-worker, raw-annotation-sink, index-worker gated behind docker-workers profile
These three services previously auto-started with `docker compose up`. They are now
behind `profiles: [docker-workers]` because the admin UI manages them as Python
subprocesses. Running both the compose service and the admin UI subprocess simultaneously
creates duplicate Kafka consumers with the same group-id, causing split reads and missed
messages. Profile gate prevents accidental double-start.

### 2026-05-04 — Dockerfile split: CPU vs GPU
Two Dockerfiles exist to keep image sizes and dependency sets appropriate per service:
- `Dockerfile.cpu` (`python:3.11-slim` base) — used by `api`, `ner-worker`,
  `raw-annotation-sink`, `index-worker`, `bytewax-fusion-worker`. No ML frameworks.
- `Dockerfile.gpu` (`pytorch/pytorch:2.7.0-cuda12.8-cudnn9-runtime` base) — used by
  `object-worker` (YOLO) and `transcription-worker` (faster-whisper). GPU workers are
  not yet in docker-compose; they will be added in Milestones 3 and 4 with
  `deploy.resources.reservations.devices` to expose the NVIDIA GPU.

### 2026-05-04 — docker-compose service rollout plan
Not all services are in docker-compose yet. They are added milestone by milestone:

| Milestone | Services added to compose |
|---|---|
| 1 (done) | redpanda, redpanda-console, mongo, elasticsearch, api |
| 3 | object-worker (GPU) |
| 4 | transcription-worker (GPU) |
| 5 | ner-worker (CPU) |
| 6 | raw-annotation-sink (CPU) |
| 7 | bytewax-fusion-worker (CPU) |
| 8 | index-worker (CPU) |

### 2026-05-04 — Elasticsearch security disabled for local dev
`xpack.security.enabled=false` is set in docker-compose. This removes the need for
TLS certificates and API keys in a local single-node setup. Do not carry this into
any non-local deployment.

### 2026-05-04 — Local dev workflow: infra in Docker, API on host
The preferred inner loop during development is:
1. `docker compose up redpanda redpanda-console mongo elasticsearch -d` — infra only
2. `uvicorn app.api:app --reload --port 8000` — API on the host venv with hot reload

The `api` Docker service is used for integration testing (`docker compose up --build`).
Running the API on the host avoids a full image rebuild on every code change.

### 2026-05-04 — pydantic-settings added to core dependencies
`pydantic-settings>=2.0` was added to `[project] dependencies` in `pyproject.toml`.
It is needed by `src/config.py` (Settings class) and is required by all pipeline
scripts and workers — making it a core rather than optional dependency.

### 2026-05-04 — video_id derived from filename stem
`video_id = Path(file_path).stem` (e.g. `"clip"` for `clip.mp4`).
Chosen for simplicity and human readability in a POC with a flat `data/videos/`
directory.  Collision risk is negligible for a local dev dataset.  If migrating
to a multi-user or shared store, switch to a content-hash or UUID5 of the path.

### 2026-05-04 — .env uses localhost addresses; Docker overrides via environment:
`.env.example` (and therefore `.env`) is written for **host-side scripts** — all
service addresses use `localhost` (e.g. `REDPANDA_BROKERS=localhost:19092`,
`MONGO_URI=mongodb://localhost:27017`, `ES_HOST=http://localhost:9200`,
`DATA_DIR=data/videos`).

Docker containers do **not** rely on `.env` for service discovery.  The
`docker-compose.yml` api service has an explicit `environment:` block that
overrides these variables with Docker-internal hostnames (`redpanda:9092`,
`mongo:27017`, `elasticsearch:9200`, `/data/videos`).  The `environment:` block
takes precedence over `env_file`, so containers always get the right addresses
regardless of what `.env` contains.

`REDPANDA_BROKERS_EXTERNAL` has been removed — it is no longer needed since
`REDPANDA_BROKERS` in `.env` is already the external/localhost address.

### 2026-05-04 — object-worker docker-compose service uses profiles: [gpu-workers]
The `object-worker` service is declared in docker-compose but gated behind
`profiles: [gpu-workers]` so it is **not** started by `docker compose up` or
`docker compose up -d`.  It requires an explicit `--profile gpu-workers` flag
and the NVIDIA runtime.  During development the worker runs directly on the
host venv.  This pattern will apply to `transcription-worker` (Milestone 4) too.

### 2026-05-04 — ObjectAnnotationEvent: one event per sampled frame
Each call to `detector.detect_video()` yields per-frame results.  The worker
emits one `annotation.objects` message per frame (`start_sec == end_sec ==
frame_sec`).  This is a point annotation in the temporal model.  Downstream
fusion fans these point annotations into 1-second buckets.

### 2026-05-04 — YOLO model imports deferred to worker process
`ultralytics` and `opencv-python-headless` are `[workers]` extras.  To avoid
`ImportError` in CPU-only processes (API, ingest script), all imports of these
packages are deferred inside method bodies with `# noqa: PLC0415` comments.
The same pattern applies to `faster-whisper` in the transcription worker.

### 2026-05-04 — yolo_device config setting added; .env.example set to cuda
`YOLO_DEVICE` was added to `src/config.py` (default `"cpu"`) and `.env.example`
(set to `"cuda"` — the intended production value).  The device is passed to both
`YOLO.to(device)` at load time and each `predict()` call so ultralytics never
auto-selects CUDA unexpectedly.

During Milestone 3 testing the RTX 5090 produced two failure modes:
1. `cudaErrorUnknown` — CUDA context partially initialised but driver unstable.
2. `cudaErrorMemoryAllocation` (OOM) — stale CUDA context from a previous crashed
   process held GPU memory; resolved by killing lingering Python processes.

Local `.env` should have `YOLO_DEVICE=cpu` until the GPU driver is confirmed
stable.  `.env.example` keeps `YOLO_DEVICE=cuda` as the target value.

### 2026-05-04 — whisper_device defaults to cpu in config.py
`src/config.py` defaults `whisper_device` to `"cpu"` (not `"cuda"`) so the
config works correctly for all CPU-only components.  The `.env.example` keeps
`WHISPER_DEVICE=cuda` as the intended value for the GPU worker container.
GPU driver is not yet installed (see GPU environment section).

### 2026-05-04 — TranscriptAnnotationEvent: one event per video (all segments)
The transcription worker emits a single `annotation.transcripts` message per
video containing all whisper segments in a `segments` list.  This differs from
the object worker's per-frame pattern because faster-whisper transcribes the
whole audio track in one call and returns all segments together.

- `start_sec` = first segment's start (or 0.0 for silent/empty video)
- `end_sec` = last segment's end (or `event.duration_sec` for silent/empty video)
- `segments` = `[]` for videos with no speech — worker still emits the event so
  downstream consumers (NER, fusion) receive a complete record for every video

The NER worker iterates over segments and processes each text chunk.
The fusion worker maps each segment's `[start_sec, end_sec)` span across buckets.

### 2026-05-04 — faster-whisper compute type: int8 default, float16 for GPU
`src/config.py` defaults `whisper_compute_type` to `"int8"` (CPU-safe, good
accuracy, lowest memory).  `.env.example` has `WHISPER_COMPUTE_TYPE=float16`
(GPU target value — requires CUDA).

Compute type reference:
- `int8`          — CPU-safe, recommended for local dev
- `float16`       — GPU only, fastest inference
- `int8_float16`  — GPU, INT8 activations + FP16 weights (good memory/speed balance)

Local `.env` should have `WHISPER_DEVICE=cpu` and `WHISPER_COMPUTE_TYPE=int8`
until the GPU driver is confirmed stable.

### 2026-05-04 — transcription-worker docker-compose service added (gpu-workers profile)
The `transcription-worker` service is declared in docker-compose using the same
`profiles: [gpu-workers]` pattern as `object-worker`.  Both GPU workers are
started together with `docker compose --profile gpu-workers up`.  During
development both workers run directly on the host venv.

### 2026-05-04 — FiftyOne quickstart-video has no audio; yt-dlp added for transcription testing
The ActivityNet clips downloaded by `scripts/download_sample_videos.py` are
video-only — no audio track.  faster-whisper raises `IndexError` via PyAV when
trying to demux an audio stream that doesn't exist.

Fix applied in `src/models/transcriber.py`: open the file with PyAV before
calling `transcribe()` and return `[]` immediately if `container.streams.audio`
is empty.  PyAV is already installed as a faster-whisper dependency.

`yt-dlp>=2024.1` was added to the `[dataset]` optional extra in `pyproject.toml`
for downloading short YouTube clips with real speech audio.

### 2026-05-04 — download_audio_videos.py: YouTube search via yt-dlp
`scripts/download_audio_videos.py` was created as a companion to
`download_sample_videos.py` for acquiring clips with audio.

Design:
- Uses yt-dlp's `ytsearchN:<query>` to search YouTube (no hardcoded IDs —
  avoids broken links).
- Fetches `count * 2` candidates via flat extract (fast, no download), filters
  to clips ≤ `--max-duration` seconds (default 120s), downloads the first
  `--count` that pass.
- Downloads at ≤480p MP4 + m4a audio (keeps files small; audio quality
  unaffected by video resolution).
- Writes `data/videos/.yt_dlp_archive` so re-running skips already-downloaded
  clips (same idempotency pattern as the rest of the pipeline).
- Default query: `"short english interview clip"` — produces news/interview
  content with clear speech suitable for Whisper.
- Target directory must be passed explicitly: `--dest data/videos`.

### 2026-05-04 — EntityAnnotationEvent: one event per segment (not per video)
The NER worker iterates over all `TranscriptSegment` entries in a
`TranscriptAnnotationEvent` and emits one `EntityAnnotationEvent` per segment
that yields at least one entity.  Segments with no text or no matching entities
are silently skipped — no event is emitted.

This per-segment granularity is intentional: each `EntityAnnotationEvent` inherits
`start_sec`/`end_sec` from its source segment so the fusion worker can fan entities
into the correct 1-second time buckets.  Compare to the object worker (one event
per frame) and transcription worker (one event per video, all segments bundled).

Entity types extracted in v1: PERSON, ORG, GPE, LOC.

### 2026-05-04 — spaCy disabled components: parser and lemmatizer
`spacy.load(model_name, disable=["parser", "lemmatizer"])` is used at load time
to skip pipeline components not needed for NER.  This reduces per-doc latency
significantly — the tok2vec and NER components are all that run.

### 2026-05-04 — ner-worker docker-compose service: CPU, no profile gate
The `ner-worker` docker-compose service uses `Dockerfile.cpu` and has no
`profiles:` block — it starts with `docker compose up` by default.  This is the
correct treatment for CPU workers, contrasted with the `gpu-workers` profile used
by `object-worker` and `transcription-worker`.

### 2026-05-04 — raw-annotation-sink: subscribes to three topics, routes by topic name
`workers/raw_annotation_sink.py` subscribes to `annotation.objects`,
`annotation.transcripts`, and `annotation.entities` in a single consumer
(one Kafka consumer group, one poll loop).  Routing is done by inspecting
`msg.topic()` and calling the appropriate handler + MongoDB upsert helper.

All writes use the existing `upsert_*` helpers in `src/mongo.py` which key on
`(video_id, model, model_version, start_sec, end_sec)` — re-running the sink
against already-persisted events produces no duplicates.

Object and entity upserts log at DEBUG; transcript upserts log at INFO so the
operator can see one line per video without drowning in per-frame noise.

### 2026-05-04 — raw-annotation-sink docker-compose service: CPU, no profile gate
The `raw-annotation-sink` service is the same CPU pattern as `ner-worker` —
`Dockerfile.cpu`, no `profiles:` block, starts with `docker compose up`.
It adds `MONGO_URI: mongodb://mongo:27017` to its environment block (same as
the `api` service) and `depends_on: mongo: condition: service_started`.

### 2026-05-04 — Bytewax fusion: batch mode with fold_final + KafkaSource(tail=False)
The open question about flush timing is resolved: option (a) end-of-stream.

`KafkaSource(tail=False)` reads to the current end of the three annotation
topics and then triggers EOF.  `fold_final` accumulates state per
`(video_id, bucket_sec)` key throughout and emits all buckets atomically on EOF.
The dataflow process then exits.

This is the simplest correct approach for a batch POC where annotation workers
run before the fusion step.  Contrast with option (b) timer watermarks, which
would allow continuous operation but requires reasoning about late-arriving events.

### 2026-05-04 — Bytewax fusion: BucketItem dataclass for fan-out; fold_final for accumulation
Each Kafka message fans out to zero or more `BucketItem` instances (one per
overlapping 1-second bucket, per detection/segment/entity).  `BucketItem` is a
flat dataclass with a discriminator `kind` field ("obj"/"text"/"entity") rather
than a class hierarchy — simpler to accumulate in `_fold_bucket`.

`BucketAccumulator` holds:
- `obj_map: dict[label, max_conf]` — deduplicates by label, keeps highest confidence
- `texts: list[str]` — ordered, exact-duplicate-aware transcript chunks
- `entity_pairs: set[tuple[str, str]]` — (surface_form, entity_label) dedup set

### 2026-05-04 — Bytewax fusion sink: dual-write to Kafka + MongoDB in one step
`FusionSink(DynamicSink)` / `FusionSinkPartition(StatelessSinkPartition)` handles
both Kafka produce (`bucket.fused`) and MongoDB upsert (`temporal_buckets`) in a
single output step.  This avoids the need for a separate index-worker to read from
`bucket.fused` and write to MongoDB — the fusion worker owns the full write path.

Imports of `src.mongo` and `src.redpanda` are deferred inside `__init__` and
`write_batch` with `# noqa: PLC0415` to keep the module importable in CPU-only
environments without triggering connection errors at import time.

### 2026-05-04 — Bytewax KafkaSource: do NOT pass add_config with consumer-group properties
Bytewax 0.21 KafkaSource internally sets `group.id = "BYTEWAX_IGNORED"` and
`enable.auto.commit = "false"` in `build_part`.  It manages its own offset
tracking via the recovery system, completely bypassing Kafka's consumer group
commit protocol.

If `add_config` overrides these (e.g., `"enable.auto.commit": "true"` or a real
`"group.id"`), Bytewax's internal offset management breaks and the dataflow reads
zero messages and exits silently.  The fix: **do not pass `add_config` at all** —
let Bytewax use its defaults.  `starting_offset=OFFSET_BEGINNING` (default) is
all that's needed; it always reads from partition offset 0 regardless of any
committed Kafka offsets.

### 2026-05-04 — bytewax-fusion-worker docker-compose: exits after draining topics
Unlike the other CPU workers (which run indefinitely), `bytewax-fusion-worker`
exits when the annotation topics are drained.  This means Docker will show the
container as "exited (0)" after a successful run — this is expected behaviour, not
a crash.  Re-running the container re-fuses from the current topic heads.

### 2026-05-04 — index-worker: long-running consumer, CPU, no profile gate
`workers/index_worker.py` is a long-running consumer (same pattern as `ner_worker`
and `raw_annotation_sink`) — it stays up, consuming new `bucket.fused` events as
they arrive.  It uses `Dockerfile.cpu` with no `profiles:` gate so it starts with
`docker compose up`.  In the host dev workflow it is stopped manually after all
buckets are indexed.

### 2026-05-04 — Elasticsearch write strategy: client.index with stable doc id
`src/elastic.py` uses `client.index(id="{video_id}:{bucket_sec}", document=doc)`
for upserts.  ES `index` with a provided id overwrites any existing document with
that id — functionally identical to an upsert.  This is simpler than `update` with
`doc_as_upsert=True` and sufficient for v1 where we overwrite the entire document
on a pipeline rerun.

### 2026-05-04 — Elasticsearch index mapping: keyword + text, entities as object
The `video_buckets` index uses:
- `search_text`: `type: text` — full BM25 analysis (tokenised, stemmed)
- `objects`: `type: keyword` — exact match / aggregation for UI facets
- `entities`: `type: object` with `text` and `label` sub-fields as `keyword`
- `video_id`: `type: keyword` — exact match for retrieval by id
- `bucket_sec`: `type: integer` — range filters and sorting

`dense_vector` fields (`text_embedding`, `visual_embedding`) are commented out in
the mapping — reserved for v2 hybrid search.  Adding them later requires a
mapping update or index rebuild.

### 2026-05-04 — IndexCompletedEvent added to schemas.py
A minimal `IndexCompletedEvent(video_id, bucket_sec)` schema was added so the
index worker can emit to `index.completed` using the same typed `produce()` helper
used by all other workers.  The event is observability-only in v1.

### 2026-05-04 — /search endpoint: BM25 match on search_text, sync def handler
`GET /search?q=<query>&size=<n>` uses the Elasticsearch `match` query on the
`search_text` field (BM25).  Returns `SearchResponse` containing `query`, `total`,
and a list of `SearchHit` objects (`video_id`, `bucket_sec`, `score`, `search_text`,
`objects`, `entities`).

The handler is a sync `def` (not `async def`) because the `elasticsearch-py` sync
client performs blocking I/O.  FastAPI runs sync handlers in a thread pool, so
this does not block the event loop.

### 2026-05-04 — /clip endpoint: FFmpeg re-encode, FileResponse, clips cached on disk
`GET /clip/{video_id}/{bucket_sec}` calls `src/clipper.py::clip_around_bucket()`
which runs FFmpeg as a subprocess to extract a 5-second clip centred on the
matched second.

Clip centering: `start_sec = max(0, bucket_sec + 0.5 - 2.5)`.
Re-encode uses `libx264 + aac` with `-movflags +faststart` for browser playback.
Output: `data/clips/{video_id}_{bucket_sec}.mp4` — cached after first request.

Returns a FastAPI `FileResponse` with `media_type="video/mp4"`.
404 if no source video file found; 500 if FFmpeg fails.

### 2026-05-04 — src/clipper.py uses subprocess directly (not ffmpeg-python wrapper)
`ffmpeg-python` is in core deps but `src/clipper.py` uses `subprocess.run`
directly.  The subprocess approach is more explicit, easier to debug (stderr is
captured and logged), and avoids learning the fluent ffmpeg-python API for a
simple linear command.

### 2026-05-04 — Elasticsearch client is a module-level lazy singleton in app/api.py
`_es` is a module-level variable initialised to `None` and populated on first
call to `_get_es()`.  The `Elasticsearch` object is thread-safe and long-lived —
creating it once per process avoids repeated TCP handshakes on every request.
The lazy pattern avoids a failed connection crash at import time if ES is not yet
running (e.g., during tests or dry-run scenarios).

### 2026-05-04 — HTML UI served by the same FastAPI process (Jinja2 + HTMX)
The UI is implemented as two additional routes on `app/api.py`:
- `GET /` — full page (`app/templates/index.html`), served by `TemplateResponse`
- `GET /ui/search?q=` — HTMX fragment (`app/templates/_results.html`); returns an
  empty fragment for blank queries so clearing the input empties the results area
  without triggering a 422 validation error.

HTMX is loaded from the `unpkg.com` CDN (`htmx.org@1.9.12`).  No npm or build step.
Static assets (`style.css`) are served via `fastapi.staticfiles.StaticFiles` mounted
at `/static`, pointing at `app/static/`.

`_BASE_DIR = Path(__file__).parent` is used for both mounts so paths are absolute
and work regardless of CWD — correct whether the API runs from the repo root on the
host or from `/app` inside the Docker container.

### 2026-05-04 — pyproject.toml: cpu_workers extra split from workers
`workers` previously listed spaCy, Bytewax, OpenCV, ultralytics, and faster-whisper
together.  This caused a problem: `Dockerfile.cpu` only installed `.[ui]` so the CPU
worker containers (ner-worker, bytewax-fusion-worker) were missing their dependencies.

Fix: added `cpu_workers` extra (`spacy`, `opencv-python-headless`, `bytewax`).
`workers` is now a meta-extra that depends on `multimodal-video-search[cpu_workers]`
plus the GPU-only frameworks (`ultralytics`, `faster-whisper`).
`Dockerfile.cpu` installs `.[ui,cpu_workers]`; `Dockerfile.gpu` installs `.[workers]`
(unchanged — gets cpu_workers transitively via the self-referential dependency).

### 2026-05-04 — Dockerfile.cpu downloads spaCy model at build time
`python -m spacy download en_core_web_sm` is added as a `RUN` step after package
install.  Downloading at build time means the ner-worker container starts instantly
without a network call, and the model is baked into the image layer for offline use.

### 2026-05-04 — ingest service added to docker-compose (profiles: [ingest])
`pipelines/ingest_videos.py` is a one-shot script.  A new `ingest` service was added
to docker-compose behind `profiles: [ingest]` so it does not auto-start with
`docker compose up`.  Run with:
  `docker compose --profile ingest run --rm ingest`
Uses `Dockerfile.cpu`, mounts `./data:/data`, overrides `DATA_DIR=/data/videos`,
`REDPANDA_BROKERS=redpanda:9092`, `MONGO_URI=mongodb://mongo:27017`.

### 2026-05-04 — bytewax-fusion-worker moved to profiles: [fusion]
Previously `bytewax-fusion-worker` started with `docker compose up` but exited
immediately with code 0 if no annotation events had been produced yet, causing the
container to show as "exited (0)" in a confusing way.  Moving it to
`profiles: [fusion]` makes the one-shot nature explicit — the operator triggers it
deliberately after annotation workers finish:
  `docker compose --profile fusion run --rm bytewax-fusion-worker`

### 2026-05-04 — /ui/search uses dicts (not SearchHit models) for template rendering
The JSON `/search` endpoint returns typed `SearchHit` Pydantic models.  The HTML
`/ui/search` endpoint builds plain `dict` objects instead — Jinja2 templates access
dict keys with the same dot notation (`hit.video_id`) and dicts avoid the overhead
of model validation for data that is already validated by Elasticsearch.

### 2026-05-04 — Video player: <video preload="none"> with src pointing to /clip
Each result card contains a `<video src="/clip/{video_id}/{bucket_sec}" controls preload="none">`.
`preload="none"` prevents the browser from fetching all clips on page load — clips
are only fetched (and FFmpeg-reconstructed on first request) when the user clicks play.
The `/clip` endpoint caches the output file, so the second play of the same clip is
served directly from disk with no FFmpeg overhead.

### 2026-05-04 — demo.sh: 7-phase end-to-end script with GPU/CPU annotation paths
`scripts/demo.sh` orchestrates the full pipeline in one command.  Key design choices:
- Flags: `--skip-build`, `--skip-annotation`, `--gpu`, `--reset` for re-run efficiency.
- GPU path (`--gpu`): runs `object-worker` and `transcription-worker` via Docker
  (`--profile gpu-workers`).  Prompts user to confirm when annotation is done.
- CPU path (default): starts both annotation workers as host background processes
  (using the `.venv`), logging to `/tmp/mvs_*.log`.  Prompts user when done.
- Annotation completion is user-confirmed (not polled) because per-video latency varies
  significantly between GPU/CPU and video length.
- ES polling after fusion: waits for `video_buckets/_count` to stabilise (same value
  for 3 consecutive 3-second polls) before declaring indexing complete.
- Browser open: tries `explorer.exe` (Windows/Git Bash), then `xdg-open` (Linux),
  then `open` (macOS).
- `trap _stop_annotation_workers EXIT` ensures background annotation PIDs are killed
  even on Ctrl-C or script error.

### 2026-05-04 — Starlette 1.0 TemplateResponse signature change
Starlette 1.0 removed the deprecated `TemplateResponse(name, context)` positional
signature.  The new required signature is `TemplateResponse(request, name, context)`.
The `request` object is no longer included in the context dict — Starlette adds it
automatically.  All `TemplateResponse` calls in `app/api.py` were updated.
`starlette>=1.0` was pinned in `pyproject.toml` so host and Docker both use the new API.
The host venv was on 0.52.1 (still accepted old signature) while the Docker container
pip-resolved to 1.0.0 (old signature removed), causing a `TypeError: unhashable type: 'dict'`
500 error in production but not in local testing.

### 2026-05-04 — Bytewax fusion reads from MongoDB, not Kafka (Netflix paper alignment)
Previously `bytewax_fusion.py` used `KafkaSource` to read from `annotation.objects`,
`annotation.transcripts`, and `annotation.entities`.  This was changed to match the
Netflix paper architecture: the `annotation.*` Kafka topics are **transport only**;
`raw-annotation-sink` persists every event to MongoDB, and Bytewax fusion reads from
the three raw annotation collections in MongoDB.

Rationale:
- Kafka topics have retention limits; MongoDB is the durable store.
- Fusion can be re-run any time without worrying about Kafka offsets or retention.
- Aligns with the Netflix/Cassandra → Flink pattern described in the paper.
- The `annotation.*` topics now have exactly one consumer each (`raw-annotation-sink`),
  simplifying reasoning about the pipeline.

Consequence: `temporal_buckets` MongoDB collection removed simultaneously.
It duplicated `bucket.fused` (Kafka) with no query benefit and added a MongoDB
write to every fusion step.  ES is rebuilt from `bucket.fused` via the index worker,
which auto-seeks to OFFSET_BEGINNING when the index is empty.

### 2026-05-04 — index-worker auto-seeks to OFFSET_BEGINNING when ES index is empty
`workers/index_worker.py` checks `es.count()` on startup.  If the index has zero
documents (freshly created, recreated after mapping fix, or cleared by pipeline reset),
it registers an `on_assign` callback that seeks all `bucket.fused` partitions to
`OFFSET_BEGINNING` before the poll loop starts.  This ensures the index is always
rebuilt from the full topic without manual intervention.

### 2026-05-04 — Dockerfile.cpu: CPU-only PyTorch installed before other deps
`ultralytics` and `faster-whisper` transitively depend on PyTorch.  On Linux, pip
resolves the CUDA-enabled wheel by default (~2 GB of `nvidia_cu*` packages).
Fix: install CPU-only PyTorch first (`--index-url https://download.pytorch.org/whl/cpu`)
in a separate `RUN` layer.  Subsequent `pip install -e ".[workers,ui]"` sees torch as
already satisfied and does not pull in the CUDA variant.  This reduces the image by
~2 GB and avoids downloading CUDA libraries into a CPU-only container.

---

## Redpanda topics

The `annotation.*` topics are **transport only** — their only consumer is
`raw-annotation-sink`, which persists every event to MongoDB.  Bytewax fusion
reads from MongoDB, not from these topics.

| Topic | Producer | Consumers |
|---|---|---|
| `video.ingested` | ingest_videos.py | object-worker, transcription-worker |
| `annotation.objects` | object-worker | raw-annotation-sink |
| `annotation.transcripts` | transcription-worker | ner-worker, raw-annotation-sink |
| `annotation.entities` | ner-worker | raw-annotation-sink |
| `bucket.fused` | bytewax-fusion-worker | index-worker |
| `index.completed` | index-worker | (observability only) |
| `processing.errors` | all workers | (observability only) |

---

## MongoDB collections and idempotency keys

`temporal_buckets` was removed — it duplicated what `bucket.fused` (Kafka) already
provides and added write latency to every fusion step with no query benefit.

| Collection | Upsert key |
|---|---|
| `videos` | `video_id` |
| `raw_object_annotations` | `video_id + model + model_version + start_sec + end_sec` |
| `raw_transcript_annotations` | `video_id + model + model_version + start_sec + end_sec` |
| `raw_entity_annotations` | `video_id + model + model_version + start_sec + end_sec` |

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

**Resolved (Milestone 7):** Bytewax emits `bucket.fused` events on end-of-stream
(option a).  `KafkaSource(tail=False)` reads to the current end of each topic and
then signals EOF.  `fold_final` accumulates per bucket throughout and emits all
accumulated buckets once the upstream is EOF.  The dataflow then exits.
This is the simplest correct approach for a batch/offline POC.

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
    templates/            ← Jinja2 HTML templates (index.html, _results.html)
    static/               ← CSS and JS assets (style.css)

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
| 2 | Video ingestion pipeline | Done |
| 3 | Object detection worker | Done |
| 4 | Transcription worker | Done |
| 5 | NER worker | Done |
| 6 | Raw annotation persistence | Done |
| 7 | Bytewax temporal fusion | Done |
| 8 | Elasticsearch indexing | Done |
| 9 | Search API + clip reconstruction | Done |
| 10 | HTML UI (Jinja2 + HTMX) | Done |
| 11 | Dockerize everything + README | Done |
| 12 | README and demo script | Done |
