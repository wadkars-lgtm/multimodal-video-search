# Runbook

## Prerequisites

- Python 3.11 or later
- Git
- Docker Desktop (for infrastructure services — covered in a later milestone)
- FFmpeg on PATH ([windows installer](https://www.gyan.dev/ffmpeg/builds/), `apt install ffmpeg` on Linux)

---

## 1. Create the virtual environment

### Windows (PowerShell)

Run from the repo root:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\create_venv.ps1
```

To install a subset of extras (e.g. only dev tools):

```powershell
powershell -ExecutionPolicy Bypass -File scripts\create_venv.ps1 -Extras "dev"
```

Activate:

```powershell
.venv\Scripts\Activate.ps1
```

### Linux / macOS

```bash
bash scripts/create_venv.sh
```

To install a subset of extras:

```bash
EXTRAS="dev" bash scripts/create_venv.sh
```

Activate:

```bash
source .venv/bin/activate
```

---

## 2. Install PyTorch (GPU workers only)

PyTorch is not included in `pyproject.toml` because it requires a CUDA-specific index URL.
Skip this step if you are only running CPU services (API, UI, NER worker).

### RTX 5090 — CUDA 12.8

```bash
# Windows
.venv\Scripts\pip install torch torchvision --index-url https://download.pytorch.org/whl/cu128

# Linux
.venv/bin/pip install torch torchvision --index-url https://download.pytorch.org/whl/cu128
```

Validate GPU access:

```bash
# Windows
.venv\Scripts\python -c "import torch; print(torch.__version__); print(torch.cuda.is_available()); print(torch.cuda.get_device_name(0))"

# Linux
.venv/bin/python -c "import torch; print(torch.__version__); print(torch.cuda.is_available()); print(torch.cuda.get_device_name(0))"
```

Expected output:

```
2.7.0+cu128
True
NVIDIA GeForce RTX 5090
```

---

## 3. Download the spaCy NER model

The NER worker uses `en_core_web_sm`. Download it once after activating the venv:

```bash
python -m spacy download en_core_web_sm
```

---

## 4. Copy and edit environment config

```bash
cp .env.example .env
```

Edit `.env` and fill in any values marked `CHANGE_ME`. The defaults work for a
local `docker compose up` setup without modification.

---

## 5. Verify the installation

With the venv active, confirm the key packages are importable:

```bash
python - <<'PY'
import fastapi, jinja2, aiofiles, pymongo, elasticsearch, confluent_kafka, bytewax, ultralytics, spacy
print("All core imports OK")
PY
```

---

## UI stack

The search UI is a server-rendered HTML app served by FastAPI. No Node.js or build step required.

| Layer | Technology | Role |
|---|---|---|
| Templates | Jinja2 | Server-side HTML rendering |
| Interactivity | HTMX (CDN) | Dynamic search results and clip preview without a full SPA |
| Styles | Plain CSS | Served as a static file from `app/static/` |
| Backend | FastAPI | Serves templates, handles `/search` and `/clip` requests |

### How it works

1. `GET /` — FastAPI renders `app/templates/index.html` via Jinja2 and returns the search page.
2. User types a query and submits the search form.
3. HTMX posts to `POST /search` and swaps the results `<div>` in place with the returned HTML fragment — no page reload.
4. Clicking a result calls `GET /clip/{video_id}/{bucket_sec}`, which returns an `<video>` tag pointing at the reconstructed 5-second clip.

### Running the UI locally

```bash
# Windows
.venv\Scripts\uvicorn app.api:app --reload --port 8000

# Linux
.venv/bin/uvicorn app.api:app --reload --port 8000
```

Open `http://localhost:8000` in a browser.

HTMX is loaded from CDN in the base template — no installation needed:

```html
<script src="https://unpkg.com/htmx.org@2.0.4"></script>
```

---

---

## Milestone 1 — Infrastructure and API health check

### Prerequisites

- Docker Desktop running (check the system tray icon or run `docker info`)
- Venv created and activated (see §1 above)
- FFmpeg on PATH

---

### Step 1 — Copy the env file

```bash
cp .env.example .env
```

No values need changing for a local run — all defaults point to localhost.

---

### Step 2 — Start infrastructure services

Run from the repo root:

```bash
docker compose up redpanda redpanda-console mongo elasticsearch -d
```

First run pulls images (~1–2 GB total). Subsequent starts are fast.

Watch startup logs until all services are healthy:

```bash
docker compose logs -f redpanda elasticsearch
```

Expected: Redpanda prints `Started` and Elasticsearch prints `started` with cluster UUID. Press `Ctrl+C` to stop following logs.

---

### Step 3 — Verify each service

**Redpanda Admin API**

```bash
curl http://localhost:9644/v1/cluster/health_overview
```

Expected response (abridged):

```json
{"is_healthy": true, ...}
```

**Redpanda Console UI**

Open `http://localhost:8080` in a browser. You should see the Redpanda Console with an empty topics list.

**Elasticsearch cluster health**

```bash
curl http://localhost:9200/_cluster/health?pretty
```

Expected: `"status": "green"` or `"status": "yellow"`. Both are acceptable for a single-node setup.

**MongoDB**

```bash
# Windows
.venv\Scripts\python -c "import pymongo; c = pymongo.MongoClient('mongodb://localhost:27017'); print(c.server_info()['version'])"

# Linux
.venv/bin/python -c "import pymongo; c = pymongo.MongoClient('mongodb://localhost:27017'); print(c.server_info()['version'])"
```

Expected: MongoDB version string, e.g. `7.0.x`.

---

### Step 4 — Run the API locally

With the venv active and Docker infra running:

```bash
# Windows
.venv\Scripts\uvicorn app.api:app --reload --port 8000

# Linux
.venv/bin/uvicorn app.api:app --reload --port 8000
```

Then verify the health endpoint:

```bash
curl http://localhost:8000/health
```

Expected:

```json
{"status": "ok", "service": "multimodal-video-search", "version": "0.1.0"}
```

Open `http://localhost:8000/docs` to see the auto-generated OpenAPI UI.

---

### Step 5 (optional) — Run API inside Docker

Build and start all services including the API container:

```bash
docker compose up --build -d
```

Then verify:

```bash
curl http://localhost:8000/health
```

> **Note:** The `api` service in Docker depends on all three infra services being healthy,
> so it may take 60–90 seconds on first boot while Elasticsearch initialises.

---

### Milestone 1 acceptance checklist

- [ ] `docker compose up` starts without errors
- [ ] Redpanda Admin API returns `"is_healthy": true`
- [ ] Redpanda Console accessible at `http://localhost:8080`
- [ ] MongoDB responds to pymongo `server_info()`
- [ ] Elasticsearch health returns `green` or `yellow`
- [ ] `GET /health` returns `{"status": "ok", ...}`

---

### Tear down

Stop and remove containers (data volumes are preserved):

```bash
docker compose down
```

To also wipe volumes (fresh start):

```bash
docker compose down -v
```

---

## Dependency groups reference

| Group | What it includes | Typical consumer |
|---|---|---|
| *(none)* | FastAPI, pymongo, elasticsearch, confluent-kafka, pydantic, ffmpeg-python | API container |
| `workers` | ultralytics, faster-whisper, spacy, opencv, bytewax | Model + fusion containers |
| `ui` | jinja2, python-multipart, aiofiles | UI / API container |
| `dataset` | fiftyone | Local dataset setup |
| `dev` | pytest, ruff, mypy | Developer workstation |
| `all` | Everything above except PyTorch | Full local dev install |

Install a specific group at any time:

```bash
pip install -e ".[workers]"
pip install -e ".[ui]"
pip install -e ".[all]"
```
