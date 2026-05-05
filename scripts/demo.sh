#!/usr/bin/env bash
# =============================================================================
# demo.sh — Multimodal Video Search end-to-end demo
#
# Runs the full pipeline from a clean state:
#   1. Build Docker images
#   2. Start background services (Redpanda, MongoDB, Elasticsearch, API, workers)
#   3. Ingest videos from data/videos/
#   4. Run annotation workers (YOLO + Whisper)  [GPU Docker or CPU host]
#   5. Run temporal fusion (Bytewax)
#   6. Wait for Elasticsearch indexing to settle
#   7. Open the search UI in a browser
#
# Usage:
#   bash scripts/demo.sh                 # CPU workers in Docker (default)
#   bash scripts/demo.sh --gpu           # GPU workers in Docker (NVIDIA required)
#   bash scripts/demo.sh --skip-build    # re-run without rebuilding images
#   bash scripts/demo.sh --skip-annotation  # re-fuse/re-index, skip annotation
#   bash scripts/demo.sh --reset         # tear down volumes and start fresh
#
# Requirements:
#   - Docker Desktop (or Docker Engine + Compose v2)
#   - For --gpu: NVIDIA driver 570+ and NVIDIA Container Toolkit
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_DIR"

# ---------------------------------------------------------------------------
# Colour helpers
# ---------------------------------------------------------------------------
BOLD='\033[1m'
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
BLUE='\033[0;34m'
NC='\033[0m'

phase() { echo -e "\n${BOLD}${BLUE}━━━  $1  ━━━${NC}"; }
ok()    { echo -e "  ${GREEN}✔${NC}  $1"; }
info()  { echo -e "  ${CYAN}ℹ${NC}  $1"; }
warn()  { echo -e "  ${YELLOW}⚠${NC}  $1"; }
err()   { echo -e "  ${RED}✘${NC}  $1" >&2; }
step()  { echo -e "  ${BOLD}▶${NC}  $1"; }

# ---------------------------------------------------------------------------
# Parse flags
# ---------------------------------------------------------------------------
SKIP_BUILD=false
SKIP_ANNOTATION=false
USE_GPU=false
RESET=false

for arg in "$@"; do
  case $arg in
    --skip-build)       SKIP_BUILD=true ;;
    --skip-annotation)  SKIP_ANNOTATION=true ;;
    --gpu)              USE_GPU=true ;;
    --reset)            RESET=true ;;
    --help|-h)
      sed -n '3,22p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      err "Unknown flag: $arg  (run with --help for usage)"
      exit 1
      ;;
  esac
done

# ---------------------------------------------------------------------------
# Phase 0 — Preflight checks
# ---------------------------------------------------------------------------
phase "Phase 0 — Preflight"

if ! command -v docker &>/dev/null; then
  err "Docker not found. Install Docker Desktop and try again."
  exit 1
fi
ok "Docker: $(docker --version | head -1)"

if ! docker compose version &>/dev/null 2>&1; then
  err "'docker compose' (v2) not found. Upgrade Docker Desktop."
  exit 1
fi
ok "Compose: $(docker compose version | head -1)"

# .env
if [ ! -f .env ]; then
  info "No .env found — copying .env.example"
  cp .env.example .env
  ok ".env created"
else
  ok ".env exists"
fi

# Videos
shopt -s nullglob
VIDEO_FILES=(data/videos/*.{mp4,mkv,mov,avi,webm,MP4,MKV,MOV})
shopt -u nullglob
VIDEO_COUNT=${#VIDEO_FILES[@]}

if [ "$VIDEO_COUNT" -eq 0 ]; then
  warn "No video files found in data/videos/"
  warn "Add .mp4/.mkv/.mov files there before continuing."
  warn "Quick download (needs yt-dlp): python scripts/download_audio_videos.py --dest data/videos --count 3"
  echo ""
  read -r -p "  Continue with no videos? [y/N] " yn
  [[ $yn =~ ^[Yy]$ ]] || { info "Exiting. Add videos and re-run."; exit 0; }
else
  ok "$VIDEO_COUNT video file(s) in data/videos/"
fi

# GPU flag
if $USE_GPU; then
  if ! command -v nvidia-smi &>/dev/null || ! nvidia-smi &>/dev/null 2>&1; then
    err "--gpu requested but nvidia-smi failed. Is the NVIDIA driver installed?"
    exit 1
  fi
  ok "GPU detected: $(nvidia-smi --query-gpu=name --format=csv,noheader 2>/dev/null | head -1)"
else
  ok "Annotation mode: CPU Docker workers (object-worker-cpu, transcription-worker-cpu)"
fi

# ---------------------------------------------------------------------------
# Optional reset
# ---------------------------------------------------------------------------
if $RESET; then
  phase "Reset — tearing down volumes and cached clips"
  warn "This will DELETE all Redpanda, MongoDB, and Elasticsearch data."
  read -r -p "  Are you sure? [y/N] " yn
  [[ $yn =~ ^[Yy]$ ]] || { info "Reset cancelled."; exit 0; }
  docker compose down -v --remove-orphans 2>/dev/null || true
  rm -f data/clips/*.mp4
  ok "Volumes removed, clips cleared"
fi

# ---------------------------------------------------------------------------
# Phase 1 — Build Docker images
# ---------------------------------------------------------------------------
phase "Phase 1 — Build Docker images"

if $SKIP_BUILD; then
  info "--skip-build: using existing images"
else
  step "docker compose build"
  info "(First build downloads ~300 MB base image + pip packages + spaCy model)"
  docker compose build
  ok "Images built"
fi

# ---------------------------------------------------------------------------
# Phase 2 — Start background services
# ---------------------------------------------------------------------------
phase "Phase 2 — Start background services"

step "docker compose up -d"
docker compose up -d
ok "Started: redpanda, redpanda-console, mongo, elasticsearch, api, ner-worker, raw-annotation-sink, index-worker"

# Wait for Elasticsearch
step "Waiting for Elasticsearch to be healthy (up to 2 minutes)..."
ES_URL="http://localhost:9200"
ELAPSED=0
MAX_WAIT=120
until curl -sf "${ES_URL}/_cluster/health" 2>/dev/null | grep -qE '"status":"(green|yellow)"'; do
  if [ $ELAPSED -ge $MAX_WAIT ]; then
    err "Elasticsearch did not become healthy within ${MAX_WAIT}s."
    err "Diagnose with:  docker compose logs elasticsearch"
    exit 1
  fi
  printf '.'
  sleep 5
  ELAPSED=$((ELAPSED + 5))
done
printf '\n'
ok "Elasticsearch healthy at ${ES_URL}"

# Wait for API
step "Waiting for API to be ready..."
ELAPSED=0
until curl -sf "http://localhost:8000/health" 2>/dev/null | grep -q '"status":"ok"'; do
  if [ $ELAPSED -ge 30 ]; then
    err "API did not respond within 30s. Check: docker compose logs api"
    exit 1
  fi
  printf '.'
  sleep 3
  ELAPSED=$((ELAPSED + 3))
done
printf '\n'
ok "API ready at http://localhost:8000"

# ---------------------------------------------------------------------------
# Phase 3 — Ingest videos
# ---------------------------------------------------------------------------
phase "Phase 3 — Ingest videos"

step "docker compose --profile ingest run --rm ingest"
docker compose --profile ingest run --rm ingest
ok "Ingest complete — video.ingested events emitted to Redpanda"

# ---------------------------------------------------------------------------
# Phase 4 — Annotation workers
# ---------------------------------------------------------------------------
phase "Phase 4 — Annotation workers (YOLO + Whisper + NER)"

_stop_annotation_workers() {
  if $USE_GPU; then
    docker compose --profile gpu-workers stop 2>/dev/null || true
  else
    docker compose --profile cpu-workers stop 2>/dev/null || true
  fi
}
trap _stop_annotation_workers EXIT

if $SKIP_ANNOTATION; then
  info "--skip-annotation: skipping (assumes annotation events are already in Kafka)"

elif $USE_GPU; then
  # ---- GPU path: Docker (NVIDIA Container Toolkit required) ----
  step "Starting GPU workers via Docker (--profile gpu-workers)"
  docker compose --profile gpu-workers up -d
  ok "GPU workers started: object-worker, transcription-worker"
  echo ""
  info "Monitor annotation progress:"
  info "  docker compose logs -f object-worker transcription-worker ner-worker"
  echo ""
  info "The NER worker (already running) will emit entity events as transcripts arrive."
  info "Wait until all $VIDEO_COUNT video(s) appear in the NER log, then press Enter."
  read -r -p "  Press Enter when annotation is complete ▶  "
  docker compose --profile gpu-workers stop
  ok "GPU annotation workers stopped"

else
  # ---- CPU path: Docker (no NVIDIA runtime needed) ----
  step "Starting CPU annotation workers via Docker (--profile cpu-workers)"
  docker compose --profile cpu-workers up -d
  ok "CPU workers started: object-worker-cpu, transcription-worker-cpu"
  echo ""
  info "Monitor annotation progress:"
  info "  docker compose logs -f object-worker-cpu transcription-worker-cpu ner-worker"
  echo ""
  warn "CPU Whisper can be slow — expect several minutes per video."
  warn "Wait until all $VIDEO_COUNT video(s) are processed, then press Enter."
  echo ""
  read -r -p "  Press Enter when annotation is complete ▶  "
  docker compose --profile cpu-workers stop
  ok "CPU annotation workers stopped"
fi

# The NER worker (always running in Docker) processes transcripts automatically.
info "Giving NER worker a moment to flush entity events..."
sleep 3

# ---------------------------------------------------------------------------
# Phase 5 — Temporal fusion
# ---------------------------------------------------------------------------
phase "Phase 5 — Temporal fusion (Bytewax)"

step "docker compose --profile fusion run --rm bytewax-fusion-worker"
info "(Reads all annotation events, fuses into 1-second buckets, then exits)"
docker compose --profile fusion run --rm bytewax-fusion-worker
ok "Fusion complete — bucket.fused events written + temporal_buckets upserted in MongoDB"

# ---------------------------------------------------------------------------
# Phase 6 — Wait for Elasticsearch indexing to settle
# ---------------------------------------------------------------------------
phase "Phase 6 — Waiting for Elasticsearch index to populate"

info "The index-worker is consuming bucket.fused events automatically..."
MAX_WAIT=90
ELAPSED=0
PREV_COUNT=-1
STABLE_TICKS=0

while [ $ELAPSED -lt $MAX_WAIT ]; do
  COUNT=$(curl -sf "${ES_URL}/video_buckets/_count" 2>/dev/null \
    | grep -o '"count":[0-9]*' | grep -o '[0-9]*' || echo 0)

  printf "\r  Indexed documents: %-8s" "$COUNT"

  if [ "$COUNT" -gt 0 ] && [ "$COUNT" -eq "$PREV_COUNT" ]; then
    STABLE_TICKS=$((STABLE_TICKS + 1))
    [ $STABLE_TICKS -ge 3 ] && break
  else
    STABLE_TICKS=0
  fi

  PREV_COUNT=$COUNT
  sleep 3
  ELAPSED=$((ELAPSED + 3))
done
printf '\n'

FINAL_COUNT=$(curl -sf "${ES_URL}/video_buckets/_count" 2>/dev/null \
  | grep -o '"count":[0-9]*' | grep -o '[0-9]*' || echo 0)

if [ "$FINAL_COUNT" -eq 0 ]; then
  warn "No documents indexed yet. The index-worker may still be catching up."
  warn "Check: docker compose logs -f index-worker"
else
  ok "$FINAL_COUNT document(s) indexed in Elasticsearch (index: video_buckets)"
fi

# ---------------------------------------------------------------------------
# Phase 7 — Open the search UI
# ---------------------------------------------------------------------------
phase "Phase 7 — Search UI"

UI_URL="http://localhost:8000/"

echo ""
echo -e "  ${BOLD}${GREEN}Pipeline complete!${NC}"
echo ""
echo -e "  Search UI:  ${BOLD}${CYAN}${UI_URL}${NC}"
echo ""
echo -e "  ${BOLD}Useful commands${NC}"
echo "    docker compose logs -f api             # API + UI logs"
echo "    docker compose logs -f index-worker    # indexing progress"
echo "    docker compose ps                      # service status"
echo "    docker compose down                    # stop everything"
echo "    docker compose down -v                 # stop + delete all data"
echo ""

# Try to open browser
if command -v explorer.exe &>/dev/null; then
  explorer.exe "$UI_URL" 2>/dev/null || true   # Windows / Git Bash
elif command -v xdg-open &>/dev/null; then
  xdg-open "$UI_URL" 2>/dev/null &             # Linux
elif command -v open &>/dev/null; then
  open "$UI_URL" &                             # macOS
else
  info "Open a browser and go to $UI_URL"
fi
