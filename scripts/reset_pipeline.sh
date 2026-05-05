#!/usr/bin/env bash
# =============================================================================
# reset_pipeline.sh — Delete the Elasticsearch index and all Redpanda topics
#
# Use this to replay the pipeline from scratch without restarting Docker volumes.
# Infra containers (redpanda, elasticsearch, mongo) must be running.
#
# Usage:
#   bash scripts/reset_pipeline.sh              # reset ES + Kafka topics
#   bash scripts/reset_pipeline.sh --mongo      # also drop MongoDB collections
#   bash scripts/reset_pipeline.sh --hard       # docker compose down -v (nuclear)
#
# After reset, re-run the pipeline:
#   docker compose --profile ingest run --rm ingest
#   (annotation workers)
#   docker compose --profile fusion run --rm bytewax-fusion-worker
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$(cd "$SCRIPT_DIR/.." && pwd)"

BOLD='\033[1m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
RED='\033[0;31m'; CYAN='\033[0;36m'; NC='\033[0m'
ok()   { echo -e "  ${GREEN}✔${NC}  $1"; }
info() { echo -e "  ${CYAN}ℹ${NC}  $1"; }
warn() { echo -e "  ${YELLOW}⚠${NC}  $1"; }
err()  { echo -e "  ${RED}✘${NC}  $1" >&2; }
step() { echo -e "  ${BOLD}▶${NC}  $1"; }

RESET_MONGO=false
HARD=false

for arg in "$@"; do
  case $arg in
    --mongo) RESET_MONGO=true ;;
    --hard)  HARD=true ;;
    --help|-h)
      sed -n '3,15p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
  esac
done

ES_URL="${ES_HOST:-http://localhost:9200}"
ES_INDEX="${ES_INDEX:-video_buckets}"
MONGO_DB="${MONGO_DB:-video_search}"

TOPICS=(
  "video.ingested"
  "annotation.objects"
  "annotation.transcripts"
  "annotation.entities"
  "bucket.fused"
  "index.completed"
  "processing.errors"
)

# ---------------------------------------------------------------------------
# Hard reset — blow away Docker volumes entirely
# ---------------------------------------------------------------------------
if $HARD; then
  warn "Hard reset: this will destroy ALL Docker volumes (Redpanda, MongoDB, Elasticsearch)."
  read -r -p "  Are you sure? [y/N] " yn
  [[ $yn =~ ^[Yy]$ ]] || { info "Cancelled."; exit 0; }
  step "docker compose down -v --remove-orphans"
  docker compose down -v --remove-orphans
  ok "All volumes removed"
  rm -f data/clips/*.mp4 2>/dev/null || true
  ok "Clips cleared"
  echo ""
  info "Restart services with:  docker compose up -d"
  exit 0
fi

# ---------------------------------------------------------------------------
# Soft reset — delete index + topics, leave volumes intact
# ---------------------------------------------------------------------------
echo -e "\n${BOLD}Resetting pipeline data${NC} (infra containers must be running)\n"

# Check containers are up
if ! docker compose ps redpanda 2>/dev/null | grep -q "running\|Up"; then
  err "Redpanda container is not running. Start infra first: docker compose up -d"
  exit 1
fi
if ! curl -sf "${ES_URL}/_cluster/health" 2>/dev/null | grep -qE '"status"'; then
  err "Elasticsearch is not reachable at ${ES_URL}. Start infra first: docker compose up -d"
  exit 1
fi

# 1. Delete Elasticsearch index
step "Deleting Elasticsearch index: ${ES_INDEX}"
HTTP_STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X DELETE "${ES_URL}/${ES_INDEX}")
case $HTTP_STATUS in
  200) ok "Index '${ES_INDEX}' deleted" ;;
  404) info "Index '${ES_INDEX}' did not exist — nothing to delete" ;;
  *)   err "Unexpected HTTP ${HTTP_STATUS} from Elasticsearch"; exit 1 ;;
esac

# 2. Delete Redpanda topics
step "Deleting Redpanda topics..."
for topic in "${TOPICS[@]}"; do
  if docker compose exec -T redpanda rpk topic delete "$topic" 2>/dev/null; then
    ok "  deleted: $topic"
  else
    info "  not found: $topic (ok)"
  fi
done

# 3. Optionally reset MongoDB collections
if $RESET_MONGO; then
  step "Dropping MongoDB collections in database '${MONGO_DB}'..."
  COLLECTIONS=(videos raw_object_annotations raw_transcript_annotations raw_entity_annotations temporal_buckets)
  for col in "${COLLECTIONS[@]}"; do
    docker compose exec -T mongo mongosh --quiet "${MONGO_DB}" \
      --eval "db.${col}.drop()" 2>/dev/null \
      && ok "  dropped: ${col}" \
      || info "  not found: ${col} (ok)"
  done
fi

echo ""
ok "Reset complete."
echo ""
echo -e "  ${BOLD}Next steps:${NC}"
echo "    docker compose --profile ingest run --rm ingest"
echo "    (run annotation workers — see README)"
echo "    docker compose --profile fusion run --rm bytewax-fusion-worker"
echo ""
