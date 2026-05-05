"""
Bytewax temporal fusion dataflow.

Consumes:  MongoDB raw_object_annotations
           MongoDB raw_transcript_annotations
           MongoDB raw_entity_annotations
Produces:  bucket.fused  (one message per 1-second bucket, written to Kafka)

Matches the Netflix paper architecture: fusion reads from the durable annotation
store (MongoDB here, Cassandra in Netflix) rather than replaying Kafka topics.
The annotation.* Kafka topics are transport-only — raw_annotation_sink owns the
durable write; fusion reads from there.

Run (host):
    python -m fusion.bytewax_fusion

The dataflow runs in batch mode — it reads all documents currently in the three
raw annotation collections, fuses them into 1-second buckets, emits bucket.fused
events, and exits.  Re-running is safe: all writes are upserts.

Architecture
------------
MongoAnnotationSource (3 collections, batch)
  → flat_map: fan-out each annotation doc to BucketItems
  → key_on:   key each item by "video_id:bucket_sec"
  → fold_final: accumulate per bucket (emits all buckets on EOF)
  → map:      BucketAccumulator → FusedBucket
  → FusionSink: write to Kafka bucket.fused

Fusion rules (from CLAUDE.md)
------------------------------
- Bucket size: 1 second
- Point annotation (frame): maps to floor(frame_sec)
- Interval annotation [s, e): maps to every bucket b where s < b+1 AND e > b
- objects: dedupe by label, keep highest confidence per label
- transcript_text: concatenate text chunks, dedupe exact repeats
- entities: dedupe by (text, label)
- search_text: object labels + entity text + transcript text (space-joined)
"""

import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone

import bytewax.operators as op
from bytewax.dataflow import Dataflow
from bytewax.inputs import FixedPartitionedSource, StatefulSourcePartition
from bytewax.outputs import DynamicSink, StatelessSinkPartition

from src.config import Settings, get_settings
from src.redpanda import Topics
from src.schemas import (
    EntityAnnotationEvent,
    FusedBucket,
    ObjectAnnotationEvent,
    TranscriptAnnotationEvent,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Internal data structures
# ---------------------------------------------------------------------------

@dataclass
class BucketItem:
    """A single contribution to a 1-second bucket from one annotation doc."""

    video_id: str
    bucket_sec: int
    kind: str          # "obj" | "text" | "entity"
    label: str = ""    # object class label or NER entity label
    confidence: float = 0.0
    text: str = ""     # transcript chunk or entity surface form


@dataclass
class BucketAccumulator:
    """Mutable accumulator for all annotations in one 1-second bucket."""

    video_id: str = ""
    bucket_sec: int = 0
    obj_map: dict = field(default_factory=dict)   # label → highest confidence
    texts: list = field(default_factory=list)      # ordered, deduped transcript chunks
    entity_pairs: set = field(default_factory=set) # (surface_form, entity_label)


# ---------------------------------------------------------------------------
# MongoDB batch source
# ---------------------------------------------------------------------------

class MongoAnnotationSource(FixedPartitionedSource):
    """
    Batch input source: reads all raw annotation documents from MongoDB.

    Each document is yielded as a (kind, doc) tuple where kind is one of
    "objects", "transcripts", or "entities".  The source exits when all
    documents have been yielded, triggering fold_final downstream.
    """

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def list_parts(self) -> list[str]:
        return ["annotations"]

    def build_part(
        self, step_id: str, for_part: str, resume_state: None
    ) -> "MongoAnnotationPartition":
        return MongoAnnotationPartition(self._settings)


class MongoAnnotationPartition(StatefulSourcePartition):
    def __init__(self, settings: Settings) -> None:
        from src.mongo import get_client, get_db  # noqa: PLC0415

        client = get_client(settings.mongo_uri)
        db = get_db(client, settings.mongo_db)

        items: list[tuple[str, dict]] = []
        for doc in db["raw_object_annotations"].find({}, {"_id": 0}):
            items.append(("objects", doc))
        for doc in db["raw_transcript_annotations"].find({}, {"_id": 0}):
            items.append(("transcripts", doc))
        for doc in db["raw_entity_annotations"].find({}, {"_id": 0}):
            items.append(("entities", doc))

        obj_count = sum(1 for k, _ in items if k == "objects")
        txt_count = sum(1 for k, _ in items if k == "transcripts")
        ent_count = sum(1 for k, _ in items if k == "entities")
        logger.info(
            f"Loaded {len(items)} raw annotation docs from MongoDB "
            f"(objects={obj_count}, transcripts={txt_count}, entities={ent_count})"
        )

        self._iter = iter(items)

    def next_batch(self) -> list:  # type: ignore[override]
        try:
            return [next(self._iter)]
        except StopIteration:
            raise StopIteration

    def snapshot(self) -> None:
        return None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _buckets_for_interval(start_sec: float, end_sec: float) -> list[int]:
    """
    Return all 1-second bucket indices that overlap [start_sec, end_sec).

    Condition per CLAUDE.md: bucket b overlaps if start_sec < b+1 AND end_sec > b.
    """
    first = math.floor(start_sec)
    last = math.ceil(end_sec)
    return [
        b for b in range(first, last)
        if start_sec < b + 1 and end_sec > b
    ]


# ---------------------------------------------------------------------------
# Dataflow stages
# ---------------------------------------------------------------------------

def _parse_and_fanout(msg: tuple) -> list[BucketItem]:
    """
    Convert a (kind, doc) pair from MongoAnnotationSource to BucketItems.

    Returns an empty list for unparseable documents (silently dropped).
    """
    kind, doc = msg
    items: list[BucketItem] = []

    if kind == "objects":
        try:
            event = ObjectAnnotationEvent.model_validate(doc)
        except Exception as exc:
            logger.error(f"Failed to validate ObjectAnnotationEvent: {exc}")
            return []
        bucket = math.floor(event.start_sec)
        for det in event.detections:
            items.append(BucketItem(
                video_id=event.video_id,
                bucket_sec=bucket,
                kind="obj",
                label=det.label,
                confidence=det.confidence,
            ))

    elif kind == "transcripts":
        try:
            event = TranscriptAnnotationEvent.model_validate(doc)
        except Exception as exc:
            logger.error(f"Failed to validate TranscriptAnnotationEvent: {exc}")
            return []
        for seg in event.segments:
            for b in _buckets_for_interval(seg.start_sec, seg.end_sec):
                items.append(BucketItem(
                    video_id=event.video_id,
                    bucket_sec=b,
                    kind="text",
                    text=seg.text,
                ))

    elif kind == "entities":
        try:
            event = EntityAnnotationEvent.model_validate(doc)
        except Exception as exc:
            logger.error(f"Failed to validate EntityAnnotationEvent: {exc}")
            return []
        for b in _buckets_for_interval(event.start_sec, event.end_sec):
            for ent in event.entities:
                items.append(BucketItem(
                    video_id=event.video_id,
                    bucket_sec=b,
                    kind="entity",
                    text=ent.text,
                    label=ent.label,
                ))

    else:
        logger.warning(f"Unexpected annotation kind: {kind!r}")

    return items


def _build_accumulator() -> BucketAccumulator:
    return BucketAccumulator()


def _fold_bucket(acc: BucketAccumulator, item: BucketItem) -> BucketAccumulator:
    """Merge one BucketItem into the accumulator."""
    if not acc.video_id:
        acc.video_id = item.video_id
        acc.bucket_sec = item.bucket_sec

    if item.kind == "obj":
        if item.label not in acc.obj_map or item.confidence > acc.obj_map[item.label]:
            acc.obj_map[item.label] = item.confidence

    elif item.kind == "text":
        if item.text and item.text not in acc.texts:
            acc.texts.append(item.text)

    elif item.kind == "entity":
        acc.entity_pairs.add((item.text, item.label))

    return acc


def _to_fused_bucket(keyed: tuple) -> tuple:
    """Convert a (key, BucketAccumulator) pair to a (key, FusedBucket)."""
    key, acc = keyed

    objects = list(acc.obj_map.keys())
    transcript_text = " ".join(acc.texts)
    entities = [{"text": t, "label": l} for t, l in sorted(acc.entity_pairs)]

    entity_text = " ".join(t for t, _ in sorted(acc.entity_pairs))
    search_text = " ".join(part for part in [
        " ".join(objects),
        entity_text,
        transcript_text,
    ] if part)

    bucket = FusedBucket(
        video_id=acc.video_id,
        bucket_sec=acc.bucket_sec,
        objects=objects,
        transcript_text=transcript_text,
        entities=entities,
        search_text=search_text,
        fused_at=datetime.now(timezone.utc),
    )
    return key, bucket


# ---------------------------------------------------------------------------
# Output sink — writes to Kafka bucket.fused
# ---------------------------------------------------------------------------

class FusionSink(DynamicSink):
    """Sink: produces fused buckets to the bucket.fused Kafka topic."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def build(
        self, step_id: str, worker_index: int, worker_count: int
    ) -> "FusionSinkPartition":
        return FusionSinkPartition(self._settings)


class FusionSinkPartition(StatelessSinkPartition):
    def __init__(self, settings: Settings) -> None:
        from src.redpanda import make_producer  # noqa: PLC0415

        self._producer = make_producer(settings.redpanda_brokers)

    def write_batch(self, items: list) -> None:
        from src.redpanda import produce  # noqa: PLC0415

        for key, bucket in items:
            produce(self._producer, Topics.BUCKET_FUSED, key=key, value=bucket)
            logger.info(
                f"  fused: {key} "
                f"objects={len(bucket.objects)} "
                f"entities={len(bucket.entities)} "
                f"text={len(bucket.transcript_text)}ch"
            )

        self._producer.flush()

    def close(self) -> None:
        self._producer.flush()


# ---------------------------------------------------------------------------
# Dataflow builder
# ---------------------------------------------------------------------------

def build_flow(settings: Settings | None = None) -> Dataflow:
    """
    Build and return the temporal fusion Dataflow.

    Reads all raw annotations from MongoDB (the durable annotation store),
    fuses them into 1-second buckets, and emits to Kafka bucket.fused.
    """
    if settings is None:
        settings = get_settings()

    flow = Dataflow("temporal-fusion")

    # Input: read all raw annotation documents from MongoDB in batch mode.
    # This matches the Netflix paper: fusion reads from the durable store
    # (Cassandra there, MongoDB here) rather than replaying Kafka topics.
    inp = op.input("mongo-in", flow, MongoAnnotationSource(settings))

    # Fan-out: each (kind, doc) → zero or more BucketItems.
    items = op.flat_map("parse-fanout", inp, _parse_and_fanout)

    # Key each BucketItem by "video_id:bucket_sec".
    keyed = op.key_on(
        "key-by-bucket",
        items,
        lambda item: f"{item.video_id}:{item.bucket_sec}",
    )

    # Accumulate per bucket; emit all buckets once the source is exhausted.
    buckets = op.fold_final("fold-buckets", keyed, _build_accumulator, _fold_bucket)

    # Convert each accumulator to a FusedBucket.
    fused = op.map("to-fused-bucket", buckets, _to_fused_bucket)

    # Write fused buckets to Kafka bucket.fused.
    op.output("fusion-sink", fused, FusionSink(settings))

    return flow


# Module-level flow for `python -m bytewax.run fusion.bytewax_fusion` support.
flow = build_flow()


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
        datefmt="%H:%M:%S",
    )

    from bytewax.run import cli_main

    cli_main(flow)
