"""
Raw annotation persistence sink.

Consumes:  annotation.objects
           annotation.transcripts
           annotation.entities
Produces:  nothing (writes to MongoDB)

Run (host):
    python -m workers.raw_annotation_sink

The worker runs until interrupted (Ctrl-C / SIGTERM).  It is stateless —
restarting picks up from the last committed Kafka offset for the consumer group.

All writes are upserts keyed on (video_id, model, model_version, start_sec, end_sec).
Re-running the pipeline will not create duplicate documents in MongoDB.

MongoDB collections written:
  raw_object_annotations     ← one document per ObjectAnnotationEvent (per frame)
  raw_transcript_annotations ← one document per TranscriptAnnotationEvent (per video)
  raw_entity_annotations     ← one document per EntityAnnotationEvent (per segment)
"""

import logging
import signal

from confluent_kafka import OFFSET_BEGINNING

from src.config import get_settings
from src.mongo import (
    ensure_indexes,
    get_client,
    get_db,
    upsert_entity_annotation,
    upsert_object_annotation,
    upsert_transcript_annotation,
)
from src.redpanda import Topics, flush_producer, make_consumer, make_producer, seek_stale_to_beginning
from src.schemas import (
    EntityAnnotationEvent,
    ObjectAnnotationEvent,
    TranscriptAnnotationEvent,
)

logger = logging.getLogger(__name__)

_running = True


def _handle_signal(signum, frame) -> None:  # type: ignore[type-arg]
    global _running
    logger.info(f"Signal {signum} received — finishing current message then stopping")
    _running = False


def run() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
        datefmt="%H:%M:%S",
    )

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    settings = get_settings()

    client = get_client(settings.mongo_uri)
    db = get_db(client, settings.mongo_db)
    ensure_indexes(db)
    logger.info(f"Connected to MongoDB: {settings.mongo_uri} / {settings.mongo_db}")

    # Seek to OFFSET_BEGINNING if all three raw collections are empty — this means
    # annotation workers have already run but the sink missed the events (e.g. it
    # was started after annotation completed, or the consumer group was reset).
    needs_rewind = (
        db["raw_object_annotations"].count_documents({}, limit=1) == 0
        and db["raw_transcript_annotations"].count_documents({}, limit=1) == 0
        and db["raw_entity_annotations"].count_documents({}, limit=1) == 0
    )
    if needs_rewind:
        logger.info(
            "All raw annotation collections are empty — "
            "will seek all annotation topics to OFFSET_BEGINNING"
        )

    def _on_assign(consumer, partitions):
        if not partitions:
            # Transient: topics not yet created or rebalance clearing previous assignment.
            # librdkafka re-triggers on_assign automatically once topics appear
            # (topic.metadata.refresh.interval.ms=5000 set in make_consumer).
            logger.info("on_assign: no partitions assigned yet — waiting for topics to appear")
            return
        if needs_rewind:
            for p in partitions:
                p.offset = OFFSET_BEGINNING
            consumer.assign(partitions)
            logger.info(f"Seeked {len(partitions)} partition(s) to OFFSET_BEGINNING")
        else:
            seek_stale_to_beginning(consumer, partitions)

    consumer = make_consumer(
        brokers=settings.redpanda_brokers,
        group_id=settings.raw_sink_group,
        topics=[
            Topics.ANNOTATION_OBJECTS,
            Topics.ANNOTATION_TRANSCRIPTS,
            Topics.ANNOTATION_ENTITIES,
        ],
        on_assign=_on_assign,
    )
    # Producer kept for future dead-letter publishing; not used in v1.
    producer = make_producer(settings.redpanda_brokers)
    logger.info("Waiting for annotation events …")

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            _route(msg.topic(), msg.value(), db)
    finally:
        consumer.close()
        flush_producer(producer)
        client.close()
        logger.info("Raw annotation sink stopped")


def _route(topic: str, raw: bytes, db) -> None:  # type: ignore[type-arg]
    """Deserialize and upsert the message based on its topic."""
    if topic == Topics.ANNOTATION_OBJECTS:
        _handle_objects(raw, db)
    elif topic == Topics.ANNOTATION_TRANSCRIPTS:
        _handle_transcripts(raw, db)
    elif topic == Topics.ANNOTATION_ENTITIES:
        _handle_entities(raw, db)
    else:
        logger.warning(f"Unexpected topic: {topic!r}")


def _handle_objects(raw: bytes, db) -> None:  # type: ignore[type-arg]
    try:
        event = ObjectAnnotationEvent.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize ObjectAnnotationEvent: {exc}")
        return

    doc = event.model_dump()
    upsert_object_annotation(db, doc)
    logger.debug(
        f"  objects upserted: video_id={event.video_id} "
        f"frame={event.start_sec}s detections={len(event.detections)}"
    )


def _handle_transcripts(raw: bytes, db) -> None:  # type: ignore[type-arg]
    try:
        event = TranscriptAnnotationEvent.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize TranscriptAnnotationEvent: {exc}")
        return

    doc = event.model_dump()
    upsert_transcript_annotation(db, doc)
    logger.info(
        f"  transcripts upserted: video_id={event.video_id} "
        f"segments={len(event.segments)}"
    )


def _handle_entities(raw: bytes, db) -> None:  # type: ignore[type-arg]
    try:
        event = EntityAnnotationEvent.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize EntityAnnotationEvent: {exc}")
        return

    doc = event.model_dump()
    upsert_entity_annotation(db, doc)
    logger.debug(
        f"  entities upserted: video_id={event.video_id} "
        f"[{event.start_sec}s–{event.end_sec}s] entities={len(event.entities)}"
    )


if __name__ == "__main__":
    run()
