"""
NER worker.

Consumes:  annotation.transcripts
Produces:  annotation.entities  (one message per segment that yields ≥1 entity)

Run (host):
    python -m workers.ner_worker

The worker runs until interrupted (Ctrl-C / SIGTERM).  It is stateless —
restarting picks up from the last committed Kafka offset for the consumer group.

Design:
  - Each TranscriptAnnotationEvent contains all Whisper segments for one video.
  - The worker iterates over segments and runs spaCy on each segment's text.
  - One EntityAnnotationEvent is emitted per segment that yields at least one
    entity.  start_sec/end_sec are inherited from the source TranscriptSegment
    so the fusion worker can fan entities into the correct time buckets.
  - Segments with no text or no matching entities produce no event (silent skip).
  - Videos with no speech (empty segments list) are logged and skipped.
"""

import logging
import signal

from confluent_kafka import OFFSET_BEGINNING

from src.config import get_settings
from src.models.ner import NERExtractor
from src.mongo import get_client, get_db
from src.redpanda import Topics, flush_producer, make_consumer, make_producer, produce, seek_stale_to_beginning
from src.schemas import EntityAnnotationEvent, TranscriptAnnotationEvent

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

    logger.info(f"Loading spaCy model: {settings.spacy_model}")
    extractor = NERExtractor(model_name=settings.spacy_model)

    db = get_db(get_client(settings.mongo_uri), settings.mongo_db)
    needs_rewind = db["raw_entity_annotations"].count_documents({}, limit=1) == 0
    if needs_rewind:
        logger.info("raw_entity_annotations is empty — will seek annotation.transcripts to OFFSET_BEGINNING")

    def _on_assign(consumer, partitions):
        if not partitions:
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
        group_id=settings.ner_worker_group,
        topics=[Topics.ANNOTATION_TRANSCRIPTS],
        on_assign=_on_assign,
    )
    producer = make_producer(settings.redpanda_brokers)
    logger.info("Waiting for annotation.transcripts events …")

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            _process(msg.value(), extractor, producer)
    finally:
        consumer.close()
        flush_producer(producer)
        logger.info("NER worker stopped")


def _process(
    raw: bytes,
    extractor: NERExtractor,
    producer,  # type: ignore[type-arg]
) -> None:
    try:
        event = TranscriptAnnotationEvent.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize TranscriptAnnotationEvent: {exc}")
        return

    logger.info(f"{event.video_id}: {len(event.segments)} segment(s) — running NER")

    if not event.segments:
        logger.info(f"  {event.video_id}: no segments — skipping")
        return

    emitted = skipped = 0
    for seg in event.segments:
        try:
            entities = extractor.extract(seg.text)
        except Exception as exc:
            logger.exception(f"{event.video_id}: NER failed for segment [{seg.start_sec}s] — {exc}")
            skipped += 1
            continue

        if not entities:
            skipped += 1
            continue

        annotation = EntityAnnotationEvent(
            video_id=event.video_id,
            model="spacy",
            model_version=extractor.model_version,
            start_sec=seg.start_sec,
            end_sec=seg.end_sec,
            entities=entities,
        )
        produce(producer, Topics.ANNOTATION_ENTITIES, key=event.video_id, value=annotation)
        emitted += 1

    logger.info(
        f"  {event.video_id}: {emitted} entity event(s) emitted, "
        f"{skipped} segment(s) with no entities → annotation.entities"
    )


if __name__ == "__main__":
    run()
