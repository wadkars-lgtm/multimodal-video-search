"""
Transcription worker.

Consumes:  video.ingested
Produces:  annotation.transcripts  (one message per video, containing all segments)

Run (host):
    python -m workers.transcription_worker

The worker runs until interrupted (Ctrl-C / SIGTERM).  It is stateless —
restarting picks up from the last committed Kafka offset for the consumer group.

Each annotation.transcripts message covers the full video with all whisper
segments included.  start_sec/end_sec bracket the first and last segment.
The NER worker and fusion worker both consume this event.
"""

import logging
import signal

from confluent_kafka import OFFSET_BEGINNING

from src.config import get_settings
from src.models.transcriber import Transcriber
from src.mongo import get_client, get_db
from src.redpanda import Topics, flush_producer, make_consumer, make_producer, produce, seek_stale_to_beginning
from src.schemas import TranscriptAnnotationEvent, VideoIngested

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

    logger.info(
        f"Loading Whisper model: {settings.whisper_model} "
        f"(device={settings.whisper_device}, compute_type={settings.whisper_compute_type})"
    )
    transcriber = Transcriber(
        model_name=settings.whisper_model,
        device=settings.whisper_device,
        compute_type=settings.whisper_compute_type,
    )

    db = get_db(get_client(settings.mongo_uri), settings.mongo_db)
    needs_rewind = db["raw_transcript_annotations"].count_documents({}, limit=1) == 0
    if needs_rewind:
        logger.info("raw_transcript_annotations is empty — will seek video.ingested to OFFSET_BEGINNING")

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
        group_id=settings.transcription_worker_group,
        topics=[Topics.VIDEO_INGESTED],
        on_assign=_on_assign,
    )
    producer = make_producer(settings.redpanda_brokers)
    logger.info("Waiting for video.ingested events …")

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            _process(msg.value(), transcriber, producer)
    finally:
        consumer.close()
        flush_producer(producer)
        logger.info("Transcription worker stopped")


def _process(
    raw: bytes,
    transcriber: Transcriber,
    producer,  # type: ignore[type-arg]
) -> None:
    try:
        event = VideoIngested.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize VideoIngested: {exc}")
        return

    logger.info(f"{event.video_id}: {event.duration_sec:.1f}s — {event.file_path}")

    try:
        segments = transcriber.transcribe(event.file_path)
    except Exception as exc:
        logger.exception(f"{event.video_id}: transcription failed — {exc}")
        return

    annotation = TranscriptAnnotationEvent(
        video_id=event.video_id,
        model="faster-whisper",
        model_version=transcriber.model_version,
        start_sec=segments[0].start_sec if segments else 0.0,
        end_sec=segments[-1].end_sec if segments else event.duration_sec,
        segments=segments,
    )
    produce(producer, Topics.ANNOTATION_TRANSCRIPTS, key=event.video_id, value=annotation)

    total_chars = sum(len(s.text) for s in segments)
    logger.info(
        f"  {event.video_id}: {len(segments)} segments, "
        f"{total_chars} chars → annotation.transcripts"
    )


if __name__ == "__main__":
    run()
