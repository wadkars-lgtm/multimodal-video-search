"""
Object detection worker.

Consumes:  video.ingested
Produces:  annotation.objects  (one message per sampled frame)

Run (host):
    python -m workers.object_worker

The worker runs until interrupted (Ctrl-C / SIGTERM).  It is stateless —
restarting picks up from the last committed Kafka offset for the consumer group.
"""

import logging
import signal

from confluent_kafka import OFFSET_BEGINNING

from src.config import get_settings
from src.models.object_detector import ObjectDetector
from src.mongo import get_client, get_db
from src.redpanda import Topics, flush_producer, make_consumer, make_producer, produce, seek_stale_to_beginning
from src.schemas import ObjectAnnotationEvent, VideoIngested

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

    logger.info(f"Loading model: {settings.yolo_model}")
    detector = ObjectDetector(
        model_name=settings.yolo_model,
        conf_threshold=settings.yolo_conf,
        device=settings.yolo_device,
    )

    db = get_db(get_client(settings.mongo_uri), settings.mongo_db)
    needs_rewind = db["raw_object_annotations"].count_documents({}, limit=1) == 0
    if needs_rewind:
        logger.info("raw_object_annotations is empty — will seek video.ingested to OFFSET_BEGINNING")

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
        group_id=settings.object_worker_group,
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
            _process(msg.value(), detector, producer, settings.detection_fps)
    finally:
        consumer.close()
        flush_producer(producer)
        logger.info("Object worker stopped")


def _process(
    raw: bytes,
    detector: ObjectDetector,
    producer,  # type: ignore[type-arg]
    detection_fps: int,
) -> None:
    try:
        event = VideoIngested.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize VideoIngested: {exc}")
        return

    logger.info(
        f"{event.video_id}: {event.duration_sec:.1f}s "
        f"@ {detection_fps} FPS — {event.file_path}"
    )

    from pathlib import Path  # noqa: PLC0415
    if not Path(event.file_path).exists():
        logger.error(f"Video file not found, skipping: {event.file_path}")
        return

    frame_count = detection_count = 0
    try:
        for frame_sec, detections in detector.detect_video(event.file_path, fps=detection_fps):
            annotation = ObjectAnnotationEvent(
                video_id=event.video_id,
                model=detector.model_name,
                model_version=detector.model_version,
                start_sec=frame_sec,
                end_sec=frame_sec,
                detections=detections,
            )
            produce(producer, Topics.ANNOTATION_OBJECTS, key=event.video_id, value=annotation)
            frame_count += 1
            detection_count += len(detections)

            if detections:
                labels = [d.label for d in detections]
                logger.debug(f"  {frame_sec:.3f}s → {labels}")
    except Exception as exc:
        logger.error(f"  {event.video_id}: detection failed — {exc}")
        return

    logger.info(
        f"  {event.video_id}: {frame_count} frames sampled, "
        f"{detection_count} detections → annotation.objects"
    )


if __name__ == "__main__":
    run()
