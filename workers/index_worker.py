"""
Elasticsearch index worker.

Consumes:  bucket.fused
Produces:  index.completed  (one message per indexed bucket, observability only)

Run (host):
    python -m workers.index_worker

The worker runs until interrupted (Ctrl-C / SIGTERM).  It is stateless —
restarting picks up from the last committed Kafka offset for the consumer group.

All writes are upserts keyed on '{video_id}:{bucket_sec}'.
Re-running the pipeline will not create duplicate documents in Elasticsearch.

Elasticsearch index: video_buckets
Document id:         {video_id}:{bucket_sec}
"""

import logging
import signal

from confluent_kafka import OFFSET_BEGINNING

from src.config import get_settings
from src.elastic import ensure_index, make_client, upsert_bucket
from src.redpanda import Topics, flush_producer, make_consumer, make_producer, produce, seek_stale_to_beginning
from src.schemas import FusedBucket, IndexCompletedEvent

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

    es = make_client(settings.es_host)
    ensure_index(es, settings.es_index)
    logger.info(f"Connected to Elasticsearch: {settings.es_host} / {settings.es_index}")

    # Seek to the beginning of bucket.fused if the index has no documents.
    # This handles two cases:
    #   (a) index was just created / recreated — obviously empty
    #   (b) index exists with correct mapping but was cleared by a pipeline reset,
    #       while the consumer group still has committed offsets at the end of the topic
    doc_count = es.count(index=settings.es_index)["count"]
    seek_to_beginning = doc_count == 0
    if seek_to_beginning:
        logger.info(
            f"Index has {doc_count} documents — will seek bucket.fused to "
            "OFFSET_BEGINNING to reindex all fused buckets."
        )

    def _on_assign(consumer, partitions):
        if not partitions:
            return
        if seek_to_beginning:
            for p in partitions:
                p.offset = OFFSET_BEGINNING
            consumer.assign(partitions)
            logger.info(
                f"Seeked {len(partitions)} partition(s) of bucket.fused "
                "to OFFSET_BEGINNING for full reindex."
            )
        else:
            seek_stale_to_beginning(consumer, partitions)

    consumer = make_consumer(
        brokers=settings.redpanda_brokers,
        group_id=settings.index_worker_group,
        topics=[Topics.BUCKET_FUSED],
        on_assign=_on_assign,
    )
    producer = make_producer(settings.redpanda_brokers)
    logger.info("Waiting for bucket.fused events …")

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            _process(msg.value(), es, settings.es_index, producer)
    finally:
        consumer.close()
        flush_producer(producer)
        logger.info("Index worker stopped")


def _process(
    raw: bytes,
    es,  # type: ignore[type-arg]
    index: str,
    producer,  # type: ignore[type-arg]
) -> None:
    try:
        bucket = FusedBucket.model_validate_json(raw)
    except Exception as exc:
        logger.error(f"Failed to deserialize FusedBucket: {exc}")
        return

    doc = {
        "video_id":    bucket.video_id,
        "bucket_sec":  bucket.bucket_sec,
        "search_text": bucket.search_text,
        "objects":     bucket.objects,
        "entities":    bucket.entities,
    }

    upsert_bucket(es, index, doc)
    logger.info(
        f"  indexed: {bucket.video_id}:{bucket.bucket_sec} "
        f"objects={len(bucket.objects)} "
        f"entities={len(bucket.entities)} "
        f"search_text={len(bucket.search_text)}ch"
    )

    completed = IndexCompletedEvent(
        video_id=bucket.video_id,
        bucket_sec=bucket.bucket_sec,
    )
    produce(producer, Topics.INDEX_COMPLETED, key=bucket.video_id, value=completed)


if __name__ == "__main__":
    run()
