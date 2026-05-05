"""
Redpanda (Kafka-compatible) producer and consumer helpers.

All pipeline components use these helpers so producer/consumer config
stays consistent and delivery errors are always logged.
"""

import logging

from confluent_kafka import OFFSET_BEGINNING, OFFSET_INVALID, Consumer, Producer
from pydantic import BaseModel

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Topic names — single source of truth
# ---------------------------------------------------------------------------

class Topics:
    VIDEO_INGESTED = "video.ingested"
    ANNOTATION_OBJECTS = "annotation.objects"
    ANNOTATION_TRANSCRIPTS = "annotation.transcripts"
    ANNOTATION_ENTITIES = "annotation.entities"
    BUCKET_FUSED = "bucket.fused"
    INDEX_COMPLETED = "index.completed"
    PROCESSING_ERRORS = "processing.errors"


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

def make_producer(brokers: str) -> Producer:
    """Create a Producer configured for reliability (acks=all, retries=5)."""
    return Producer(
        {
            "bootstrap.servers": brokers,
            "acks": "all",
            "retries": 5,
            "retry.backoff.ms": 200,
        }
    )


def produce(producer: Producer, topic: str, key: str, value: BaseModel) -> None:
    """
    Serialize a Pydantic model as JSON and produce it to *topic*.

    The message key is the entity identifier (e.g. video_id).  Delivery errors
    are logged; callers should call flush_producer() before exiting.
    """
    payload = value.model_dump_json().encode("utf-8")
    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=payload,
        on_delivery=_delivery_callback,
    )
    # Non-blocking poll to trigger delivery callbacks without stalling.
    producer.poll(0)


def flush_producer(producer: Producer, timeout: float = 30.0) -> None:
    """Block until all queued messages are delivered (or *timeout* seconds)."""
    remaining = producer.flush(timeout)
    if remaining > 0:
        logger.warning(
            f"Producer flush timed out — {remaining} message(s) undelivered"
        )


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

def seek_stale_to_beginning(consumer: Consumer, partitions: list) -> int:
    """
    Seek any partition whose committed offset is past the current high watermark.

    Committed offsets live in __consumer_offsets and survive topic deletion.
    After a topic is deleted and recreated, stale committed offsets point past
    the new high watermark.  librdkafka does NOT apply auto.offset.reset in
    this situation — an explicit seek is required.

    Call this from the else branch of an on_assign callback (i.e. when the
    normal needs_rewind condition is False).  Returns the number of partitions
    that were rewound.
    """
    rewind = []
    for p in partitions:
        try:
            _, hi = consumer.get_watermark_offsets(p, timeout=5.0, cached=False)
            committed = consumer.committed([p], timeout=5.0)[0].offset
            if committed != OFFSET_INVALID and committed > hi:
                p.offset = OFFSET_BEGINNING
                rewind.append(f"{p.topic}:{p.partition} (committed={committed} hi={hi})")
        except Exception as exc:
            logger.warning(f"  stale-offset check failed: {exc}")
    if rewind:
        consumer.assign(partitions)
        logger.info(f"Stale offsets — rewound to beginning: {'; '.join(rewind)}")
    return len(rewind)


def make_consumer(
    brokers: str,
    group_id: str,
    topics: list[str],
    on_assign=None,  # type: ignore[type-arg]
) -> Consumer:
    """
    Create a Consumer subscribed to *topics*.

    auto.offset.reset=earliest ensures workers re-process from the beginning
    after a consumer-group reset (useful during development).

    *on_assign* is an optional callback invoked when partitions are assigned.
    Use it to seek partitions to a specific offset (e.g. OFFSET_BEGINNING after
    an index rebuild).  Signature: on_assign(consumer, list[TopicPartition]).
    """
    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            # Refresh topic metadata every 5 s (default is 300 s).
            # Without this, a consumer that subscribes before its topics exist
            # can wait up to 5 minutes before discovering them.
            "topic.metadata.refresh.interval.ms": 5000,
        }
    )
    if on_assign is not None:
        consumer.subscribe(topics, on_assign=on_assign)
    else:
        consumer.subscribe(topics)
    logger.info(f"Consumer group={group_id!r} subscribed to {topics}")
    return consumer


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _delivery_callback(err, msg) -> None:  # type: ignore[type-arg]
    if err:
        logger.error(
            f"Delivery failed — topic={msg.topic()} "
            f"partition={msg.partition()} error={err}"
        )
    else:
        logger.debug(
            f"Delivered — topic={msg.topic()} "
            f"partition={msg.partition()} offset={msg.offset()}"
        )
