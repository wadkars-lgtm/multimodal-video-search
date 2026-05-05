"""
Pydantic models for Redpanda events and MongoDB documents.

Every model that flows through the pipeline (ingest → workers → fusion → index)
is defined here so schemas stay consistent across producers and consumers.
"""

from datetime import datetime

from pydantic import BaseModel


# ---------------------------------------------------------------------------
# Sub-models
# ---------------------------------------------------------------------------

class Detection(BaseModel):
    """A single YOLO detection within a video frame."""

    label: str
    confidence: float
    # Bounding box in [x1, y1, x2, y2] pixel coordinates.
    bbox_xyxy: list[float]
    # Timestamp of the frame within the video (seconds from start).
    frame_sec: float


class TranscriptSegment(BaseModel):
    """A single Whisper transcript segment with word-level timestamps."""

    text: str
    start_sec: float
    end_sec: float
    language: str


class NamedEntity(BaseModel):
    """A spaCy named entity extracted from a transcript segment."""

    text: str
    label: str  # PERSON, ORG, GPE, LOC, …
    start_char: int
    end_char: int


# ---------------------------------------------------------------------------
# Redpanda event payloads
# Each event is the message value on its corresponding topic.
# ---------------------------------------------------------------------------

class VideoIngested(BaseModel):
    """
    Emitted to topic: video.ingested
    Produced by: pipelines/ingest_videos.py
    Consumed by: object-worker, transcription-worker
    Also upserted to MongoDB videos collection.
    """

    video_id: str
    movie_name: str = ""   # optional — older messages may not carry this field
    file_path: str  # absolute path workers can read from
    duration_sec: float
    fps: float
    width: int
    height: int
    codec: str
    size_bytes: int
    ingested_at: datetime


class ObjectAnnotationEvent(BaseModel):
    """
    Emitted to topic: annotation.objects
    Produced by: object-worker
    Consumed by: raw-annotation-sink, bytewax-fusion-worker
    """

    video_id: str
    model: str           # e.g. "yolo11n"
    model_version: str   # e.g. "8.2.0"
    start_sec: float
    end_sec: float
    detections: list[Detection]


class TranscriptAnnotationEvent(BaseModel):
    """
    Emitted to topic: annotation.transcripts
    Produced by: transcription-worker
    Consumed by: ner-worker, raw-annotation-sink, bytewax-fusion-worker
    """

    video_id: str
    model: str           # e.g. "faster-whisper"
    model_version: str   # e.g. "1.0.3"
    start_sec: float
    end_sec: float
    segments: list[TranscriptSegment]


class EntityAnnotationEvent(BaseModel):
    """
    Emitted to topic: annotation.entities
    Produced by: ner-worker
    Consumed by: raw-annotation-sink, bytewax-fusion-worker
    """

    video_id: str
    model: str           # e.g. "spacy"
    model_version: str   # e.g. "3.7.0"
    start_sec: float
    end_sec: float
    entities: list[NamedEntity]


class FusedBucket(BaseModel):
    """
    Emitted to topic: bucket.fused
    Produced by: bytewax-fusion-worker
    Consumed by: index-worker
    """

    video_id: str
    bucket_sec: int           # floor(timestamp_sec), 0-indexed
    objects: list[str]        # deduplicated detection labels
    transcript_text: str      # concatenated, deduplicated transcript segments
    entities: list[dict]      # [{"text": ..., "label": ...}, ...]
    search_text: str          # objects + entities + transcript (for BM25)
    fused_at: datetime


class IndexDocument(BaseModel):
    """
    Elasticsearch document in index: video_buckets
    Document id: {video_id}:{bucket_sec}
    """

    video_id: str
    bucket_sec: int
    search_text: str
    objects: list[str]
    entities: list[dict]
    # Reserved for v2 CLIP / sentence-transformer embeddings:
    # text_embedding: list[float] | None = None
    # visual_embedding: list[float] | None = None


class IndexCompletedEvent(BaseModel):
    """
    Emitted to topic: index.completed
    Produced by: index-worker
    Consumed by: (observability only)
    """

    video_id: str
    bucket_sec: int
