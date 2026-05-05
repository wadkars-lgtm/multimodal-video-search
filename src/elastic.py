"""
Elasticsearch client and index helpers.

Index name:  video_buckets  (configured via Settings.es_index)
Document id: {video_id}:{bucket_sec}

BM25 text search in v1.  Fields text_embedding and visual_embedding are
reserved as dense_vector for v2 hybrid search (not mapped yet).

All writes are upserts keyed on document id — re-running is safe.
"""

import logging

from elasticsearch import Elasticsearch

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Index mapping — v1 BM25 only
# ---------------------------------------------------------------------------

_MAPPINGS = {
    "properties": {
        "video_id":     {"type": "keyword"},
        "bucket_sec":   {"type": "integer"},
        "search_text":  {"type": "text"},
        "objects":      {"type": "keyword"},
        "entities": {
            "type": "object",
            "properties": {
                "text":  {"type": "keyword"},
                "label": {"type": "keyword"},
            },
        },
        # Reserved for v2 CLIP / sentence-transformer embeddings:
        # "text_embedding":   {"type": "dense_vector", "dims": 384},
        # "visual_embedding": {"type": "dense_vector", "dims": 512},
    }
}


# ---------------------------------------------------------------------------
# Client / index management
# ---------------------------------------------------------------------------

def make_client(host: str) -> Elasticsearch:
    """Create an Elasticsearch 8.x client."""
    return Elasticsearch(host)


def ensure_index(client: Elasticsearch, index: str) -> bool:
    """
    Create the index with BM25 mapping if it does not already exist.
    If the index exists but video_id is not a keyword field (e.g. auto-mapped as
    text), delete and recreate it so collapse queries work correctly.

    Returns True if the index was freshly created or recreated (i.e. it is now
    empty), False if it already existed with the correct mapping.  Callers can
    use this to decide whether to re-read upstream topics from the beginning.
    """
    if client.indices.exists(index=index):
        mapping = client.indices.get_mapping(index=index)
        props = mapping[index]["mappings"].get("properties", {})
        if props.get("video_id", {}).get("type") != "keyword":
            logger.warning(
                f"Index {index!r} has wrong video_id type "
                f"({props.get('video_id', {})}); dropping and recreating."
            )
            client.indices.delete(index=index)
        else:
            logger.info(f"Elasticsearch index already exists: {index!r}")
            return False

    client.indices.create(index=index, mappings=_MAPPINGS)
    logger.info(f"Elasticsearch index created: {index!r}")
    return True


# ---------------------------------------------------------------------------
# Upsert helper
# ---------------------------------------------------------------------------

def upsert_bucket(client: Elasticsearch, index: str, doc: dict) -> None:
    """
    Upsert a fused-bucket document.

    Document id is '{video_id}:{bucket_sec}', matching the stable key defined
    in CLAUDE.md.  Calling this multiple times with the same id overwrites the
    existing document — safe for pipeline reruns.
    """
    doc_id = f"{doc['video_id']}:{doc['bucket_sec']}"
    client.index(index=index, id=doc_id, document=doc)
