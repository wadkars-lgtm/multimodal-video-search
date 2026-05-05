"""
MongoDB client and collection helpers.

All writes are upserts keyed on the composite idempotency keys defined in
CLAUDE.md — re-running any part of the pipeline is safe.
"""

import logging
from datetime import datetime, timezone

from pymongo import ASCENDING, MongoClient
from pymongo.database import Database

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Client / database
# ---------------------------------------------------------------------------

def get_client(uri: str) -> MongoClient:  # type: ignore[type-arg]
    return MongoClient(uri)


def get_db(client: MongoClient, db_name: str) -> Database:  # type: ignore[type-arg]
    return client[db_name]


# ---------------------------------------------------------------------------
# Index creation — idempotent, call once at worker startup
# ---------------------------------------------------------------------------

def ensure_indexes(db: Database) -> None:  # type: ignore[type-arg]
    """Create all collection indexes.  Safe to call multiple times."""

    db["videos"].create_index([("video_id", ASCENDING)], unique=True)
    db["movies"].create_index([("movie_name", ASCENDING)], unique=True)

    _annotation_index(db, "raw_object_annotations")
    _annotation_index(db, "raw_transcript_annotations")
    _annotation_index(db, "raw_entity_annotations")

    logger.info("MongoDB indexes ensured")


def _annotation_index(db: Database, collection: str) -> None:  # type: ignore[type-arg]
    """Shared composite index for all raw annotation collections."""
    db[collection].create_index(
        [
            ("video_id", ASCENDING),
            ("model", ASCENDING),
            ("model_version", ASCENDING),
            ("start_sec", ASCENDING),
            ("end_sec", ASCENDING),
        ],
        unique=True,
    )


# ---------------------------------------------------------------------------
# Upsert helpers — one per collection
# ---------------------------------------------------------------------------

def upsert_video(db: Database, doc: dict) -> None:  # type: ignore[type-arg]
    db["videos"].update_one(
        {"video_id": doc["video_id"]},
        {"$set": doc},
        upsert=True,
    )


def upsert_object_annotation(db: Database, doc: dict) -> None:  # type: ignore[type-arg]
    db["raw_object_annotations"].update_one(
        _annotation_filter(doc), {"$set": doc}, upsert=True
    )


def upsert_transcript_annotation(db: Database, doc: dict) -> None:  # type: ignore[type-arg]
    db["raw_transcript_annotations"].update_one(
        _annotation_filter(doc), {"$set": doc}, upsert=True
    )


def upsert_entity_annotation(db: Database, doc: dict) -> None:  # type: ignore[type-arg]
    db["raw_entity_annotations"].update_one(
        _annotation_filter(doc), {"$set": doc}, upsert=True
    )


def upsert_movie(db: Database, movie_name: str, search_query: str, video_ids: list[str]) -> None:  # type: ignore[type-arg]
    db["movies"].update_one(
        {"movie_name": movie_name},
        {"$set": {
            "movie_name": movie_name,
            "search_query": search_query,
            "video_ids": video_ids,
            "downloaded_at": datetime.now(timezone.utc).isoformat(),
        }},
        upsert=True,
    )


def get_movies(db: Database) -> list[dict]:  # type: ignore[type-arg]
    return list(db["movies"].find({}, {"_id": 0}).sort("movie_name", ASCENDING))


# ---------------------------------------------------------------------------
# Internal
# ---------------------------------------------------------------------------

def _annotation_filter(doc: dict) -> dict:
    return {
        "video_id": doc["video_id"],
        "model": doc["model"],
        "model_version": doc["model_version"],
        "start_sec": doc["start_sec"],
        "end_sec": doc["end_sec"],
    }
