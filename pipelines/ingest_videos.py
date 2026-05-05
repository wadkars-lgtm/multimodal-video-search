"""
Video ingestion pipeline.

Reads video records from MongoDB and emits a video.ingested event to Redpanda
for each one.  Optionally filtered to a single movie.  Re-running is idempotent
— it just re-emits events for already-registered videos.

Videos are registered in MongoDB by scripts/download_audio_videos.py at download
time, so there is no filesystem scan here.

Usage:
    python -m pipelines.ingest_videos
    python -m pipelines.ingest_videos --movie "Forrest Gump"
    python -m pipelines.ingest_videos --dry-run
"""

import argparse
import logging
import sys
from pathlib import Path

from src.config import get_settings
from src.mongo import get_client, get_db
from src.redpanda import Topics, flush_producer, make_producer, produce
from src.schemas import VideoIngested

logger = logging.getLogger(__name__)


def ingest(movie_name: str | None = None, dry_run: bool = False) -> int:
    """
    Emit video.ingested events for all videos in MongoDB, optionally filtered
    to a single movie.  Returns the number of events emitted.
    """
    settings = get_settings()

    client = get_client(settings.mongo_uri)
    db = get_db(client, settings.mongo_db)

    query: dict = {}
    if movie_name:
        query["movie_name"] = movie_name

    videos = list(db["videos"].find(query, {"_id": 0}))
    if not videos:
        label = f"movie={movie_name!r}" if movie_name else "all movies"
        logger.warning(f"No videos found in MongoDB for {label}")
        client.close()
        return 0

    label = f"'{movie_name}'" if movie_name else "all movies"
    logger.info(f"Found {len(videos)} video(s) for {label} in MongoDB")

    producer = make_producer(settings.redpanda_brokers) if not dry_run else None
    emitted = 0

    for i, doc in enumerate(videos, 1):
        video_id = doc["video_id"]
        logger.info(f"  [{i}/{len(videos)}] {video_id} ({doc.get('duration_sec', 0):.1f}s)")

        if dry_run:
            print(f"    [dry-run] produce: topic={Topics.VIDEO_INGESTED} key={video_id!r}")
            emitted += 1
            continue

        file_path = doc.get("file_path", "")
        if file_path and not Path(file_path).exists():
            logger.warning(f"    Skipping {video_id} — file not on disk: {file_path}")
            continue

        try:
            event = VideoIngested.model_validate(doc)
        except Exception as exc:
            logger.error(f"    Skipping {video_id} — invalid doc: {exc}")
            continue

        produce(producer, Topics.VIDEO_INGESTED, key=video_id, value=event)
        logger.info(f"    video.ingested emitted")
        emitted += 1

    if producer is not None:
        flush_producer(producer)

    client.close()
    return emitted


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s \u2014 %(message)s",
        datefmt="%H:%M:%S",
    )

    parser = argparse.ArgumentParser(
        description="Emit video.ingested events from MongoDB to Redpanda"
    )
    parser.add_argument(
        "--movie",
        default=None,
        help="Only ingest videos for this movie name (default: all movies)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print what would be emitted without writing to Redpanda",
    )
    args = parser.parse_args()

    count = ingest(movie_name=args.movie, dry_run=args.dry_run)
    print(f"\nDone. Emitted {count} video.ingested event(s).")
    sys.exit(0)


if __name__ == "__main__":
    main()
