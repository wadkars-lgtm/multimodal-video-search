"""
Download short YouTube movie clips into data/videos/ and register them in MongoDB.

Uses yt-dlp's YouTube search to find clips matching the movie name.  All clips are
downloaded as MP4 with audio so the transcription worker has something to process.

After download, each clip is probed with ffprobe and upserted to MongoDB (videos
collection with movie_name, movies collection as registry).

Usage:
    python scripts/download_audio_videos.py --movie "Forrest Gump"
    python scripts/download_audio_videos.py --movie "Forrest Gump" --count 5 --max-duration 180
    python scripts/download_audio_videos.py --movie "Forrest Gump" --dest data/videos

Prerequisites:
    pip install -e ".[workers,ui]"
"""

import argparse
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Download YouTube movie clips and register them in MongoDB"
    )
    parser.add_argument(
        "--movie",
        required=True,
        help='Movie name used for YouTube search and MongoDB key (e.g. "Forrest Gump")',
    )
    parser.add_argument(
        "--count",
        type=int,
        default=5,
        help="Number of clips to download (default: 5)",
    )
    parser.add_argument(
        "--dest",
        type=Path,
        default=Path("data/videos"),
        help="Destination directory (default: data/videos)",
    )
    parser.add_argument(
        "--max-duration",
        type=int,
        default=180,
        dest="max_duration",
        help="Skip clips longer than this many seconds (default: 180)",
    )
    parser.add_argument(
        "--ffmpeg-location",
        default=None,
        dest="ffmpeg_location",
        help="Path to the directory containing ffmpeg (e.g. C:\\ffmpeg\\bin).",
    )
    args = parser.parse_args()

    try:
        import yt_dlp  # noqa: PLC0415
    except ImportError:
        print("ERROR: yt-dlp is not installed.\nRun:  pip install -e '.[workers,ui]'",
              file=sys.stderr)
        sys.exit(1)

    # Construct YouTube search query from movie name.
    search_query = f"{args.movie} movie clip"
    search_term = f"ytsearch{args.count * 2}:{search_query}"

    args.dest.mkdir(parents=True, exist_ok=True)
    downloaded_ids = _download_clips(
        yt_dlp, search_term, args.count, args.max_duration, args.dest, args.ffmpeg_location
    )

    if downloaded_ids:
        _register_in_mongo(args.movie, search_query, downloaded_ids, args.dest)
    else:
        print("No new clips downloaded — nothing to register.")


def _download_clips(
    yt_dlp, search_term: str, count: int, max_duration: int, dest: Path,
    ffmpeg_location: str | None = None,
) -> list[str]:
    """Download clips and return list of video_ids (YouTube IDs) that are now on disk."""
    print(f"Searching YouTube: {search_term!r}")
    print(f"Filter: duration \u2264 {max_duration}s  |  Target: {count} clips\n")

    flat_opts = {"quiet": True, "no_warnings": True, "extract_flat": True}
    with yt_dlp.YoutubeDL(flat_opts) as ydl:
        result = ydl.extract_info(search_term, download=False)

    entries = result.get("entries", []) if result else []
    candidates = [
        e for e in entries
        if (e.get("duration") or 0) <= max_duration and (e.get("duration") or 0) > 0
    ][:count]

    if not candidates:
        print("No short clips found. Try a different --movie or --max-duration.")
        return []

    print(f"Found {len(candidates)} candidate clip(s). Downloading \u2026\n")

    ydl_opts = {
        "format": "bestvideo[height<=480][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<=480]+bestaudio/best[height<=480]",
        "merge_output_format": "mp4",
        "outtmpl": str(dest / "%(id)s.%(ext)s"),
        "quiet": False,
        "no_warnings": True,
        "noplaylist": True,
        "download_archive": str(dest / ".yt_dlp_archive"),
        **({"ffmpeg_location": ffmpeg_location} if ffmpeg_location else {}),
    }

    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        for entry in candidates:
            url = f"https://www.youtube.com/watch?v={entry['id']}"
            title = entry.get("title", entry["id"])[:60]
            duration = entry.get("duration", 0)
            print(f"  [{duration:>3}s] {title}")
            try:
                ydl.download([url])
            except yt_dlp.utils.DownloadError as exc:
                print(f"         SKIP \u2014 {exc}")

    # Return IDs for files that actually exist on disk after download.
    on_disk = [e["id"] for e in candidates if (dest / f"{e['id']}.mp4").exists()]
    print(f"\nDone \u2014 {len(on_disk)} clip(s) available in {dest.resolve()}")
    return on_disk


def _register_in_mongo(movie_name: str, search_query: str, video_ids: list[str], dest: Path) -> None:
    """Probe each downloaded file and register in MongoDB videos + movies collections."""
    try:
        from src.config import get_settings  # noqa: PLC0415
        from src.mongo import ensure_indexes, get_client, get_db, upsert_movie, upsert_video  # noqa: PLC0415
        from src.schemas import VideoIngested  # noqa: PLC0415
        from src.video_utils import probe_video  # noqa: PLC0415
    except ImportError as exc:
        print(f"WARNING: Cannot import src modules \u2014 skipping MongoDB registration: {exc}")
        return

    from datetime import datetime, timezone  # noqa: PLC0415

    settings = get_settings()
    client = get_client(settings.mongo_uri)
    db = get_db(client, settings.mongo_db)
    ensure_indexes(db)

    registered = []
    for video_id in video_ids:
        file_path = dest / f"{video_id}.mp4"
        if not file_path.exists():
            print(f"  SKIP {video_id} \u2014 file not found")
            continue
        try:
            meta = probe_video(file_path)
        except Exception as exc:
            print(f"  SKIP {video_id} \u2014 ffprobe failed: {exc}")
            continue

        doc = VideoIngested(
            video_id=video_id,
            movie_name=movie_name,
            file_path=str(file_path.resolve()),
            ingested_at=datetime.now(timezone.utc),
            **meta,
        ).model_dump()
        upsert_video(db, doc)
        registered.append(video_id)
        print(f"  Registered {video_id} ({meta.get('duration_sec', 0):.1f}s) \u2192 MongoDB")

    upsert_movie(db, movie_name, search_query, registered)
    print(f"\n  Movie '{movie_name}': {len(registered)} clip(s) registered in MongoDB.")
    client.close()


if __name__ == "__main__":
    main()
