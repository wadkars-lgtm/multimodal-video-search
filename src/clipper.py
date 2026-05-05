"""
FFmpeg clip reconstruction.

Given a source video file, a start time (seconds), and a duration (seconds),
extracts a clip using FFmpeg with libx264/aac re-encoding for frame accuracy.

Output filename: {video_id}_{bucket_sec}.mp4
Re-running with the same arguments overwrites the existing clip (idempotent).
"""

import logging
import subprocess
from pathlib import Path

logger = logging.getLogger(__name__)


def extract_clip(
    source_path: str | Path,
    start_sec: float,
    duration_sec: float,
    output_path: str | Path,
) -> Path:
    """
    Extract a clip from source_path using FFmpeg.

    Seeks to start_sec before input (fast I/O seek) then re-encodes with
    libx264/aac for frame accuracy.  Output is overwritten if already exists.

    Returns the output path.
    Raises RuntimeError if FFmpeg exits non-zero.
    """
    source_path = Path(source_path)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    cmd = [
        "ffmpeg",
        "-y",                         # overwrite output without prompting
        "-ss", str(start_sec),         # fast seek before input
        "-i", str(source_path),
        "-t", str(duration_sec),
        "-map", "0:v:0",              # always include video
        "-map", "0:a:0?",             # include audio only if present (? = optional)
        "-c:v", "libx264",
        "-pix_fmt", "yuv420p",        # browser-compatible pixel format
        "-c:a", "aac",
        "-movflags", "+faststart",     # moov atom at front for streaming
        str(output_path),
    ]

    logger.info(
        f"Extracting clip: {source_path.name} "
        f"[{start_sec:.2f}s +{duration_sec:.1f}s] → {output_path.name}"
    )
    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        logger.error(f"FFmpeg failed (exit {result.returncode}):\n{result.stderr[-1000:]}")
        raise RuntimeError(
            f"FFmpeg failed with exit code {result.returncode}. "
            f"Check that FFmpeg is on PATH and the source file is readable."
        )

    size = output_path.stat().st_size if output_path.exists() else 0
    if size < 1000:
        logger.warning(
            f"Clip suspiciously small ({size} bytes) — FFmpeg may have produced "
            f"an empty file. stderr:\n{result.stderr[-1000:]}"
        )
    else:
        logger.info(f"Clip ready: {output_path.name} ({size // 1024} KB)")

    return output_path


def clip_around_bucket(
    video_id: str,
    bucket_sec: int,
    data_dir: str | Path,
    clips_dir: str | Path,
    window_sec: float = 5.0,
) -> Path:
    """
    Find the source video for video_id and extract a window_sec clip centred
    on bucket_sec.

    The clip centre is placed at the middle of the matched second
    (bucket_sec + 0.5).  The clip is clamped to start at 0 if the window
    would go negative.

    Output: clips_dir/{video_id}_{bucket_sec}.mp4
    Returns the output path.
    Raises FileNotFoundError if no matching source video is found.
    """
    data_dir = Path(data_dir)
    clips_dir = Path(clips_dir)

    # Find source file — any extension matching the video_id stem.
    candidates = list(data_dir.glob(f"{video_id}.*"))
    if not candidates:
        raise FileNotFoundError(
            f"No video file found for video_id={video_id!r} in {data_dir}. "
            f"Check that DATA_DIR is set correctly and the video was ingested."
        )
    source = candidates[0]

    # Centre the window on the middle of the matched second.
    half = window_sec / 2.0
    start_sec = max(0.0, bucket_sec + 0.5 - half)

    output = clips_dir / f"{video_id}_{bucket_sec}.mp4"
    return extract_clip(source, start_sec, window_sec, output)
