"""
Video metadata extraction using ffprobe.

ffprobe is part of the FFmpeg suite and must be on PATH (see RUNBOOK.md § Prerequisites).
"""

import json
import subprocess
from pathlib import Path


def probe_video(file_path: str | Path) -> dict:
    """
    Return key metadata for a video file by running ffprobe.

    Returns a dict with:
        duration_sec  — total duration in seconds (float)
        fps           — frames per second (float)
        width         — frame width in pixels (int)
        height        — frame height in pixels (int)
        codec         — video codec name, e.g. "h264" (str)
        size_bytes    — total file size in bytes (int)

    Raises:
        subprocess.CalledProcessError  — if ffprobe exits non-zero
        ValueError                     — if no video stream is found
    """
    file_path = Path(file_path)

    try:
        result = subprocess.run(
            [
                "ffprobe",
                "-v", "quiet",
                "-print_format", "json",
                "-show_streams",
                "-show_format",
                str(file_path),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
    except FileNotFoundError:
        raise RuntimeError(
            "ffprobe not found — install FFmpeg and make sure it is on PATH.\n"
            "  Windows: winget install Gyan.FFmpeg\n"
            "  Linux:   apt install ffmpeg"
        ) from None
    data = json.loads(result.stdout)

    video_stream = next(
        (s for s in data.get("streams", []) if s.get("codec_type") == "video"),
        None,
    )
    if video_stream is None:
        raise ValueError(f"No video stream found in {file_path}")

    # FPS is stored as a fraction string, e.g. "30000/1001" or "25/1".
    fps_str = video_stream.get("r_frame_rate", "0/1")
    num, den = fps_str.split("/")
    fps = float(num) / float(den) if float(den) else 0.0

    fmt = data.get("format", {})

    return {
        "duration_sec": round(float(fmt.get("duration", 0.0)), 3),
        "fps": round(fps, 3),
        "width": int(video_stream.get("width", 0)),
        "height": int(video_stream.get("height", 0)),
        "codec": video_stream.get("codec_name", "unknown"),
        "size_bytes": int(fmt.get("size", 0)),
    }
