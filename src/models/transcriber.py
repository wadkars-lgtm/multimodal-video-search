"""
faster-whisper based audio transcription for video files.

faster-whisper (and therefore CTranslate2) is in the [workers] optional extra —
this module must only be imported by worker processes, not by the API or
CPU-only pipeline scripts.
"""

import importlib.metadata
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


class Transcriber:
    """
    Wraps faster-whisper WhisperModel for transcription of video/audio files.

    faster-whisper reads video files directly via ffmpeg (no separate audio
    extraction step needed).  It uses CTranslate2 for efficient CPU or CUDA
    inference.

    Compute type guidance:
      - "int8"          — CPU-safe, good accuracy, lowest memory
      - "float16"       — GPU only (CUDA), fastest, full precision
      - "int8_float16"  — GPU, INT8 activations + FP16 weights (good balance)
    """

    def __init__(
        self,
        model_name: str = "small",
        device: str = "cpu",
        compute_type: str = "int8",
    ) -> None:
        # Deferred import — faster_whisper is a [workers] extra.
        from faster_whisper import WhisperModel  # noqa: PLC0415

        self.model_name = model_name
        self.device = device
        self.compute_type = compute_type
        self.model_version = _faster_whisper_version()

        logger.info(
            f"Loading Whisper model: {model_name} "
            f"(device={device}, compute_type={compute_type})"
        )
        self._model = WhisperModel(model_name, device=device, compute_type=compute_type)
        logger.info("Whisper model ready")

    def transcribe(self, video_path: str | Path) -> list:
        """
        Transcribe the audio track of *video_path*.

        Returns a list of TranscriptSegment instances covering the full video,
        or an empty list if the file has no audio stream (video-only files).

        faster-whisper uses PyAV to demux audio — PyAV raises IndexError if
        there is no audio stream.  We check first and short-circuit cleanly.
        """
        import av  # noqa: PLC0415

        from src.schemas import TranscriptSegment  # noqa: PLC0415

        # Pre-check: skip files with no audio stream rather than letting
        # PyAV raise IndexError inside faster-whisper's decode_audio().
        with av.open(str(video_path)) as container:
            if not container.streams.audio:
                logger.info(
                    f"  {Path(video_path).name}: no audio track — returning empty transcript"
                )
                return []

        segments_gen, info = self._model.transcribe(
            str(video_path),
            beam_size=5,
        )
        language = info.language

        segments = [
            TranscriptSegment(
                text=seg.text.strip(),
                start_sec=round(seg.start, 3),
                end_sec=round(seg.end, 3),
                language=language,
            )
            for seg in segments_gen  # consume the lazy generator
        ]
        logger.info(
            f"  {Path(video_path).name}: {len(segments)} segments, language={language}"
        )
        return segments


def _faster_whisper_version() -> str:
    try:
        return importlib.metadata.version("faster-whisper")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"
