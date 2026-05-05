"""
YOLO-based object detector for video frames.

ultralytics and opencv-python-headless are in the [workers] optional extra —
this module must only be imported by worker processes, not by the API or
CPU-only pipeline scripts.
"""

import importlib.metadata
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


class ObjectDetector:
    """
    Wraps ultralytics YOLO for per-frame detection over a video file.

    The model file (e.g. yolo11n.pt) is downloaded automatically by ultralytics
    on first use and cached in the current working directory.
    """

    def __init__(
        self,
        model_name: str = "yolo11n.pt",
        conf_threshold: float = 0.25,
        device: str = "cpu",
    ) -> None:
        # Deferred import — ultralytics is a [workers] extra.
        from ultralytics import YOLO  # noqa: PLC0415

        self.conf_threshold = conf_threshold
        self.device = device
        self.model_name = Path(model_name).stem   # "yolo11n.pt" → "yolo11n"
        self.model_version = _ultralytics_version()

        logger.info(f"Loading {model_name} (conf≥{conf_threshold}, device={device})")
        self._model = YOLO(model_name)
        self._model.to(device)
        logger.info(f"Model ready — device: {self._model.device}")

    def detect_video(self, video_path: str | Path, fps: int = 1):
        """
        Sample frames from *video_path* at *fps* frames/second and run detection.

        Yields:
            (frame_sec: float, detections: list[Detection])

        Every sampled frame is yielded — including frames with zero detections —
        so downstream consumers have a complete record of which frames were examined.
        """
        import cv2  # noqa: PLC0415

        from src.schemas import Detection  # noqa: PLC0415

        cap = cv2.VideoCapture(str(video_path))
        if not cap.isOpened():
            raise ValueError(f"Cannot open video: {video_path}")

        video_fps: float = cap.get(cv2.CAP_PROP_FPS) or 25.0
        # Sample every Nth frame to hit approximately *fps* detections per second.
        frame_interval = max(1, round(video_fps / fps))

        frame_idx = 0
        try:
            while True:
                ret, frame = cap.read()
                if not ret:
                    break

                if frame_idx % frame_interval == 0:
                    frame_sec = round(frame_idx / video_fps, 3)
                    results = self._model(
                        frame, conf=self.conf_threshold, verbose=False, device=self.device
                    )
                    detections = [
                        Detection(
                            label=results[0].names[int(box.cls)],
                            confidence=round(float(box.conf), 4),
                            bbox_xyxy=[round(v, 1) for v in box.xyxy[0].tolist()],
                            frame_sec=frame_sec,
                        )
                        for box in results[0].boxes
                    ]
                    yield frame_sec, detections

                frame_idx += 1
        finally:
            cap.release()


def _ultralytics_version() -> str:
    try:
        return importlib.metadata.version("ultralytics")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"
