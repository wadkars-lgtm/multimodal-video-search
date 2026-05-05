"""
Application settings loaded from environment variables / .env file.

Defaults are set for host-based development (infra running in Docker,
scripts/API running on the host).  The docker-compose .env overrides
these with Docker-internal service names (redpanda:9092, mongo:27017, …).
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- Redpanda -----------------------------------------------------------
    # Internal address used by Docker containers.
    redpanda_brokers: str = "localhost:19092"
    # External address for scripts running on the host.  Empty = not set.
    redpanda_brokers_external: str = ""

    # --- MongoDB ------------------------------------------------------------
    mongo_uri: str = "mongodb://localhost:27017"
    mongo_db: str = "video_search"

    # --- Elasticsearch ------------------------------------------------------
    es_host: str = "http://localhost:9200"
    es_index: str = "video_buckets"

    # --- API ----------------------------------------------------------------
    api_port: int = 8000

    # --- Data paths ---------------------------------------------------------
    data_dir: str = "data/videos"
    clips_dir: str = "data/clips"
    # Path to the movies config file (one movie name per line).
    # Relative paths are resolved from the repo root.
    movies_config: str = "config/movies.txt"

    # --- Object detection worker --------------------------------------------
    detection_fps: int = 1
    yolo_model: str = "yolo11n.pt"
    yolo_conf: float = 0.25
    # cpu or cuda — default cpu until GPU driver is confirmed working.
    yolo_device: str = "cpu"

    # --- Transcription worker -----------------------------------------------
    whisper_model: str = "small"
    # Default to cpu — override to cuda once the GPU driver is installed.
    whisper_device: str = "cpu"
    whisper_compute_type: str = "int8"

    # --- NER worker ---------------------------------------------------------
    spacy_model: str = "en_core_web_sm"

    # --- Consumer group IDs -------------------------------------------------
    object_worker_group: str = "object-worker-group"
    transcription_worker_group: str = "transcription-worker-group"
    ner_worker_group: str = "ner-worker-group"
    raw_sink_group: str = "raw-annotation-sink-group"
    fusion_group: str = "bytewax-fusion-group"
    index_worker_group: str = "index-worker-group"


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance (reads .env once per process)."""
    return Settings()
