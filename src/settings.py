"""Configuration. Every value can be set with an environment variable (or a .env file); see .env.example."""
from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).resolve().parent.parent  # project root, so defaults work from any working directory


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_ignore_empty=True, extra="ignore", protected_namespaces=())

    model_path: Path = ROOT / "models" / "model.joblib"
    model_meta_path: Path = ROOT / "models" / "model_meta.json"
    stream_csv: Path = ROOT / "data" / "stream_sessions.csv"
    output_dir: Path = ROOT / "output"

    # Scores at or above this are flagged. Unset: use the threshold stored with the model.
    risk_threshold: float | None = None

    log_format: Literal["console", "json"] = "console"
    progress_interval_s: float = 2.0
    batch_size: int = 50  # records scored per model call (the Kafka scorer takes whatever has arrived, up to this many)

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    raw_topic: str = "sessions.raw"
    consumer_group: str = "scorers"
    replay_rate: float = 200.0  # records per second the producer sends; 0 means as fast as possible
