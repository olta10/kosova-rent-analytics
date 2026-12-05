"""Konfigurimi lexohet vetëm nga variablat e mjedisit / skedari .env.

Asnjë fjalëkalim apo çelës sekret nuk vendoset në kod (kërkesa 2.6).
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "sqlite:///data/rentks.db"
    # I detyrueshëm: nëse mungon, aplikacioni nuk niset.
    jwt_secret: str = Field(min_length=32)
    jwt_expire_minutes: int = 60

    kafka_bootstrap: str = "localhost:29092"
    kafka_topic_raw: str = "listings.raw"
    kafka_topic_rejected: str = "listings.rejected"
    kafka_group_id: str = "rentks-consumer"

    raw_data_dir: str = "data/raw"
    model_dir: str = "models"
    stats_cache_ttl_seconds: int = 60
    login_max_failures: int = 5
    login_lock_seconds: int = 300

    spark_master: str = "local[*]"
    spark_jars: str = ""  # p.sh. /opt/jars/postgresql.jar (në Docker)

    api_base_url: str = "http://localhost:8000"


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
