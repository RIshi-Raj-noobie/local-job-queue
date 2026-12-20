from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://jobqueue:jobqueue@localhost:5432/jobqueue"
    redis_url: str = "redis://localhost:6379/0"
    max_retries: int = 5
    base_backoff_seconds: float = 1.0
    worker_concurrency: int = 4
    api_port: int = 8000


@lru_cache
def get_settings() -> Settings:
    return Settings()
