from pydantic_settings import BaseSettings
from functools import lru_cache


class AppConfig(BaseSettings):
    db_path: str = "notify_queue.db"
    max_retries: int = 5
    base_retry_interval_sec: float = 2.0
    retry_backoff_factor: float = 2.0
    worker_poll_interval_sec: float = 1.0
    sim_success_rate: float = 0.5
    sim_temp_fail_rate: float = 0.35
    sim_perm_fail_rate: float = 0.15
    batch_reissue_limit: int = 100
    batch_preview_snapshot_ttl_sec: int = 1800

    model_config = {"env_prefix": "NQ_"}


@lru_cache
def get_config() -> AppConfig:
    return AppConfig()
