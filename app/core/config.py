from pydantic_settings import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    APP_NAME: str = "OptiFlow Historian"
    APP_VERSION: str = "1.0.0"
    API_PREFIX: str = "/api/v1"

    HOST: str = "0.0.0.0"
    PORT: int = 8100

    # TimescaleDB
    TIMESCALE_URL: str = "postgresql+asyncpg://historian:historian@timescaledb:5432/optiflow_historian"
    TIMESCALE_POOL_SIZE: int = 10

    # Redis Streams bus
    REDIS_URL: str = "redis://redis:6379/1"
    CONSUMER_GROUP: str = "historian-writer"
    CONSUMER_NAME: str = "historian-01"
    BATCH_SIZE: int = 500
    BLOCK_MS: int = 3_000

    # Swinging Door compression per-tag default tolerance
    # Override per tag via DEADBAND_CONFIG env as JSON: {"VRP-001.pj": 0.05}
    DEFAULT_DEADBAND: float = 0.0    # 0 = desabilitado, usa só swinging door
    DEFAULT_SDT_DEVIATION: float = 0.5  # % do span configurável por tag
    HISTORIAN_HEARTBEAT_S: float = 15.0

    # Retention
    HOT_RETENTION_DAYS: int = 365
    COMPRESS_AFTER_DAYS: int = 7

    # Parquet export
    PARQUET_OUTPUT_DIR: str = "/data/parquet"
    PARQUET_EXPORT_DAYS: int = 30  # janela de cada export

    LOG_LEVEL: str = "INFO"

    class Config:
        env_file = ".env"
        case_sensitive = True


settings = Settings()
