import os

from dotenv import load_dotenv
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class Settings(BaseModel):
    """Validated configuration. Load env explicitly when constructing the application."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    APP_ENV: str = "dev"
    ORCHESTRATION_ENABLED: bool = False
    DAGSTER_URL: str = "http://127.0.0.1:3000"
    LOG_LEVEL: str = "INFO"
    MUASAMCONG_BASE_URL: str = "https://muasamcong.mof.gov.vn"
    MUASAMCONG_TIMEOUT_SECONDS: float = Field(default=30, gt=0)
    MUASAMCONG_MAX_ATTEMPTS: int = Field(default=3, ge=1, le=10)
    MUASAMCONG_MAX_RETRY_DELAY_SECONDS: float = Field(default=30, ge=0, le=300)
    MUASAMCONG_MAX_INFLIGHT: int = Field(default=3, ge=1, le=32)
    MUASAMCONG_REQUEST_INTERVAL_SECONDS: float = Field(default=0, ge=0, le=60, allow_inf_nan=False)
    KHLCNT_PACKAGE_WORKERS: int = Field(default=3, ge=1, le=32)
    MUASAMCONG_TOKEN: str | None = Field(default=None, repr=False)
    NOTIFY_QUALITY_CONFIG: str | None = None
    BRONZE_BATCH_BYTES: int = Field(default=64 * 1024 * 1024, gt=0)
    BRONZE_BATCH_RECORDS: int = Field(default=5000, gt=0)
    BID_OPENING_WATCH_PATH: str = "data/watch/bid_opening.sqlite3"
    BID_OPENING_WATCH_MAX_DAYS: int = Field(default=31, gt=0)
    BID_OPENING_DETAIL_WORKERS: int = Field(default=4, ge=1, le=32)
    BID_OPENING_MAX_INFLIGHT: int = Field(default=4, ge=1, le=32)
    BID_OPENING_REQUEST_INTERVAL_SECONDS: float = Field(default=0.1, ge=0, le=60, allow_inf_nan=False)
    OBJECT_STORAGE_ENDPOINT: str = "http://localhost:8333"
    OBJECT_STORAGE_ACCESS_KEY: str | None = Field(default=None, repr=False)
    OBJECT_STORAGE_SECRET_KEY: str | None = Field(default=None, repr=False)
    LAYERED_STORAGE: bool = False
    OBJECT_STORAGE_BUCKET: str = "procurement-lakehouse"
    ICEBERG_CATALOG_URI: str = "http://localhost:8181"
    ICEBERG_WAREHOUSE: str = "s3://warehouse"
    ICEBERG_CATALOG_PORT: int = Field(default=8181, ge=1, le=65535)
    SILVER_RELEASE_NAMESPACE: str = "silver"
    SILVER_TARGET_NAMESPACE: str = "silver"
    GOLD_RELEASE_NAMESPACE: str = "gold"
    GOLD_TARGET_NAMESPACE: str = "gold"
    DLT_PIPELINES_DIR: str | None = None
    INGESTION_LOCK_DIR: str = "data/locks"
    OPS_SYNC_WORKERS: int = Field(default=8, ge=1, le=32)

    @field_validator("MUASAMCONG_BASE_URL", "OBJECT_STORAGE_ENDPOINT", "ICEBERG_CATALOG_URI")
    @classmethod
    def http_endpoint(cls, value: str) -> str:
        from urllib.parse import urlsplit

        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("Endpoint must be an absolute HTTP(S) URL")
        return value

    @model_validator(mode="after")
    def check_layered_storage(self):
        if self.LAYERED_STORAGE and self.OBJECT_STORAGE_BUCKET != "bronze":
            raise ValueError("Layered storage requires OBJECT_STORAGE_BUCKET=bronze")
        return self

    @field_validator("LOG_LEVEL")
    @classmethod
    def log_level(cls, value: str) -> str:
        value = value.upper()
        if value not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError("Unsupported log level")
        return value

    @classmethod
    def from_environment(cls, *, dotenv: bool = True) -> "Settings":
        if dotenv:
            load_dotenv()
        return cls.model_validate(
            {key: os.environ[key] for key in cls.model_fields if key in os.environ}
        )


# Compatibility for existing modules; tests and new entry points may construct Settings directly.
settings = Settings.from_environment()
