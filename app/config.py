"""Application configuration via environment variables."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="", extra="ignore")

    replica_id: str = "api-local"
    database_url: str = "postgresql://postgres:postgres@localhost:5432/inventory"
    payment_service_url: str = "http://localhost:8090"

    db_pool_min: int = 5
    db_pool_max: int = 35

    reservation_ttl_seconds: int = 300
    expiry_sweep_interval_seconds: float = 1.0
    recovery_interval_seconds: float = 1.0
    reconcile_interval_seconds: float = 1.0

    saga_lease_seconds: int = 12
    idempotency_lease_seconds: int = 20
    idempotency_wait_timeout_seconds: float = 25.0
    idempotency_poll_interval_seconds: float = 0.04

    payment_timeout_seconds: float = 1.5
    max_reconcile_attempts: int = 30

    optimizer_max_nodes_visited: int = 5000
    optimizer_time_budget_ms: float = 20.0
    max_reserve_retries: int = 5


settings = Settings()
