import os


class Settings:
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://redis:6379/0")

    # Token bucket defaults — overridable per API key later via Redis config keys
    BUCKET_CAPACITY: int = int(os.getenv("BUCKET_CAPACITY", "20"))
    REFILL_RATE_PER_SEC: float = float(os.getenv("REFILL_RATE_PER_SEC", "5"))

    # Fail-open: if Redis is unreachable, let requests through instead of blocking everyone.
    # Fail-closed is safer against abuse but turns a Redis outage into a full backend outage.
    FAIL_OPEN: bool = os.getenv("FAIL_OPEN", "true").lower() == "true"

    # Circuit breaker: after this many consecutive Redis failures, stop calling Redis
    # entirely for OPEN_DURATION_SECONDS and just apply the fail-open/fail-closed
    # decision directly. Without this, every request during an outage pays the full
    # connection-timeout cost before falling back — with 100s of req/s that timeout
    # cost is far worse than the outage itself.
    CIRCUIT_FAILURE_THRESHOLD: int = int(os.getenv("CIRCUIT_FAILURE_THRESHOLD", "3"))
    CIRCUIT_OPEN_SECONDS: float = float(os.getenv("CIRCUIT_OPEN_SECONDS", "5"))

    BACKEND_URL: str = os.getenv("BACKEND_URL", "http://backend:9000")

    # Only these API keys get their own bucket (comma-separated). A missing or unknown
    # key is limited by client IP instead, so inventing keys can't mint fresh quota.
    API_KEYS: frozenset[str] = frozenset(
        k.strip() for k in os.getenv("API_KEYS", "").split(",") if k.strip()
    )


settings = Settings()
