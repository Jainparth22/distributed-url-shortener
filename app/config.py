import logging
import os
import secrets
from dataclasses import dataclass, field


def _secret() -> str:
    value = os.getenv("SECRET_KEY", "")
    if value:
        return value
    logging.getLogger("shortener").warning(
        "SECRET_KEY not set: using a random one; tokens will not survive a restart")
    return secrets.token_hex(32)


@dataclass
class Settings:
    db_path: str = field(default_factory=lambda: os.getenv("DB_PATH", "shortener.db"))
    secret_key: str = field(default_factory=_secret)
    token_hours: int = field(default_factory=lambda: int(os.getenv("TOKEN_EXPIRE_HOURS", "24")))
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", ""))
    cache_ttl: int = field(default_factory=lambda: int(os.getenv("CACHE_TTL_SECONDS", "300")))
    cache_size: int = field(default_factory=lambda: int(os.getenv("CACHE_SIZE", "500")))
    key_prefix: str = field(default_factory=lambda: os.getenv("KEY_PREFIX", "short"))
    rate_capacity: int = field(default_factory=lambda: int(os.getenv("RATE_CAPACITY", "10")))
    rate_refill: float = field(default_factory=lambda: float(os.getenv("RATE_REFILL", "0.5")))
