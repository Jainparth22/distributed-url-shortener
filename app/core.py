"""Code generation, validation, SingleFlight, resolution, analytics and limits."""
import asyncio
import hashlib
import hmac
import logging
import re
import secrets
import string
import time
from collections import OrderedDict
from urllib.parse import urlsplit

from .db import Database

log = logging.getLogger("shortener")
CHARSET = string.ascii_letters + string.digits
CODE_LENGTH = 7
CUSTOM_CODE = re.compile(r"[A-Za-z0-9_-]{3,32}")
NEGATIVE_TTL = 30


def base62_encode(n: int) -> str:
    if n == 0:
        return CHARSET[0]
    chars = []
    while n:
        n, r = divmod(n, 62)
        chars.append(CHARSET[r])
    return "".join(reversed(chars))


def random_code() -> str:
    """Random, not sequential, so codes cannot be enumerated by counting."""
    return base62_encode(secrets.randbelow(62 ** CODE_LENGTH)).rjust(CODE_LENGTH, CHARSET[0])


def validate_url(url: str) -> str:
    if len(url) > 2048 or any(c <= " " or c == "\x7f" for c in url):
        raise ValueError("URL is too long or contains spaces or control characters")
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError("only absolute http and https URLs are accepted")
    if parts.username or parts.password:
        raise ValueError("URLs with embedded credentials are not accepted")
    return url


def hash_password(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, n=2 ** 14, r=8, p=1)


class SingleFlight:
    """Concurrent calls for one key share one execution (per process)."""

    def __init__(self):
        self._inflight: dict[str, asyncio.Task] = {}
        self.deduped_requests = 0

    async def do(self, key: str, fn):
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.ensure_future(fn())
            self._inflight[key] = task
            task.add_done_callback(lambda _: self._inflight.pop(key, None))
        else:
            self.deduped_requests += 1
        # shield: one cancelled caller must not cancel the work others wait for
        return await asyncio.shield(task)


class Resolver:
    """Cache-aside read path."""

    def __init__(self, db: Database, cache, ttl: int):
        self.db, self.cache, self.ttl = db, cache, ttl
        self.flight = SingleFlight()
        self.hits = self.misses = 0

    async def resolve(self, code: str) -> tuple[int, str | None, bool]:
        """Returns (status, url, cache_hit); status is 200, 404 or 410."""
        entry = await self.cache.get(code)
        hit = entry is not None
        if hit:
            self.hits += 1
        else:
            self.misses += 1
            entry = await self.flight.do(code, lambda: self._load(code))
        if "missing" in entry:
            return entry["missing"], None, hit
        if entry["expires_at"] <= time.time():  # checked on hits too
            return 410, None, hit
        return 200, entry["url"], hit

    async def _load(self, code: str) -> dict:
        record = await asyncio.to_thread(self.db.get, code)
        if record is None:
            entry, ttl = {"missing": 404}, NEGATIVE_TTL
        elif record["deleted_at"] or record["expires_at"] <= time.time():
            entry, ttl = {"missing": 410}, NEGATIVE_TTL
        else:
            entry = {"url": record["original_url"], "expires_at": record["expires_at"]}
            ttl = self.entry_ttl(record)
        await self.cache.fill(code, entry, ttl)
        return entry

    def entry_ttl(self, record: dict) -> float:
        return max(0.001, min(self.ttl, record["expires_at"] - time.time()))


class ClickRecorder:
    """Keeps database writes off the redirect path.

    Best effort: the queue is bounded (excess is counted and dropped) and clicks
    still queued are lost if the process is killed. A clean shutdown flushes.
    """

    def __init__(self, db: Database, secret: str, max_queued: int = 10_000):
        self.db, self.secret = db, secret.encode()
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=max_queued)
        self.processed = self.dropped = 0

    def record(self, code: str, ip: str, cache_hit: bool) -> None:
        visitor = hmac.new(self.secret, ip.encode(), hashlib.sha256).hexdigest()[:16]
        try:
            self.queue.put_nowait((code, visitor, int(cache_hit), time.time()))
        except asyncio.QueueFull:
            self.dropped += 1

    async def flush(self) -> None:
        batch = []
        while not self.queue.empty() and len(batch) < 500:
            batch.append(self.queue.get_nowait())
        if not batch:
            return
        try:
            await asyncio.to_thread(self.db.record_clicks, batch)
            self.processed += len(batch)
        except Exception:
            self.dropped += len(batch)
            log.exception("could not save %d clicks", len(batch))

    async def run(self, stop: asyncio.Event, interval: float = 0.2) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), interval)
            except asyncio.TimeoutError:
                pass
            await self.flush()
        while not self.queue.empty():
            await self.flush()


class TokenBucket:
    """Per-process limiter. See the distributed-rate-limiter project for a shared one."""

    def __init__(self, capacity: int, rate: float, max_keys: int = 10_000):
        self.capacity, self.rate, self.max_keys = capacity, rate, max_keys
        self._buckets: OrderedDict = OrderedDict()

    def _tokens(self, key: str, now: float) -> float:
        tokens, ts = self._buckets.get(key, (self.capacity, now))
        return min(self.capacity, tokens + (now - ts) * self.rate)

    def consume(self, key: str) -> tuple[bool, float]:
        """Returns (allowed, tokens left) or (False, seconds to wait)."""
        now = time.monotonic()
        tokens = self._tokens(key, now)
        allowed = tokens >= 1
        tokens -= allowed
        self._buckets[key] = (tokens, now)
        self._buckets.move_to_end(key)
        while len(self._buckets) > self.max_keys:
            self._buckets.popitem(last=False)
        return (True, round(tokens, 2)) if allowed else (False, (1 - tokens) / self.rate)

    def status(self, key: str) -> dict:
        return {"tokens": round(self._tokens(key, time.monotonic()), 2), "capacity": self.capacity}
