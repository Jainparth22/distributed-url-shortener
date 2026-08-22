"""Cache-aside entries, in process memory (LRU + TTL) or in Redis (shared).

An entry is either {"url", "expires_at"} or {"missing": status} (negative cache).

Two kinds of write:
  fill()   used after a database read; never overwrites an existing entry
  put()    used after create or delete; always wins
So a slow read that started before a delete cannot resurrect the deleted link.
"""
import json
import logging
import time
from collections import OrderedDict

import redis.asyncio as aioredis
from redis.exceptions import RedisError

log = logging.getLogger("shortener.cache")


class LRUCache:
    name = "memory"

    def __init__(self, capacity: int = 500, clock=time.monotonic):
        self.capacity, self.clock = capacity, clock
        self._data: OrderedDict = OrderedDict()

    async def get(self, key: str):
        item = self._data.get(key)
        if item is None:
            return None
        value, deadline = item
        if self.clock() >= deadline:
            del self._data[key]
            return None
        self._data.move_to_end(key)
        return value

    async def put(self, key: str, value: dict, ttl: float) -> None:
        self._data[key] = (value, self.clock() + ttl)
        self._data.move_to_end(key)
        while len(self._data) > self.capacity:
            self._data.popitem(last=False)

    async def fill(self, key: str, value: dict, ttl: float) -> None:
        if await self.get(key) is None:
            await self.put(key, value, ttl)

    async def close(self) -> None:
        self._data.clear()


class RedisCache:
    """A cache is optional by nature: any Redis error is treated as a miss."""
    name = "redis"

    def __init__(self, url: str, prefix: str = "short", timeout: float = 0.5):
        self.client = aioredis.from_url(url, decode_responses=True, socket_timeout=timeout,
                                        socket_connect_timeout=timeout)
        self.prefix = prefix
        self.errors = 0

    async def _call(self, operation, default=None):
        try:
            return await operation
        except (RedisError, OSError) as exc:
            self.errors += 1
            log.warning("cache unavailable: %s", exc)
            return default

    async def get(self, key: str):
        raw = await self._call(self.client.get(f"{self.prefix}:{key}"))
        return json.loads(raw) if raw else None

    async def put(self, key: str, value: dict, ttl: float) -> None:
        await self._call(self.client.set(f"{self.prefix}:{key}", json.dumps(value),
                                         px=max(1, int(ttl * 1000))))

    async def fill(self, key: str, value: dict, ttl: float) -> None:
        await self._call(self.client.set(f"{self.prefix}:{key}", json.dumps(value),
                                         px=max(1, int(ttl * 1000)), nx=True))

    async def close(self) -> None:
        await self.client.aclose()
