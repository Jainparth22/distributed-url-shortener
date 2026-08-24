"""Redis cache tests need TEST_REDIS_URL (default redis://127.0.0.1:6379/15)."""
import asyncio
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import redis
from fastapi.testclient import TestClient

from app.api import create_app
from app.cache import LRUCache, RedisCache
from app.config import Settings
from app.core import ClickRecorder, Resolver, SingleFlight, base62_encode, random_code
from app.db import Database

REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://127.0.0.1:6379/15")


def redis_available():
    try:
        return redis.from_url(REDIS_URL, socket_connect_timeout=0.5).ping()
    except Exception:
        return False


needs_redis = pytest.mark.skipif(not redis_available(), reason="no Redis at " + REDIS_URL)


def settings(tmp_path, **kw):
    base = dict(db_path=str(tmp_path / "s.db"), secret_key="k" * 32, redis_url="",
                rate_capacity=1000, rate_refill=1000)
    return Settings(**{**base, **kw})


@pytest.fixture
def app(tmp_path):
    return create_app(settings(tmp_path))


@pytest.fixture
def client(app):
    with TestClient(app, follow_redirects=False) as c:
        yield c


def login(client, user="alice"):
    creds = {"user_id": user, "password": "correct-horse"}
    client.post("/api/auth/register", json=creds)
    return {"Authorization": "Bearer " + client.post("/api/auth/token", json=creds).json()["access_token"]}


def shorten(client, headers, url="https://example.com/a", **kw):
    return client.post("/api/shorten", json={"url": url, **kw}, headers=headers)


# ---- codes and validation -------------------------------------------------------
def test_base62_and_random_codes():
    assert base62_encode(0) == "a" and base62_encode(61) == "9" and base62_encode(62) == "ba"
    codes = {random_code() for _ in range(2000)}
    assert len(codes) == 2000 and all(len(c) == 7 and c.isalnum() for c in codes)


@pytest.mark.parametrize("url", ["javascript:alert(1)", "data:text/html,x", "ftp://a.com",
                                 "/relative", "http://", "https://u:p@a.com",
                                 "https://a.com/ x", "https://a.com/\r\nSet-Cookie:x"])
def test_unsafe_urls_rejected(client, url):
    assert shorten(client, login(client), url).status_code == 422


# ---- create and redirect --------------------------------------------------------
def test_redirect_is_a_real_302(client):
    code = shorten(client, login(client)).json()["short_code"]
    res = client.get(f"/r/{code}")
    assert res.status_code == 302 and res.headers["location"] == "https://example.com/a"
    assert res.headers["x-cache"] == "HIT"


def test_same_user_same_url_is_idempotent_but_users_are_separate(client):
    alice, bob = login(client), login(client, "bob")
    first = shorten(client, alice).json()
    assert shorten(client, alice).json()["short_code"] == first["short_code"]
    assert shorten(client, bob).json()["short_code"] != first["short_code"]


def test_concurrent_identical_creates_make_one_link(app, client):
    headers = login(client)
    with ThreadPoolExecutor(16) as pool:
        codes = {r.json()["short_code"] for r in
                 pool.map(lambda _: shorten(client, headers), range(32))}
    assert len(codes) == 1


def test_custom_code_for_existing_url_is_saved(app, client):
    headers = login(client)
    shorten(client, headers)
    assert shorten(client, headers, custom_code="mine123").status_code == 200
    app.state.resolver.cache._data.clear()
    assert client.get("/r/mine123").status_code == 302
    assert shorten(client, headers).status_code == 200


def test_taken_custom_code_is_409(client):
    headers = login(client)
    shorten(client, headers, custom_code="taken")
    assert shorten(client, headers, "https://b.com", custom_code="taken").status_code == 409


def test_generated_code_collision_is_retried(client, monkeypatch):
    codes = iter(["dupdupd", "dupdupd", "freshaa"])
    monkeypatch.setattr("app.api.random_code", lambda: next(codes))
    headers = login(client)
    assert shorten(client, headers, "https://a.com").json()["short_code"] == "dupdupd"
    assert shorten(client, headers, "https://b.com").json()["short_code"] == "freshaa"


def test_links_survive_restart(tmp_path):
    cfg = settings(tmp_path)
    with TestClient(create_app(cfg)) as c:
        code = shorten(c, login(c)).json()["short_code"]
    with TestClient(create_app(cfg), follow_redirects=False) as c:
        res = c.get(f"/r/{code}")
        assert res.status_code == 302 and res.headers["x-cache"] == "MISS"


# ---- expiry and deletion ----------------------------------------------------------
def expire(app, code):
    with app.state.db._conn(write=True) as conn:
        conn.execute("UPDATE urls SET expires_at=? WHERE code=?", (time.time() - 1, code))


def test_expired_link_is_410_even_when_cached(app, client):
    headers = login(client)
    code = shorten(client, headers).json()["short_code"]
    expire(app, code)
    app.state.resolver.cache._data.clear()
    assert client.get(f"/r/{code}").status_code == 410
    assert client.get(f"/r/{code}").status_code == 410

    other = shorten(client, headers, "https://b.com").json()["short_code"]
    app.state.resolver.cache._data[other][0]["expires_at"] = time.time() - 1
    assert client.get(f"/r/{other}").status_code == 410


def test_delete_is_owner_only_and_code_is_not_reused(client):
    alice, bob = login(client), login(client, "bob")
    shorten(client, alice, custom_code="gone")
    assert client.delete("/api/urls/gone", headers=bob).status_code == 404
    assert client.delete("/api/urls/gone", headers=alice).status_code == 204
    assert client.get("/r/gone").status_code == 410
    assert shorten(client, bob, "https://evil.example", custom_code="gone").status_code == 409


def test_slow_fill_cannot_undo_a_delete():
    async def scenario():
        cache = LRUCache()
        await cache.put("c", {"missing": 410}, 60)           # delete happened
        await cache.fill("c", {"url": "u", "expires_at": 9e9}, 60)  # stale read lands late
        assert await cache.get("c") == {"missing": 410}
    asyncio.run(scenario())


def test_not_found_is_cached_then_replaced_on_create(client):
    assert client.get("/r/later").status_code == 404
    shorten(client, login(client), custom_code="later")
    assert client.get("/r/later").status_code == 302


# ---- auth and privacy ---------------------------------------------------------------
def test_auth_is_required_and_passwords_checked(client):
    assert client.post("/api/shorten", json={"url": "https://a.com"}).status_code == 401
    assert client.get("/api/urls").status_code == 401
    login(client)
    bad = {"user_id": "alice", "password": "wrong-password"}
    assert client.post("/api/auth/token", json=bad).status_code == 401
    assert client.post("/api/auth/register", json=bad).status_code == 409
    assert client.get("/api/urls", headers={"Authorization": "Bearer junk"}).status_code == 401


def test_analytics_and_listing_are_private(app, client):
    alice, bob = login(client), login(client, "bob")
    code = shorten(client, alice).json()["short_code"]
    assert client.get(f"/api/analytics/{code}", headers=bob).status_code == 404
    assert client.get("/api/urls", headers=bob).json()["urls"] == []
    for _ in range(3):
        client.get(f"/r/{code}")
    deadline = time.time() + 5
    while time.time() < deadline and app.state.clicks.processed < 3:
        time.sleep(0.05)
    stats = client.get(f"/api/analytics/{code}", headers=alice).json()
    assert stats["total_clicks"] == 3 and stats["unique_visitors"] == 1
    assert stats["url_info"]["click_count"] == 3


def test_create_rate_limit(tmp_path):
    with TestClient(create_app(settings(tmp_path, rate_capacity=3, rate_refill=0.01))) as c:
        headers = login(c)
        codes = [shorten(c, headers, f"https://a.com/{i}").status_code for i in range(5)]
        assert codes == [200, 200, 200, 429, 429]


# ---- SingleFlight and click queue -----------------------------------------------------
def test_many_misses_cause_one_database_read(tmp_path):
    db = Database(str(tmp_path / "f.db"))
    db.init()
    db.create_url("abc", "https://a.com", "u", 60, False)
    reads, real = [], db.get

    def slow_get(code):
        reads.append(1)
        time.sleep(0.2)
        return real(code)

    db.get = slow_get
    resolver = Resolver(db, LRUCache(), 60)

    async def scenario():
        return await asyncio.gather(*[resolver.resolve("abc") for _ in range(100)])

    results = asyncio.run(scenario())
    assert len(reads) == 1 and {r[0] for r in results} == {200}
    assert resolver.flight.deduped_requests == 99


def test_single_flight_survives_leader_cancel_and_shares_errors():
    async def scenario():
        flight, gate = SingleFlight(), asyncio.Event()

        async def work():
            await gate.wait()
            return 42

        leader = asyncio.create_task(flight.do("k", work))
        await asyncio.sleep(0)
        follower = asyncio.create_task(flight.do("k", work))
        await asyncio.sleep(0)
        leader.cancel()
        gate.set()
        assert await asyncio.wait_for(follower, 1) == 42

        async def boom():
            await asyncio.sleep(0.01)
            raise RuntimeError("db down")

        results = await asyncio.gather(flight.do("e", boom), flight.do("e", boom),
                                       return_exceptions=True)
        assert all(isinstance(r, RuntimeError) for r in results)

    asyncio.run(scenario())


def test_click_queue_is_bounded_and_flushes_on_stop(tmp_path):
    db = Database(str(tmp_path / "q.db"))
    db.init()

    async def scenario():
        clicks = ClickRecorder(db, "s", max_queued=5)
        for _ in range(8):
            clicks.record("c", "1.2.3.4", True)
        stop = asyncio.Event()
        stop.set()
        await clicks.run(stop)
        return clicks.processed, clicks.dropped

    assert asyncio.run(scenario()) == (5, 3)
    assert db.analytics("c")["total_clicks"] == 5


def test_database_failure_is_503_on_readiness_but_cache_still_serves(app, client):
    code = shorten(client, login(client)).json()["short_code"]

    def down(*_):
        raise OSError("disk gone")

    app.state.db.get = app.state.db.count = down
    assert client.get(f"/r/{code}").status_code == 302
    assert client.get("/api/ready").status_code == 503


# ---- Redis ----------------------------------------------------------------------------
@needs_redis
def test_two_instances_share_cache_and_see_deletes(tmp_path):
    cfg = settings(tmp_path, redis_url=REDIS_URL, key_prefix="t" + uuid.uuid4().hex)
    with TestClient(create_app(cfg), follow_redirects=False) as a, \
         TestClient(create_app(cfg), follow_redirects=False) as b:
        headers = login(a)
        code = shorten(a, headers).json()["short_code"]
        assert b.get(f"/r/{code}").headers["x-cache"] == "HIT"
        a.delete(f"/api/urls/{code}", headers=headers)
        assert b.get(f"/r/{code}").status_code == 410


def test_redis_outage_falls_back_to_database(tmp_path):
    cfg = settings(tmp_path, redis_url="redis://127.0.0.1:1/0")
    with TestClient(create_app(cfg), follow_redirects=False) as c:
        code = shorten(c, login(c)).json()["short_code"]
        res = c.get(f"/r/{code}")
        assert res.status_code == 302 and res.headers["x-cache"] == "MISS"


@needs_redis
def test_redis_fill_does_not_overwrite():
    async def scenario():
        cache = RedisCache(REDIS_URL, "t" + uuid.uuid4().hex, timeout=5)
        await cache.put("c", {"missing": 410}, 60)
        await cache.fill("c", {"url": "u"}, 60)
        assert await cache.get("c") == {"missing": 410}
        await cache.close()
    asyncio.run(scenario())
