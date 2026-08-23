import asyncio
import hmac
import logging
import math
import secrets
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

import jwt
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import RedirectResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .cache import LRUCache, RedisCache
from .config import Settings
from .core import (CUSTOM_CODE, ClickRecorder, Resolver, TokenBucket, hash_password,
                   random_code, validate_url)
from .db import CodeTaken, Database

log = logging.getLogger("shortener.api")


class Credentials(BaseModel):
    user_id: str = Field(min_length=3, max_length=64, pattern=r"^[A-Za-z0-9_.-]+$")
    password: str = Field(min_length=8, max_length=128)


class ShortenReq(BaseModel):
    url: str
    custom_code: Optional[str] = None
    ttl_hours: int = Field(168, ge=1, le=24 * 365)


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def view(record: dict) -> dict:
    return {"short_code": record["code"], "short_url": f"/r/{record['code']}",
            "original_url": record["original_url"], "created_by": record["owner"],
            "expires_at": iso(record["expires_at"]), "click_count": record["click_count"]}


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    db = Database(settings.db_path)
    cache = (RedisCache(settings.redis_url, settings.key_prefix) if settings.redis_url
             else LRUCache(settings.cache_size))
    resolver = Resolver(db, cache, settings.cache_ttl)
    clicks = ClickRecorder(db, settings.secret_key)
    create_limit = TokenBucket(settings.rate_capacity, settings.rate_refill)
    login_limit = TokenBucket(settings.rate_capacity, settings.rate_refill)
    bearer = HTTPBearer(auto_error=False)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        db.init()
        stop = asyncio.Event()
        worker = asyncio.create_task(clicks.run(stop))
        yield
        stop.set()
        await worker
        await cache.close()

    app = FastAPI(title="URL Shortener", version="3.0.0", lifespan=lifespan)
    app.state.db, app.state.resolver, app.state.clicks = db, resolver, clicks

    def require_user(creds: HTTPAuthorizationCredentials = Depends(bearer)) -> str:
        if not creds:
            raise HTTPException(401, "authentication required")
        try:
            claims = jwt.decode(creds.credentials, settings.secret_key, algorithms=["HS256"],
                                options={"require": ["sub", "exp"]})
        except jwt.PyJWTError:
            raise HTTPException(401, "invalid or expired token")
        return claims["sub"]

    def client_ip(request: Request) -> str:
        return request.client.host if request.client else "unknown"

    def limited(bucket: TokenBucket, key: str) -> float:
        allowed, info = bucket.consume(key)
        if not allowed:
            raise HTTPException(429, "rate limit exceeded",
                                headers={"Retry-After": str(max(1, math.ceil(info)))})
        return info

    # ---- auth -----------------------------------------------------------------
    @app.post("/api/auth/register", status_code=201)
    def register(req: Credentials, request: Request):
        limited(login_limit, client_ip(request))
        salt = secrets.token_bytes(16)
        if not db.create_user(req.user_id, salt, hash_password(req.password, salt)):
            raise HTTPException(409, "user already exists")
        return {"user_id": req.user_id}

    @app.post("/api/auth/token")
    def token(req: Credentials, request: Request):
        limited(login_limit, client_ip(request))
        user = db.user(req.user_id)
        # Hash even for unknown users so response time does not reveal who exists.
        digest = hash_password(req.password, user["salt"] if user else b"\0" * 16)
        if not user or not hmac.compare_digest(digest, user["password_hash"]):
            raise HTTPException(401, "wrong user or password")
        now = int(time.time())
        access = jwt.encode({"sub": req.user_id, "iat": now,
                             "exp": now + settings.token_hours * 3600},
                            settings.secret_key, algorithm="HS256")
        return {"access_token": access, "token_type": "bearer",
                "expires_in": settings.token_hours * 3600, "user_id": req.user_id}

    # ---- write path -----------------------------------------------------------
    @app.post("/api/shorten")
    async def shorten(req: ShortenReq, user: str = Depends(require_user)):
        remaining = limited(create_limit, user)
        try:
            url = validate_url(req.url)
        except ValueError as exc:
            raise HTTPException(422, str(exc))
        if req.custom_code and not CUSTOM_CODE.fullmatch(req.custom_code):
            raise HTTPException(422, "custom_code must be 3-32 letters, digits, - or _")
        for _ in range(5):
            code = req.custom_code or random_code()
            try:
                record, reused = await asyncio.to_thread(
                    db.create_url, code, url, user, req.ttl_hours * 3600, not req.custom_code)
                break
            except CodeTaken:
                if req.custom_code:
                    raise HTTPException(409, "custom_code is already taken")
        else:
            raise HTTPException(503, "could not generate a free code, retry")
        if not reused:  # put (not fill): replaces a cached "not found" for this code
            await cache.put(record["code"], {"url": url, "expires_at": record["expires_at"]},
                            resolver.entry_ttl(record))
        return {**view(record), "idempotent": reused, "tokens_remaining": remaining}

    @app.delete("/api/urls/{code}", status_code=204)
    async def delete(code: str, user: str = Depends(require_user)):
        if not await asyncio.to_thread(db.delete, code, user):
            raise HTTPException(404, "not found")
        await cache.put(code, {"missing": 410}, settings.cache_ttl)  # tombstone
        return Response(status_code=204)

    # ---- read path ------------------------------------------------------------
    async def resolve_or_error(code: str) -> tuple[str, bool]:
        status, url, hit = await resolver.resolve(code)
        if status != 200:
            raise HTTPException(status, "Short URL not found" if status == 404
                                else "Short URL has expired or was deleted")
        return url, hit

    @app.get("/r/{code}")
    async def redirect(code: str, request: Request):
        url, hit = await resolve_or_error(code)
        clicks.record(code, client_ip(request), hit)
        # 302, not 301: browsers cache a 301 and later clicks would never reach us.
        return RedirectResponse(url, status_code=302,
                                headers={"X-Cache": "HIT" if hit else "MISS"})

    @app.get("/api/resolve/{code}")
    async def resolve(code: str):
        """Same lookup as the redirect, as JSON, without counting a click."""
        url, hit = await resolve_or_error(code)
        return {"redirect_to": url, "cache_hit": hit,
                "single_flight_deduped": resolver.flight.deduped_requests}

    # ---- owner views ------------------------------------------------------------
    def owned(code: str, user: str) -> dict:
        record = db.get(code)
        if not record or record["owner"] != user or record["deleted_at"]:
            raise HTTPException(404, "not found")  # do not reveal others' codes
        return record

    @app.get("/api/analytics/{code}")
    def analytics(code: str, user: str = Depends(require_user)):
        record = owned(code, user)
        return {**db.analytics(code), "url_info": view(record),
                "note": "recorded asynchronously; recent clicks may lag"}

    @app.get("/api/urls")
    def list_urls(user: str = Depends(require_user)):
        urls = [view(r) for r in db.list_for(user)]
        return {"urls": urls, "total": len(urls)}

    @app.get("/api/rate-limit/status")
    def rate_status(user: str = Depends(require_user)):
        return create_limit.status(user)

    # ---- operations -------------------------------------------------------------
    @app.get("/api/cache/stats")
    def cache_stats():
        total = resolver.hits + resolver.misses
        return {"backend": cache.name, "hits": resolver.hits, "misses": resolver.misses,
                "hit_rate_pct": round(resolver.hits / total * 100, 1) if total else 0.0,
                "single_flight_deduped": resolver.flight.deduped_requests,
                "queue_processed": clicks.processed, "queue_dropped": clicks.dropped,
                "total_urls": db.count()}

    @app.get("/api/health")
    def health():
        return {"status": "ok", "project": "URL Shortener"}

    @app.get("/api/ready")
    def ready():
        try:
            db.count()
        except Exception:
            raise HTTPException(503, "database unavailable")
        return {"status": "ready"}

    app.mount("/", StaticFiles(directory="static", html=True), name="static")
    return app
