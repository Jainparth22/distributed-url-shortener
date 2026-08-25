# URL Shortener

A URL shortener built to show a correct read-heavy design: cache-aside reads, request coalescing, constraint-based code uniqueness and writes kept off the redirect path. FastAPI, SQLite, optional Redis cache.

## Design

```mermaid
flowchart LR
    C[Client] -->|GET /r/code| A[API]
    A --> K{cache}
    K -->|hit| R[302 redirect]
    K -->|miss| S[SingleFlight] --> D[(SQLite)]
    D --> F[fill cache] --> R
    R -.-> Q[click queue] -.->|batched| D
```

- **Codes:** 7 random Base62 characters. The primary key enforces uniqueness; a clash is retried. Custom codes get 409 if taken.
- **Cache:** LRU with TTL in memory, or Redis when `REDIS_URL` is set. Unknown codes are cached for 30 s. Redis errors fall back to the database.
- **Deletes:** a tombstone is written; cache fills never overwrite, so a slow read cannot bring a deleted link back.
- **Expiry:** checked on every request, including cache hits.
- **Redirect:** 302, so browsers do not cache it and clicks are counted.
- **Analytics:** bounded queue, batched inserts; visitor IPs stored only as keyed hashes.
- **Auth:** scrypt password hashes, JWT; listing, analytics and delete are owner only.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --port 8001
SECRET_KEY=<long random value> docker compose up --build   # with Redis
```

Dashboard: http://localhost:8001. Settings: [.env.example](.env.example).

## API

| Method | Path | Auth | Result |
|---|---|---|---|
| POST | `/api/auth/register`, `/api/auth/token` | no | account, JWT |
| POST | `/api/shorten` | yes | link; 409 code taken, 422 bad URL, 429 limited |
| GET | `/r/{code}` | no | 302, 404 unknown, 410 expired or deleted |
| GET | `/api/resolve/{code}` | no | same lookup as JSON, no click counted |
| GET | `/api/urls`, `/api/analytics/{code}` | owner | list, click statistics |
| DELETE | `/api/urls/{code}` | owner | 204 |
| GET | `/api/cache/stats`, `/api/health`, `/api/ready` | no | operations |

## Tests

```bash
pip install -r requirements-dev.txt
TEST_REDIS_URL=redis://127.0.0.1:6379/15 pytest -q -rs
```

30 tests: collisions, concurrent identical creates, expiry and delete behaviour, unsafe URLs, auth and privacy, 100 concurrent misses causing one database read, cancellation and error sharing in SingleFlight, queue overflow, database and Redis failure, and two instances sharing a Redis cache.

## Limitations

- SQLite keeps writes on one machine. Multiple instances would need PostgreSQL or similar.
- With the in-memory cache and several processes, a delete reaches only one process's cache until the TTL ends. Use Redis then.
- If Redis is down at the moment of a delete, the old entry can be served until its TTL ends.
- SingleFlight and the rate limiter are per process.
- Queued clicks are lost if the process is killed.
- Redirects can point anywhere on the web; there is no malware or phishing screening.
- No load test has been run.
