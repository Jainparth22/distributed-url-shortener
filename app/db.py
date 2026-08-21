"""SQLite: the single source of truth. Methods are blocking; call them in a thread."""
import sqlite3
import time
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    user_id       TEXT PRIMARY KEY,
    salt          BLOB NOT NULL,
    password_hash BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS urls (
    code         TEXT PRIMARY KEY,           -- uniqueness is enforced here
    original_url TEXT NOT NULL,
    owner        TEXT NOT NULL,
    created_at   REAL NOT NULL,
    expires_at   REAL NOT NULL,
    deleted_at   REAL,                       -- soft delete: codes are never reused
    click_count  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_urls_owner_url ON urls(owner, original_url);
CREATE INDEX IF NOT EXISTS idx_urls_owner_created ON urls(owner, created_at DESC);
CREATE TABLE IF NOT EXISTS clicks (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    code      TEXT NOT NULL,
    visitor   TEXT NOT NULL,                 -- keyed hash of the IP, not the IP
    cache_hit INTEGER NOT NULL,
    ts        REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_clicks_code_ts ON clicks(code, ts);
"""


class CodeTaken(Exception):
    pass


class Database:
    def __init__(self, path: str):
        self.path = path

    @contextmanager
    def _conn(self, write: bool = False):
        conn = sqlite3.connect(self.path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            yield conn
            if write:
                conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def init(self) -> None:
        with self._conn() as conn:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA)

    def create_user(self, user_id: str, salt: bytes, password_hash: bytes) -> bool:
        with self._conn(write=True) as conn:
            return conn.execute("INSERT OR IGNORE INTO users VALUES (?, ?, ?)",
                                (user_id, salt, password_hash)).rowcount == 1

    def user(self, user_id: str):
        with self._conn() as conn:
            return conn.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()

    def create_url(self, code: str, url: str, owner: str, ttl: float,
                   reuse: bool) -> tuple[dict, bool]:
        """Returns (record, reused). The check and the insert share one transaction,
        so two identical requests cannot both insert."""
        now = time.time()
        with self._conn(write=True) as conn:
            if reuse:
                row = conn.execute(
                    "SELECT * FROM urls WHERE owner=? AND original_url=? AND deleted_at IS NULL "
                    "AND expires_at > ?", (owner, url, now)).fetchone()
                if row:
                    return dict(row), True
            try:
                conn.execute("INSERT INTO urls (code, original_url, owner, created_at, "
                             "expires_at) VALUES (?, ?, ?, ?, ?)",
                             (code, url, owner, now, now + ttl))
            except sqlite3.IntegrityError as exc:
                raise CodeTaken(code) from exc
            return dict(conn.execute("SELECT * FROM urls WHERE code=?", (code,)).fetchone()), False

    def get(self, code: str) -> dict | None:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM urls WHERE code=?", (code,)).fetchone()
            return dict(row) if row else None

    def delete(self, code: str, owner: str) -> bool:
        with self._conn(write=True) as conn:
            return conn.execute(
                "UPDATE urls SET deleted_at=? WHERE code=? AND owner=? AND deleted_at IS NULL",
                (time.time(), code, owner)).rowcount == 1

    def list_for(self, owner: str, limit: int = 50) -> list[dict]:
        with self._conn() as conn:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM urls WHERE owner=? AND deleted_at IS NULL "
                "ORDER BY created_at DESC LIMIT ?", (owner, limit))]

    def count(self) -> int:
        with self._conn() as conn:
            return conn.execute("SELECT COUNT(*) FROM urls WHERE deleted_at IS NULL").fetchone()[0]

    def record_clicks(self, events: list[tuple]) -> None:
        """events: (code, visitor, cache_hit, ts). One transaction per batch."""
        with self._conn(write=True) as conn:
            conn.executemany(
                "INSERT INTO clicks (code, visitor, cache_hit, ts) VALUES (?, ?, ?, ?)", events)
            conn.executemany("UPDATE urls SET click_count = click_count + 1 WHERE code=?",
                             [(e[0],) for e in events])

    def analytics(self, code: str) -> dict:
        with self._conn() as conn:
            totals = conn.execute(
                "SELECT COUNT(*) AS total_clicks, COUNT(DISTINCT visitor) AS unique_visitors, "
                "COALESCE(SUM(cache_hit), 0) AS cache_hits FROM clicks WHERE code=?",
                (code,)).fetchone()
            hourly = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H', ts, 'unixepoch') AS hour, COUNT(*) AS n "
                "FROM clicks WHERE code=? GROUP BY hour ORDER BY hour DESC LIMIT 48",
                (code,)).fetchall()
            return {**dict(totals), "hourly": {r["hour"]: r["n"] for r in hourly}}
