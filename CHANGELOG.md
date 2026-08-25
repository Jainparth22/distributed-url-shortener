# Changelog

## 3.0.0

### Fixed
- A custom code for an already shortened URL was reported saved but dropped; the next shorten of that URL returned 500.
- A taken custom code was silently replaced with a random one.
- Expired links could be served for up to an hour after a cache refill.
- `/r/{code}` returned JSON instead of redirecting.
- A cancelled SingleFlight leader could leave other requests waiting.
- Dashboard showed `undefined` for codes and rendered URLs as raw HTML.

### Changed (why)
- Token issue now needs a password: any caller could previously get a token for any user.
- Same-URL reuse is per user, so one user never receives another's link.
- `/api/urls` and analytics are owner only; they were public and included IP addresses.
- JSON lookup moved to `/api/resolve/{code}`.
- `python-jose` replaced by `PyJWT`; `aiosqlite` by the standard `sqlite3` in threads.
- Default database file is `shortener.db`; the old `urls.db` schema is not migrated.

### Added
- URL validation, deletion, durable click records, optional Redis cache, negative caching, tests, CI, compose file.
