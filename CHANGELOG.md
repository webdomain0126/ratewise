# Changelog

All notable changes to ratewise are listed here.

## [0.1.0] - 2026-12-10

First release.

### Added

- `RateLimiter`: a token bucket per host (`host:port`). `acquire` waits for a
  token instead of failing. Defaults: 10 per second, burst 20.
- `Client`: an HTTP client on top of `reqwest` that waits for a free slot
  (at most 4 requests at once per host by default) and a rate-limit token.
- Retries for `429 Too Many Requests` and `503 Service Unavailable`: honours
  `Retry-After` (seconds or date), otherwise exponential backoff with full
  jitter. A "slow down" pauses the whole host. At most 3 retries, and no
  waits longer than 60 seconds.
- Adaptive speed (AIMD), off by default: halves a host's speed after a
  `429`/`503`, raises it a step after every 10 OK answers, and stays between
  a tenth of the limit and the limit.
- A default `User-Agent: ratewise/0.1.0` header (only when ratewise makes
  the HTTP client itself).
- `tracing` logs for waits, retries and speed changes.
- Examples: `basic` and `adaptive`.
