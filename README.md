# ratewise

A polite rate limiter for HTTP clients in Rust. Each host gets its own token bucket, and when the bucket is empty, `acquire` **waits** instead of failing.

> Status: early (v0.1, milestone 1 of 5). Today it is the rate limiter itself; an HTTP client with `Retry-After` support and adaptive speed is on the way (see Roadmap).

## How it works

Think of a bucket of tokens for each host:

- every request spends **1 token**
- tokens refill at a steady rate (`per_second`)
- the bucket holds at most `burst` tokens
- when it is empty, the next request waits until a token refills

So after a quiet period, up to `burst` requests go through at once; after that, requests are spaced out at `per_second`, in the order they asked. Each host has its own bucket, so a busy `api.github.com` never slows down `api.stripe.com`.

## Example

```rust
use std::sync::Arc;
use ratewise::{Limits, RateLimiter};

#[tokio::main]
async fn main() {
    // 10 requests per second per host, up to 20 at once (these are the defaults).
    let limiter = Arc::new(RateLimiter::new(Limits::new(10.0, 20).unwrap()));

    for page in 1..=50 {
        let limiter = limiter.clone();
        tokio::spawn(async move {
            limiter.acquire("api.github.com").await;
            // send request for `page` here
            let _ = page;
        });
    }
}
```

Share one `RateLimiter` (in an `Arc`) between every task that calls the same hosts, so they share the same budget.

## Design notes

- **Token bucket, not a fixed window.** A fixed "N per second" window can let up to 2N through around the edge of a second; a token bucket keeps the rate smooth while still allowing a burst.
- **Reservations.** `acquire` takes its token immediately and sleeps only for the time until that token refills, so waiting callers are served in order with one sleep each and no polling.
- **Tested with paused time.** Tests use Tokio's paused clock, so timing assertions are exact and run instantly.

## Roadmap

- [x] **M1** Per-host token bucket rate limiter
- [ ] **M2** HTTP client on top of `reqwest`, with a per-host concurrency limit
- [ ] **M3** `429`/`503` handling: honour `Retry-After`, retry with backoff and jitter
- [ ] **M4** Adaptive rate (AIMD): speed up slowly while requests succeed, slow down after a `429`
- [ ] **M5** `tracing` logs, examples, docs, release

## Limitations (today)

- One set of limits for all hosts; per-host limits are planned.
- If an `acquire` future is dropped while waiting, its reserved token is not returned.
- Buckets for hosts you no longer call are kept in memory.

## License

MIT
