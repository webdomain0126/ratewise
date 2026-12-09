# ratewise

A polite rate limiter for HTTP clients in Rust. Each host gets its own token bucket, and when the bucket is empty, `acquire` **waits** instead of failing.

> Status: early (v0.1, milestone 2 of 5). Today: a per-host rate limiter and an HTTP client with a per-host concurrency limit. `Retry-After` support and adaptive speed are on the way (see Roadmap).

## How it works

Think of a bucket of tokens for each host:

- every request spends **1 token**
- tokens refill at a steady rate (`per_second`)
- the bucket holds at most `burst` tokens
- when it is empty, the next request waits until a token refills

So after a quiet period, up to `burst` requests go through at once; after that, requests are spaced out at `per_second`, in the order they asked. Each host has its own bucket, so a busy `api.github.com` never slows down `api.stripe.com`.

## Example: the client

```rust
#[tokio::main]
async fn main() -> Result<(), ratewise::Error> {
    // Per host: at most 4 requests at the same time, at most 10 new ones per
    // second (burst 20). These are the defaults.
    let client = ratewise::Client::new();

    let response = client.get("https://api.github.com/users/webdomain0126").await?;
    println!("{} {}", response.status(), response.text());
    Ok(())
}
```

Custom limits:

```rust
use ratewise::{Client, Limits};

let client = Client::builder()
    .limits(Limits::new(5.0, 10).unwrap()) // 5 per second, burst 10
    .concurrency(2)                         // 2 at the same time
    .build()?;
```

For POST, headers or a body, start with `client.request(method, url)?`, finish it with reqwest's builder, and send it with `client.execute(request)`.

**Rate vs concurrency.** The rate limit decides how many requests may *start* each second. The concurrency limit decides how many may be *running* at the same moment, which matters when a host answers slowly: without it, requests pile up on a struggling server.

## Example: just the limiter

```rust
use std::sync::Arc;
use ratewise::{Limits, RateLimiter};

let limiter = Arc::new(RateLimiter::new(Limits::new(10.0, 20).unwrap()));
limiter.acquire("api.github.com").await; // waits if the bucket is empty
// ... send the request with any HTTP library ...
```

Share one `Client` or `RateLimiter` (in an `Arc`) between every task that calls the same hosts, so they share the same budget.

## Design notes

- **Token bucket, not a fixed window.** A fixed "N per second" window can let up to 2N through around the edge of a second; a token bucket keeps the rate smooth while still allowing a burst.
- **Reservations.** `acquire` takes its token immediately and sleeps only for the time until that token refills, so waiting callers are served in order with one sleep each and no polling.
- **Slot first, then token.** The client waits for a free slot before taking a rate-limit token, so queued requests do not use up tokens while they wait.
- **Hosts include the port.** `example.com:8080` and `example.com` are limited separately, like two servers.
- **Tested two ways.** The limiter is tested with Tokio's paused clock (exact and instant); the client is tested against small local HTTP servers.

## Roadmap

- [x] **M1** Per-host token bucket rate limiter
- [x] **M2** HTTP client on top of `reqwest`, with a per-host concurrency limit
- [ ] **M3** `429`/`503` handling: honour `Retry-After`, retry with backoff and jitter
- [ ] **M4** Adaptive rate (AIMD): speed up slowly while requests succeed, slow down after a `429`
- [ ] **M5** `tracing` logs, examples, docs, release

## Limitations (today)

- One set of limits for all hosts; per-host limits are planned.
- The client reads the whole response body before freeing the slot, so it is not meant for streaming very large downloads.
- If an `acquire` future is dropped while waiting, its reserved token is not returned.
- Buckets for hosts you no longer call are kept in memory.

## License

MIT
