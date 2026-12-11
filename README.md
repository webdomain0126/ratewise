# ratewise

A polite rate limiter for HTTP clients in Rust. Each host gets its own token bucket, and when the bucket is empty, `acquire` **waits** instead of failing.

> Status: **v0.1.0 is released** and published on [crates.io](https://crates.io/crates/ratewise). Install: `cargo add ratewise`. It is a per-host rate limiter, and an HTTP client with a per-host concurrency limit that retries `429`/`503` politely and can adapt its speed. Docs: [docs.rs/ratewise](https://docs.rs/ratewise).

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

## When the host says "slow down"

If a host answers `429 Too Many Requests` or `503 Service Unavailable`, the client:

1. reads `Retry-After` (seconds like `120`, or a date) to know how long to wait;
2. if there is no `Retry-After`, waits a random time with exponential backoff (up to 0.5 s, then 1 s, 2 s, ... capped at 30 s). The randomness ("jitter") stops many clients from all coming back at the same moment;
3. **pauses the whole host**, so your other requests to it wait too, instead of hitting it again right away;
4. retries, at most 3 times. If it still fails, you get the last `429`/`503` back as a normal response.

If `Retry-After` asks for more than 60 seconds, the client does not wait: it returns the response so you can decide. Other errors (`500`, `404`, ...) are never retried. You can change the defaults:

```rust
use std::time::Duration;

let client = ratewise::Client::builder()
    .max_retries(5)                           // default 3; 0 turns retries off
    .max_wait(Duration::from_secs(120))       // default 60 s
    .backoff_base(Duration::from_millis(250)) // default 500 ms
    .build()?;
```

## Adaptive speed (optional)

Don't know the right limit for a host? Turn on adaptive mode and ratewise finds it by itself, with **AIMD** ("add slowly, cut fast", the idea TCP uses to avoid traffic jams):

```rust
let client = ratewise::Client::builder()
    .limits(ratewise::Limits::new(10.0, 20).unwrap())
    .adaptive(true)
    .build()?;
```

With a limit of 10 per second:

- a `429`/`503` **halves** the host's speed: 10 → 5 → 2.5 ...
- every **10 OK answers** raise it by one step (a tenth of the limit): 5 → 6 → 7 ...
- it never goes **above** your limit (10) or **below** a tenth of it (1), so it stays polite and never stops;
- many `429`s arriving together count as **one** "slow down" (the speed is cut at most once per second);
- server errors like `500` count neither way.

Each host adapts on its own. `client.current_rate(url)` shows a host's speed right now. Adaptive mode is off by default: without it, the speed is always exactly your limit.

For POST, headers or a body, start with `client.request(method, url)?`, finish it with reqwest's builder, and send it with `client.execute(request)`.

**Who is calling?** Requests say `User-Agent: ratewise/0.1.0`, because polite clients say who they are (and APIs like GitHub refuse requests without it). If you bring your own `reqwest::Client` with `.http_client(...)`, set your own `User-Agent` on it.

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
- **A 429 pauses the host, not just one request.** The server is telling *us* to slow down, so every task using the same `Client` waits; the pause is a deadline in the host's bucket, and a shorter pause never cuts a longer one.
- **Only safe-to-copy requests are retried.** A request with a streaming body cannot be sent twice, so it is sent once and its answer returned as is.
- **Hosts include the port.** `example.com:8080` and `example.com` are limited separately, like two servers.
- **Tested two ways.** The limiter is tested with Tokio's paused clock (exact and instant); the client is tested against small local HTTP servers.

## Roadmap

- [x] **M1** Per-host token bucket rate limiter
- [x] **M2** HTTP client on top of `reqwest`, with a per-host concurrency limit
- [x] **M3** `429`/`503` handling: honour `Retry-After`, retry with backoff and jitter
- [x] **M4** Adaptive rate (AIMD): speed up slowly while requests succeed, slow down after a `429`
- [x] **M5** `tracing` logs, examples, docs, release (v0.1.0)
- [ ] **Later (v0.2)** Read `X-RateLimit-Remaining`-style headers to slow down *before* a `429`

## Limitations (today)

- One set of limits for all hosts; per-host limits are planned.
- The client reads the whole response body before freeing the slot, so it is not meant for streaming very large downloads.
- Retries resend the request as is, so be careful retrying non-idempotent requests (like a payment `POST`) against hosts that may have handled them before answering `503`.
- If an `acquire` future is dropped while waiting, its reserved token is not returned.
- Buckets for hosts you no longer call are kept in memory.

## License

MIT
