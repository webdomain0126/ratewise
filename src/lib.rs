//! # ratewise
//!
//! A polite rate limiter for HTTP clients. Each host gets its own
//! [token bucket](https://en.wikipedia.org/wiki/Token_bucket): requests spend
//! one token each, tokens refill at a steady rate, and the bucket holds at most
//! `burst` tokens. When the bucket is empty, [`RateLimiter::acquire`] **waits**
//! until a token is ready instead of failing.
//!
//! Most people use [`Client`], which does the waiting for you: it allows at
//! most `concurrency` requests at the same time per host (default 4), and at
//! most `per_second` new requests per host (default 10, burst 20).
//!
//! ```no_run
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), ratewise::Error> {
//! let client = ratewise::Client::new();
//! let response = client.get("https://api.github.com/users/webdomain0126").await?;
//! println!("{} {}", response.status(), response.text());
//! # Ok(()) }
//! ```
//!
//! The client also handles "slow down" answers: on `429`/`503` it honours
//! `Retry-After` (or backs off with jitter), pauses the host for everyone,
//! and retries up to 3 times. With [`ClientBuilder::adaptive`] it also finds
//! a good speed by itself (AIMD: add slowly, cut fast).
//!
//! # Logs
//!
//! ratewise writes [`tracing`](https://docs.rs/tracing) events (waits,
//! retries, speed changes). They cost nothing unless your program installs a
//! subscriber, for example `tracing-subscriber` with
//! `RUST_LOG=ratewise=debug`.
//!
//! The limiter can also be used on its own:
//!
//! ```
//! use ratewise::{Limits, RateLimiter};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! // 10 requests per second per host, up to 20 at once after a quiet period.
//! let limiter = RateLimiter::new(Limits::default());
//!
//! limiter.acquire("api.github.com").await;
//! // ... send the request ...
//! # }
//! ```

mod bucket;
mod client;
mod retry;

pub use bucket::{
    ADAPTIVE_CUT_COOLDOWN, ADAPTIVE_FLOOR_DIVISOR, ADAPTIVE_OKS_PER_STEP, InvalidLimits, Limits,
    RateLimiter,
};
pub use client::{Client, ClientBuilder, DEFAULT_CONCURRENCY, Error, Response, USER_AGENT};
pub use retry::{BACKOFF_CAP, DEFAULT_BACKOFF_BASE, DEFAULT_MAX_RETRIES, DEFAULT_MAX_WAIT};
