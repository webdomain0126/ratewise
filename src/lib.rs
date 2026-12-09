//! # ratewise
//!
//! A polite rate limiter for HTTP clients. Each host gets its own
//! [token bucket](https://en.wikipedia.org/wiki/Token_bucket): requests spend
//! one token each, tokens refill at a steady rate, and the bucket holds at most
//! `burst` tokens. When the bucket is empty, [`RateLimiter::acquire`] **waits**
//! until a token is ready instead of failing.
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

pub use bucket::{InvalidLimits, Limits, RateLimiter};
