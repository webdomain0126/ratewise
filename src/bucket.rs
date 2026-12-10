//! Per-host token buckets.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// How fast requests may go, per host.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    per_second: f64,
    burst: u32,
}

impl Limits {
    /// `per_second`: steady refill rate. `burst`: most requests allowed at once
    /// when the bucket is full (also the bucket's size).
    ///
    /// Returns an error if `per_second` is not a positive, finite number or
    /// `burst` is zero.
    pub fn new(per_second: f64, burst: u32) -> Result<Self, InvalidLimits> {
        if !per_second.is_finite() || per_second <= 0.0 {
            return Err(InvalidLimits::Rate);
        }
        if burst == 0 {
            return Err(InvalidLimits::Burst);
        }
        Ok(Self { per_second, burst })
    }

    /// The steady refill rate, in requests per second.
    pub fn per_second(&self) -> f64 {
        self.per_second
    }

    /// The most requests that can go at once when the bucket is full.
    pub fn burst(&self) -> u32 {
        self.burst
    }
}

impl Default for Limits {
    /// 10 requests per second, burst of 20.
    fn default() -> Self {
        Self {
            per_second: 10.0,
            burst: 20,
        }
    }
}

/// Why [`Limits::new`] refused the numbers it was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidLimits {
    /// `per_second` must be a positive, finite number.
    Rate,
    /// `burst` must be at least 1.
    Burst,
}

impl fmt::Display for InvalidLimits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InvalidLimits::Rate => write!(f, "per_second must be a positive, finite number"),
            InvalidLimits::Burst => write!(f, "burst must be at least 1"),
        }
    }
}

impl std::error::Error for InvalidLimits {}

/// One host's bucket.
#[derive(Debug)]
struct Bucket {
    /// Tokens available now. Negative means requests are already queued:
    /// each waiter has reserved a token that has not refilled yet.
    tokens: f64,
    /// When `tokens` was last brought up to date.
    updated: Instant,
    /// Nobody may start a request to this host before this moment
    /// (set when the host answers 429/503 with "wait").
    paused_until: Option<Instant>,
}

/// Limits requests per host with a token bucket for each host.
///
/// Share one `RateLimiter` (for example in an `Arc`) between all tasks that
/// call the same hosts, so they share the same budget.
#[derive(Debug)]
pub struct RateLimiter {
    limits: Limits,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// A limiter where every host gets the same `limits`.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// The limits every host uses.
    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// Waits until a request to `host` is allowed, then returns.
    ///
    /// The first `burst` requests to a quiet host return immediately. After
    /// that, callers are spaced out at `per_second`, in the order they called.
    ///
    /// The token is reserved when `acquire` is called. If the returned future
    /// is dropped while waiting, that token is not given back.
    pub async fn acquire(&self, host: &str) {
        let wait = self.reserve(host, Instant::now());
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }

    /// Takes one token from `host`'s bucket and returns how long the caller
    /// must wait before using it (zero if a token was ready).
    fn reserve(&self, host: &str, now: Instant) -> Duration {
        let burst = f64::from(self.limits.burst);
        let rate = self.limits.per_second;

        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let bucket = buckets.entry(host.to_string()).or_insert(Bucket {
            tokens: burst,
            updated: now,
            paused_until: None,
        });

        // Refill for the time that passed, but never above the bucket's size.
        let elapsed = now.saturating_duration_since(bucket.updated).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * rate).min(burst);
        bucket.updated = now;

        // Spend one token. If that makes the count negative, the caller waits
        // for the missing amount to refill. Later callers queue behind it.
        bucket.tokens -= 1.0;
        let token_wait = if bucket.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(-bucket.tokens / rate)
        };

        // If the host asked everyone to wait, wait at least until then.
        let pause_wait = bucket
            .paused_until
            .map(|until| until.saturating_duration_since(now))
            .unwrap_or(Duration::ZERO);

        token_wait.max(pause_wait)
    }

    /// Makes every new request to `host` wait at least `duration` from now,
    /// for example after the host answered `429` with `Retry-After`.
    ///
    /// A longer pause replaces a shorter one; a shorter one never cuts an
    /// existing pause short. Requests already waiting keep their own wait.
    pub fn pause(&self, host: &str, duration: Duration) {
        let now = Instant::now();
        let until = now + duration;
        let burst = f64::from(self.limits.burst);
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let bucket = buckets.entry(host.to_string()).or_insert(Bucket {
            tokens: burst,
            updated: now,
            paused_until: None,
        });
        if bucket.paused_until.is_none_or(|current| until > current) {
            bucket.paused_until = Some(until);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    const MS: Duration = Duration::from_millis(1);

    /// Time since `start`, rounded to whole milliseconds (avoids float noise).
    fn ms_since(start: Instant) -> u128 {
        start.elapsed().as_micros().div_ceil(1000)
    }

    #[test]
    fn default_limits_are_10_per_second_burst_20() {
        let l = Limits::default();
        assert_eq!(l.per_second(), 10.0);
        assert_eq!(l.burst(), 20);
    }

    #[test]
    fn bad_limits_are_rejected() {
        assert_eq!(Limits::new(0.0, 5), Err(InvalidLimits::Rate));
        assert_eq!(Limits::new(-1.0, 5), Err(InvalidLimits::Rate));
        assert_eq!(Limits::new(f64::NAN, 5), Err(InvalidLimits::Rate));
        assert_eq!(Limits::new(f64::INFINITY, 5), Err(InvalidLimits::Rate));
        assert_eq!(Limits::new(10.0, 0), Err(InvalidLimits::Burst));
        assert!(Limits::new(0.5, 1).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn burst_goes_through_instantly() {
        let limiter = RateLimiter::new(Limits::default());
        let start = Instant::now();
        for _ in 0..20 {
            limiter.acquire("api.example.com").await;
        }
        assert_eq!(ms_since(start), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn request_after_the_burst_waits_for_a_refill() {
        let limiter = RateLimiter::new(Limits::default());
        for _ in 0..20 {
            limiter.acquire("api.example.com").await;
        }
        let start = Instant::now();
        limiter.acquire("api.example.com").await; // the 21st
        assert_eq!(ms_since(start), 100); // 1 token at 10/s = 100 ms
    }

    #[tokio::test(start_paused = true)]
    async fn hosts_have_separate_buckets() {
        let limiter = RateLimiter::new(Limits::new(10.0, 2).unwrap());
        limiter.acquire("a.example.com").await;
        limiter.acquire("a.example.com").await; // a is now empty

        let start = Instant::now();
        limiter.acquire("b.example.com").await;
        assert_eq!(ms_since(start), 0, "b must not wait because a is empty");
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_refills_over_time_but_not_above_burst() {
        let limiter = RateLimiter::new(Limits::new(10.0, 5).unwrap());
        for _ in 0..5 {
            limiter.acquire("h").await;
        }
        // A long quiet time refills only up to the burst (5), not 10 * 60.
        tokio::time::advance(Duration::from_secs(60)).await;

        let start = Instant::now();
        for _ in 0..5 {
            limiter.acquire("h").await;
        }
        assert_eq!(ms_since(start), 0);
        limiter.acquire("h").await; // the 6th has to wait again
        assert_eq!(ms_since(start), 100);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_callers_are_spaced_out_in_order() {
        let limiter = Arc::new(RateLimiter::new(Limits::new(10.0, 1).unwrap()));
        limiter.acquire("h").await; // bucket now empty
        let start = Instant::now();

        let mut handles = Vec::new();
        for _ in 0..3 {
            let l = limiter.clone();
            handles.push(tokio::spawn(async move {
                l.acquire("h").await;
                ms_since(start)
            }));
            tokio::time::sleep(MS / 10).await; // make the call order certain
        }
        let mut finished = Vec::new();
        for h in handles {
            finished.push(h.await.unwrap());
        }
        assert_eq!(finished, vec![100, 200, 300]);
    }

    #[tokio::test(start_paused = true)]
    async fn pause_makes_the_host_wait_even_with_tokens_left() {
        let limiter = RateLimiter::new(Limits::default()); // bucket is full
        limiter.pause("h", Duration::from_secs(2));

        let start = Instant::now();
        limiter.acquire("h").await;
        assert_eq!(ms_since(start), 2000);
    }

    #[tokio::test(start_paused = true)]
    async fn pause_only_affects_its_own_host() {
        let limiter = RateLimiter::new(Limits::default());
        limiter.pause("a", Duration::from_secs(5));

        let start = Instant::now();
        limiter.acquire("b").await;
        assert_eq!(ms_since(start), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_shorter_pause_does_not_cut_a_longer_one() {
        let limiter = RateLimiter::new(Limits::default());
        limiter.pause("h", Duration::from_secs(3));
        limiter.pause("h", Duration::from_secs(1));

        let start = Instant::now();
        limiter.acquire("h").await;
        assert_eq!(ms_since(start), 3000);
    }
}
