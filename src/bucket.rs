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
    /// This host's current speed in requests per second. Always the limit
    /// unless adaptive mode has slowed it down.
    rate: f64,
    /// OK answers since the speed last went up (adaptive mode).
    ok_count: u32,
    /// When the speed was last cut (adaptive mode), so one burst of 429s
    /// counts as one "slow down".
    last_cut: Option<Instant>,
}

impl Bucket {
    fn new(limits: Limits, now: Instant) -> Self {
        Self {
            tokens: f64::from(limits.burst),
            updated: now,
            paused_until: None,
            rate: limits.per_second,
            ok_count: 0,
            last_cut: None,
        }
    }

    /// Adds the tokens that refilled since the last update, at the current
    /// speed, but never above the bucket's size.
    fn refill(&mut self, burst: f64, now: Instant) {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.rate).min(burst);
        self.updated = now;
    }
}

/// Adaptive mode: OK answers in a row before the speed goes up one step.
pub const ADAPTIVE_OKS_PER_STEP: u32 = 10;
/// Adaptive mode: the speed never goes below `limit / ADAPTIVE_FLOOR_DIVISOR`,
/// and goes up by that same amount each step.
pub const ADAPTIVE_FLOOR_DIVISOR: f64 = 10.0;
/// Adaptive mode: the speed is cut at most once in this time.
pub const ADAPTIVE_CUT_COOLDOWN: Duration = Duration::from_secs(1);

/// Limits requests per host with a token bucket for each host.
///
/// Share one `RateLimiter` (for example in an `Arc`) between all tasks that
/// call the same hosts, so they share the same budget.
#[derive(Debug)]
pub struct RateLimiter {
    limits: Limits,
    adaptive: bool,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// A limiter where every host gets the same `limits`, always.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            adaptive: false,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// A limiter that adapts each host's speed (AIMD: "add slowly, cut fast").
    ///
    /// Each host starts at `limits.per_second()`, which is also its top
    /// speed. [`record_slow_down`](Self::record_slow_down) halves the speed
    /// (at most once per second), and every 10 calls to
    /// [`record_ok`](Self::record_ok) raise it by a tenth of the limit. The
    /// speed never drops below a tenth of the limit.
    pub fn adaptive(limits: Limits) -> Self {
        Self {
            adaptive: true,
            ..Self::new(limits)
        }
    }

    /// Whether this limiter adapts its speed.
    pub fn is_adaptive(&self) -> bool {
        self.adaptive
    }

    /// The speed `host` is limited to right now, in requests per second.
    pub fn current_rate(&self, host: &str) -> f64 {
        let buckets = self.lock();
        buckets
            .get(host)
            .map_or(self.limits.per_second, |bucket| bucket.rate)
    }

    /// Tells the limiter `host` answered normally. In adaptive mode, every
    /// 10th OK answer raises the speed one step, up to the limit. Does
    /// nothing in a fixed-speed limiter.
    pub fn record_ok(&self, host: &str) {
        if !self.adaptive {
            return;
        }
        let now = Instant::now();
        let limit = self.limits.per_second;
        let burst = f64::from(self.limits.burst);
        let mut buckets = self.lock();
        let bucket = Self::bucket(&mut buckets, host, self.limits, now);
        if bucket.rate >= limit {
            return; // already at full speed
        }
        bucket.ok_count += 1;
        if bucket.ok_count >= ADAPTIVE_OKS_PER_STEP {
            bucket.refill(burst, now); // count the time so far at the old speed
            let old = bucket.rate;
            bucket.rate = (bucket.rate + limit / ADAPTIVE_FLOOR_DIVISOR).min(limit);
            tracing::debug!(host = %host, from = old, to = bucket.rate, "speeding up");
            bucket.ok_count = 0;
        }
    }

    /// Tells the limiter `host` said "slow down" (`429`/`503`). In adaptive
    /// mode this halves the speed, but at most once per second and never
    /// below a tenth of the limit. Does nothing in a fixed-speed limiter.
    pub fn record_slow_down(&self, host: &str) {
        if !self.adaptive {
            return;
        }
        let now = Instant::now();
        let floor = self.limits.per_second / ADAPTIVE_FLOOR_DIVISOR;
        let burst = f64::from(self.limits.burst);
        let mut buckets = self.lock();
        let bucket = Self::bucket(&mut buckets, host, self.limits, now);
        bucket.ok_count = 0;
        let cooling_down = bucket
            .last_cut
            .is_some_and(|cut| now.saturating_duration_since(cut) < ADAPTIVE_CUT_COOLDOWN);
        if cooling_down {
            return; // part of the same "slow down" we already reacted to
        }
        bucket.refill(burst, now); // count the time so far at the old speed
        let old = bucket.rate;
        bucket.rate = (bucket.rate / 2.0).max(floor);
        tracing::info!(
            host = %host,
            from = old,
            to = bucket.rate,
            "host said slow down: cutting speed"
        );
        bucket.last_cut = Some(now);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Bucket>> {
        self.buckets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn bucket<'a>(
        buckets: &'a mut HashMap<String, Bucket>,
        host: &str,
        limits: Limits,
        now: Instant,
    ) -> &'a mut Bucket {
        buckets
            .entry(host.to_string())
            .or_insert_with(|| Bucket::new(limits, now))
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
            tracing::debug!(
                host = %host,
                wait_ms = wait.as_millis() as u64,
                "waiting for rate limit"
            );
            tokio::time::sleep(wait).await;
        }
    }

    /// Takes one token from `host`'s bucket and returns how long the caller
    /// must wait before using it (zero if a token was ready).
    fn reserve(&self, host: &str, now: Instant) -> Duration {
        let burst = f64::from(self.limits.burst);
        let mut buckets = self.lock();
        let bucket = Self::bucket(&mut buckets, host, self.limits, now);

        // Refill for the time that passed, but never above the bucket's size.
        bucket.refill(burst, now);
        let rate = bucket.rate;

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
        let mut buckets = self.lock();
        let bucket = Self::bucket(&mut buckets, host, self.limits, now);
        if bucket.paused_until.is_none_or(|current| until > current) {
            bucket.paused_until = Some(until);
            tracing::debug!(host = %host, pause_ms = duration.as_millis() as u64, "pausing host");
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

    // ---- adaptive mode (M4) ----

    fn adaptive_10() -> RateLimiter {
        RateLimiter::adaptive(Limits::new(10.0, 1).unwrap())
    }

    #[tokio::test(start_paused = true)]
    async fn fixed_limiter_ignores_ok_and_slow_down() {
        let limiter = RateLimiter::new(Limits::default());
        limiter.record_slow_down("h");
        assert_eq!(limiter.current_rate("h"), 10.0);
        assert!(!limiter.is_adaptive());
    }

    #[tokio::test(start_paused = true)]
    async fn slow_down_halves_the_speed() {
        let limiter = adaptive_10();
        assert_eq!(limiter.current_rate("h"), 10.0);
        limiter.record_slow_down("h");
        assert_eq!(limiter.current_rate("h"), 5.0);
    }

    #[tokio::test(start_paused = true)]
    async fn many_429s_at_once_cut_only_once() {
        let limiter = adaptive_10();
        for _ in 0..5 {
            limiter.record_slow_down("h");
        }
        assert_eq!(limiter.current_rate("h"), 5.0);

        // A second later, a new 429 is a new "slow down".
        tokio::time::advance(Duration::from_secs(1)).await;
        limiter.record_slow_down("h");
        assert_eq!(limiter.current_rate("h"), 2.5);
    }

    #[tokio::test(start_paused = true)]
    async fn speed_never_drops_below_a_tenth_of_the_limit() {
        let limiter = adaptive_10();
        for _ in 0..10 {
            limiter.record_slow_down("h");
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        assert_eq!(limiter.current_rate("h"), 1.0);
    }

    #[tokio::test(start_paused = true)]
    async fn ten_oks_raise_the_speed_one_step_up_to_the_limit() {
        let limiter = adaptive_10();
        limiter.record_slow_down("h"); // 10 -> 5
        for _ in 0..9 {
            limiter.record_ok("h");
        }
        assert_eq!(limiter.current_rate("h"), 5.0, "9 OKs are not enough");
        limiter.record_ok("h");
        assert_eq!(limiter.current_rate("h"), 6.0);

        for _ in 0..1000 {
            limiter.record_ok("h");
        }
        assert_eq!(limiter.current_rate("h"), 10.0, "never above the limit");
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_step_stops_exactly_at_the_limit() {
        let limiter = adaptive_10();
        limiter.record_slow_down("h"); // 5
        tokio::time::advance(Duration::from_secs(1)).await;
        limiter.record_slow_down("h"); // 2.5: steps go 3.5, 4.5 ... 9.5, then 10.5?
        for _ in 0..70 {
            limiter.record_ok("h");
        }
        assert_eq!(limiter.current_rate("h"), 9.5);
        for _ in 0..10 {
            limiter.record_ok("h");
        }
        assert_eq!(limiter.current_rate("h"), 10.0, "capped, not 10.5");
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_down_resets_the_ok_count() {
        let limiter = adaptive_10();
        limiter.record_slow_down("h"); // 5
        for _ in 0..9 {
            limiter.record_ok("h");
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        limiter.record_slow_down("h"); // 2.5, count back to 0
        limiter.record_ok("h");
        assert_eq!(limiter.current_rate("h"), 2.5);
    }

    #[tokio::test(start_paused = true)]
    async fn slower_speed_really_spaces_requests_out() {
        let limiter = adaptive_10(); // burst 1
        limiter.acquire("h").await; // bucket empty
        limiter.record_slow_down("h"); // 10/s -> 5/s

        let start = Instant::now();
        limiter.acquire("h").await;
        assert_eq!(ms_since(start), 200, "1 token at 5/s = 200 ms");
    }

    #[tokio::test(start_paused = true)]
    async fn adaptive_speed_is_per_host() {
        let limiter = adaptive_10();
        limiter.record_slow_down("a");
        assert_eq!(limiter.current_rate("a"), 5.0);
        assert_eq!(limiter.current_rate("b"), 10.0);
    }
}
