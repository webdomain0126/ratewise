//! When and how long to wait before retrying a request the host refused.

use std::time::{Duration, SystemTime};

use reqwest::StatusCode;
use reqwest::header::{HeaderMap, RETRY_AFTER};

/// Default: how many times to retry after a 429/503.
pub const DEFAULT_MAX_RETRIES: u32 = 3;
/// Default: the longest single wait we accept from `Retry-After`.
pub const DEFAULT_MAX_WAIT: Duration = Duration::from_secs(60);
/// Default: first backoff step when the host gives no `Retry-After`.
pub const DEFAULT_BACKOFF_BASE: Duration = Duration::from_millis(500);
/// Backoff never grows beyond this.
pub const BACKOFF_CAP: Duration = Duration::from_secs(30);

/// Statuses that mean "I did not handle your request, try again later".
pub(crate) fn is_retryable(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE
}

/// Reads `Retry-After` from the headers. It can be a number of seconds
/// ("120") or an HTTP date ("Thu, 10 Dec 2026 12:00:00 GMT"). Returns None
/// if it is missing or not understood; a date in the past means "now".
pub(crate) fn retry_after(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    parse_retry_after(value, now)
}

fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let when = httpdate::parse_http_date(value).ok()?;
    Some(when.duration_since(now).unwrap_or(Duration::ZERO))
}

/// Exponential backoff with "full jitter": a random wait between zero and
/// `base * 2^attempt` (capped). The randomness spreads retries out, so many
/// clients refused at the same moment do not all come back at once.
pub(crate) fn backoff_with_jitter(base: Duration, attempt: u32) -> Duration {
    let ceiling = base
        .saturating_mul(2u32.saturating_pow(attempt.min(16)))
        .min(BACKOFF_CAP);
    ceiling.mul_f64(random_fraction())
}

/// A random number in [0, 1).
fn random_fraction() -> f64 {
    let mut bytes = [0u8; 8];
    if getrandom::fill(&mut bytes).is_err() {
        return 0.5; // no randomness available: fall back to half the step
    }
    (u64::from_le_bytes(bytes) >> 11) as f64 / (1u64 << 53) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn retry_after_in_seconds() {
        assert_eq!(
            parse_retry_after("120", at(0)),
            Some(Duration::from_secs(120))
        );
        assert_eq!(parse_retry_after("0", at(0)), Some(Duration::ZERO));
    }

    #[test]
    fn retry_after_as_a_date() {
        // Thu, 01 Jan 1970 00:01:40 GMT is 100 seconds after the epoch.
        let date = "Thu, 01 Jan 1970 00:01:40 GMT";
        assert_eq!(
            parse_retry_after(date, at(40)),
            Some(Duration::from_secs(60))
        );
        // A date in the past means "you may retry now".
        assert_eq!(parse_retry_after(date, at(500)), Some(Duration::ZERO));
    }

    #[test]
    fn retry_after_garbage_is_ignored() {
        assert_eq!(parse_retry_after("soon", at(0)), None);
        assert_eq!(parse_retry_after("-5", at(0)), None);
        assert_eq!(parse_retry_after("", at(0)), None);
    }

    #[test]
    fn only_429_and_503_are_retried() {
        assert!(is_retryable(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable(StatusCode::SERVICE_UNAVAILABLE));
        for code in [200, 400, 401, 404, 500, 502] {
            assert!(!is_retryable(StatusCode::from_u16(code).unwrap()), "{code}");
        }
    }

    #[test]
    fn backoff_stays_under_its_ceiling_and_varies() {
        let base = Duration::from_millis(100);
        for attempt in 0..5 {
            let ceiling = base * 2u32.pow(attempt);
            for _ in 0..50 {
                assert!(backoff_with_jitter(base, attempt) <= ceiling);
            }
        }
        let samples: std::collections::HashSet<_> =
            (0..20).map(|_| backoff_with_jitter(base, 3)).collect();
        assert!(samples.len() > 1, "jitter should give different waits");
    }

    #[test]
    fn backoff_never_exceeds_the_cap() {
        for _ in 0..50 {
            assert!(backoff_with_jitter(Duration::from_secs(10), 40) <= BACKOFF_CAP);
        }
    }
}
