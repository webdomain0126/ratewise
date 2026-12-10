//! An HTTP client that waits for the rate limit and a free slot per host
//! before sending each request.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use reqwest::header::HeaderMap;
use reqwest::{Method, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::retry::{self, DEFAULT_BACKOFF_BASE, DEFAULT_MAX_RETRIES, DEFAULT_MAX_WAIT};
use crate::{Limits, RateLimiter};

/// How many requests may run at the same time per host, by default.
pub const DEFAULT_CONCURRENCY: usize = 4;

/// The `User-Agent` header ratewise sends by default, like `ratewise/0.1.0`.
/// Polite clients say who they are, and some APIs (GitHub, for example)
/// refuse requests without one.
pub const USER_AGENT: &str = concat!("ratewise/", env!("CARGO_PKG_VERSION"));

/// The `reqwest` client used when you do not bring your own.
fn default_http() -> reqwest::ClientBuilder {
    reqwest::Client::builder().user_agent(USER_AGENT)
}

/// What can go wrong when sending a request.
#[derive(Debug)]
pub enum Error {
    /// The text could not be parsed as a URL.
    InvalidUrl(String),
    /// Only `http` and `https` URLs are supported.
    UnsupportedScheme(String),
    /// The URL has no host to rate-limit (for example `http:///path`).
    NoHost,
    /// Concurrency must be at least 1.
    InvalidConcurrency,
    /// The request itself failed (connection, timeout, reading the body...).
    Http(reqwest::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidUrl(url) => write!(f, "invalid URL: {url}"),
            Error::UnsupportedScheme(s) => {
                write!(f, "unsupported URL scheme {s:?}: use http or https")
            }
            Error::NoHost => write!(f, "URL has no host"),
            Error::InvalidConcurrency => write!(f, "concurrency must be at least 1"),
            Error::Http(e) => write!(f, "request failed: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Http(e) => Some(e),
            _ => None,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Self {
        Error::Http(e)
    }
}

/// A finished response: status, headers and the whole body.
///
/// The body is read while the request still holds its slot, so the
/// concurrency limit covers the full request, not just the first bytes.
#[derive(Debug, Clone)]
pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl Response {
    /// The HTTP status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The response headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The body as raw bytes.
    pub fn bytes(&self) -> &Bytes {
        &self.body
    }

    /// The body as text (invalid UTF-8 is replaced, never an error).
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// Builds a [`Client`] with custom limits.
#[derive(Debug, Clone)]
pub struct ClientBuilder {
    limits: Limits,
    concurrency: usize,
    http: Option<reqwest::Client>,
    max_retries: u32,
    max_wait: Duration,
    backoff_base: Duration,
    adaptive: bool,
}

impl ClientBuilder {
    /// Rate limits per host (default: 10 per second, burst 20).
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Most requests running at the same time per host (default: 4).
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// How many times to retry after a `429` or `503` (default: 3). 0 = never.
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// The longest wait accepted from `Retry-After` (default: 60 s). If the
    /// host asks for longer, the `429`/`503` is returned instead of waiting.
    pub fn max_wait(mut self, max_wait: Duration) -> Self {
        self.max_wait = max_wait;
        self
    }

    /// First backoff step when the host gives no `Retry-After` (default:
    /// 500 ms). Each retry may wait up to twice as long, with random jitter.
    pub fn backoff_base(mut self, backoff_base: Duration) -> Self {
        self.backoff_base = backoff_base;
        self
    }

    /// Adapt each host's speed (default: off). On: a `429`/`503` halves the
    /// host's speed and every 10 OK answers raise it a step, always staying
    /// between a tenth of `limits` and `limits`. Off: the speed is always
    /// exactly `limits`.
    pub fn adaptive(mut self, adaptive: bool) -> Self {
        self.adaptive = adaptive;
        self
    }

    /// Use your own `reqwest::Client` (for timeouts, proxies, headers...).
    /// It is used as it is: set your own `User-Agent` on it, because
    /// ratewise's default one ([`USER_AGENT`]) is only added to the client
    /// ratewise makes itself.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    /// Builds the client. Fails if concurrency is 0, or (very rarely) if the
    /// default HTTP client cannot start, for example without TLS support.
    pub fn build(self) -> Result<Client, Error> {
        if self.concurrency == 0 {
            return Err(Error::InvalidConcurrency);
        }
        Ok(Client {
            http: match self.http {
                Some(http) => http,
                None => default_http().build()?,
            },
            limiter: if self.adaptive {
                RateLimiter::adaptive(self.limits)
            } else {
                RateLimiter::new(self.limits)
            },
            concurrency: self.concurrency,
            slots: Mutex::new(HashMap::new()),
            max_retries: self.max_retries,
            max_wait: self.max_wait,
            backoff_base: self.backoff_base,
        })
    }
}

/// An HTTP client that is polite to every host it calls.
///
/// Before each request it waits for (1) a free slot, so at most
/// `concurrency` requests per host run at once, and then (2) a rate-limit
/// token for that host. Share one `Client` (in an `Arc`) between tasks so
/// they share the same limits.
#[derive(Debug)]
pub struct Client {
    http: reqwest::Client,
    limiter: RateLimiter,
    concurrency: usize,
    slots: Mutex<HashMap<String, Arc<Semaphore>>>,
    max_retries: u32,
    max_wait: Duration,
    backoff_base: Duration,
}

impl Default for Client {
    fn default() -> Self {
        Self::new()
    }
}

impl Client {
    /// A client with the defaults: 10 requests per second, burst 20,
    /// 4 at a time, per host.
    pub fn new() -> Self {
        Self::builder()
            .build()
            .expect("the default HTTP client could not start")
    }

    /// Start building a client with custom limits.
    pub fn builder() -> ClientBuilder {
        ClientBuilder {
            limits: Limits::default(),
            concurrency: DEFAULT_CONCURRENCY,
            http: None,
            max_retries: DEFAULT_MAX_RETRIES,
            max_wait: DEFAULT_MAX_WAIT,
            backoff_base: DEFAULT_BACKOFF_BASE,
            adaptive: false,
        }
    }

    /// Sends a GET request.
    pub async fn get(&self, url: &str) -> Result<Response, Error> {
        let url = parse_url(url)?;
        self.execute(self.http.request(Method::GET, url).build()?)
            .await
    }

    /// Starts any request (POST, headers, body...); send it with [`Client::execute`].
    ///
    /// ```no_run
    /// # async fn demo() -> Result<(), ratewise::Error> {
    /// let client = ratewise::Client::new();
    /// let request = client
    ///     .request(reqwest::Method::POST, "https://api.example.com/items")?
    ///     .body("{\"name\":\"x\"}")
    ///     .build()?;
    /// let response = client.execute(request).await?;
    /// # Ok(()) }
    /// ```
    pub fn request(&self, method: Method, url: &str) -> Result<reqwest::RequestBuilder, Error> {
        Ok(self.http.request(method, parse_url(url)?))
    }

    /// Sends a request after waiting for a free slot and a rate-limit token.
    ///
    /// If the host answers `429` or `503`, the whole host is paused (for its
    /// `Retry-After`, or a random backoff if it gives none) and the request
    /// is retried, up to `max_retries` times. The last answer is returned
    /// if it still fails, or right away if `Retry-After` is above `max_wait`.
    /// Requests whose body cannot be copied (streams) are sent only once.
    pub async fn execute(&self, request: reqwest::Request) -> Result<Response, Error> {
        let key = host_key(request.url())?;
        let mut attempt: u32 = 0;
        let mut next = Some(request);

        loop {
            let request = next.take().expect("a request is ready for every attempt");
            // Keep a copy for a possible retry (not possible for streams).
            let spare = if attempt < self.max_retries {
                request.try_clone()
            } else {
                None
            };

            let response = self.send_once(&key, request).await?;

            if !retry::is_retryable(response.status) {
                if is_ok_for_speed(response.status) {
                    self.limiter.record_ok(&key);
                }
                return Ok(response);
            }
            // The host said "slow down" (adaptive mode lowers the speed).
            self.limiter.record_slow_down(&key);
            let Some(spare) = spare else {
                tracing::warn!(
                    host = %key,
                    status = response.status.as_u16(),
                    attempts = attempt + 1,
                    "no retry left (or body cannot be resent): returning the answer"
                );
                return Ok(response);
            };
            let wait = match retry::retry_after(&response.headers, SystemTime::now()) {
                Some(wait) if wait > self.max_wait => {
                    tracing::warn!(
                        host = %key,
                        retry_after_s = wait.as_secs(),
                        max_wait_s = self.max_wait.as_secs(),
                        "Retry-After is longer than max_wait: not retrying"
                    );
                    return Ok(response);
                }
                Some(wait) => wait,
                None => retry::backoff_with_jitter(self.backoff_base, attempt),
            };

            // The host said "slow down": everyone calling it waits, not just us.
            tracing::info!(
                host = %key,
                status = response.status.as_u16(),
                retry = attempt + 1,
                wait_ms = wait.as_millis() as u64,
                "host said slow down: retrying"
            );
            self.limiter.pause(&key, wait);
            attempt += 1;
            next = Some(spare);
        }
    }

    /// This host's current speed in requests per second: the limit, or lower
    /// if adaptive mode has slowed it down. Takes a URL or a "host:port" key.
    pub fn current_rate(&self, url: &str) -> f64 {
        let key = parse_url(url)
            .ok()
            .and_then(|u| host_key(&u).ok())
            .unwrap_or_else(|| url.to_string());
        self.limiter.current_rate(&key)
    }

    /// One attempt: wait for a slot and a token, send, read the whole body.
    async fn send_once(&self, key: &str, request: reqwest::Request) -> Result<Response, Error> {
        // 1. Wait for a free table: at most `concurrency` running per host.
        let slot = self
            .slot(key)
            .acquire_owned()
            .await
            .expect("semaphore is never closed");
        // 2. Wait for a token (and any pause): at most `per_second` starting per host.
        self.limiter.acquire(key).await;

        let response = self.http.execute(request).await?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.bytes().await?;
        drop(slot); // the table is free only after the whole body is read

        Ok(Response {
            status,
            headers,
            body,
        })
    }

    /// The semaphore (the "tables") for one host, created on first use.
    fn slot(&self, key: &str) -> Arc<Semaphore> {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        slots
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(self.concurrency)))
            .clone()
    }
}

/// Parses and checks a URL: it must be http(s) and have a host.
/// Answers that count as "the host is fine" for adaptive speed: anything
/// below 500 except 429. Server errors (500, 502...) count neither way.
fn is_ok_for_speed(status: StatusCode) -> bool {
    status.as_u16() < 500 && status != StatusCode::TOO_MANY_REQUESTS
}

fn parse_url(raw: &str) -> Result<Url, Error> {
    let url = Url::parse(raw).map_err(|_| Error::InvalidUrl(raw.to_string()))?;
    host_key(&url)?;
    Ok(url)
}

/// The limit key for a URL: host plus port, so `example.com:8080` and
/// `example.com` are limited separately, like two different servers.
fn host_key(url: &Url) -> Result<String, Error> {
    match url.scheme() {
        "http" | "https" => {}
        other => return Err(Error::UnsupportedScheme(other.to_string())),
    }
    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or(Error::NoHost)?;
    let port = url.port_or_known_default().unwrap_or(0);
    Ok(format!("{host}:{port}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use axum::{Router, routing::get};

    /// Starts a local test server; returns its base URL like "http://127.0.0.1:PORT".
    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    /// A client that never uses a system proxy, so tests reach 127.0.0.1 directly.
    fn test_client(limits: Limits, concurrency: usize) -> Client {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        Client::builder()
            .limits(limits)
            .concurrency(concurrency)
            .http_client(http)
            .build()
            .unwrap()
    }

    #[test]
    fn host_key_includes_the_port() {
        let k = |u: &str| host_key(&Url::parse(u).unwrap()).unwrap();
        assert_eq!(k("https://api.github.com/users"), "api.github.com:443");
        assert_eq!(k("http://example.com/x"), "example.com:80");
        assert_eq!(k("http://example.com:8080/x"), "example.com:8080");
    }

    #[test]
    fn zero_concurrency_is_rejected() {
        assert!(matches!(
            Client::builder().concurrency(0).build(),
            Err(Error::InvalidConcurrency)
        ));
    }

    #[tokio::test]
    async fn bad_urls_give_clear_errors() {
        let client = Client::new();
        assert!(matches!(
            client.get("not a url").await,
            Err(Error::InvalidUrl(_))
        ));
        assert!(matches!(
            client.get("ftp://example.com/file").await,
            Err(Error::UnsupportedScheme(s)) if s == "ftp"
        ));
        assert!(matches!(
            client.get("file:///etc/hosts").await,
            Err(Error::UnsupportedScheme(_))
        ));
    }

    #[tokio::test]
    async fn get_returns_status_and_body() {
        let base = serve(Router::new().route("/hello", get(|| async { "hi there" }))).await;
        let client = test_client(Limits::default(), DEFAULT_CONCURRENCY);

        let resp = client.get(&format!("{base}/hello")).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text(), "hi there");
    }

    #[tokio::test]
    async fn never_more_than_concurrency_requests_at_once() {
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let (r, m) = (running.clone(), most.clone());
        let app = Router::new().route(
            "/slow",
            get(move || {
                let (r, m) = (r.clone(), m.clone());
                async move {
                    let now = r.fetch_add(1, Ordering::SeqCst) + 1;
                    m.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    r.fetch_sub(1, Ordering::SeqCst);
                    "done"
                }
            }),
        );
        let base = serve(app).await;
        // A high rate, so only the concurrency limit (2) can hold requests back.
        let client = Arc::new(test_client(Limits::new(1000.0, 100).unwrap(), 2));

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let (c, url) = (client.clone(), format!("{base}/slow"));
            tasks.push(tokio::spawn(async move { c.get(&url).await.unwrap() }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap().status(), StatusCode::OK);
        }
        assert_eq!(
            most.load(Ordering::SeqCst),
            2,
            "the server should see at most 2 at once"
        );
    }

    #[tokio::test]
    async fn requests_still_follow_the_rate_limit() {
        let base = serve(Router::new().route("/", get(|| async { "ok" }))).await;
        // 20 per second, burst 1: the 2nd and 3rd requests wait 50 ms each.
        let client = test_client(Limits::new(20.0, 1).unwrap(), DEFAULT_CONCURRENCY);

        let start = Instant::now();
        for _ in 0..3 {
            client.get(&format!("{base}/")).await.unwrap();
        }
        assert!(
            start.elapsed() >= Duration::from_millis(100),
            "took {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn different_hosts_do_not_share_slots() {
        // Two servers = two hosts (different ports). Host A is busy for 300 ms.
        let slow = serve(Router::new().route(
            "/",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                "slow"
            }),
        ))
        .await;
        let fast = serve(Router::new().route("/", get(|| async { "fast" }))).await;
        let client = Arc::new(test_client(Limits::default(), 1));

        let c = client.clone();
        let slow_url = format!("{slow}/");
        let busy = tokio::spawn(async move { c.get(&slow_url).await.unwrap() });
        tokio::time::sleep(Duration::from_millis(20)).await; // A's only slot is taken

        let start = Instant::now();
        client.get(&format!("{fast}/")).await.unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "host B waited for host A's slot: {:?}",
            start.elapsed()
        );
        busy.await.unwrap();
    }

    /// A server that answers `failures` times with `status` (plus an optional
    /// Retry-After), then 200. Returns its URL and a counter of calls.
    async fn flaky(
        status: u16,
        retry_after: Option<&'static str>,
        failures: usize,
    ) -> (String, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let app = Router::new().route(
            "/",
            get(move || {
                let c = c.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    let mut builder = axum::http::Response::builder();
                    if n < failures {
                        builder = builder.status(status);
                        if let Some(ra) = retry_after {
                            builder = builder.header("retry-after", ra);
                        }
                        builder.body(axum::body::Body::from("busy")).unwrap()
                    } else {
                        builder
                            .status(200)
                            .body(axum::body::Body::from("ok"))
                            .unwrap()
                    }
                }
            }),
        );
        (format!("{}/", serve(app).await), calls)
    }

    fn retry_client(max_retries: u32) -> Client {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        Client::builder()
            .http_client(http)
            .max_retries(max_retries)
            .backoff_base(Duration::from_millis(10))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn retries_after_429_and_honours_retry_after() {
        let (url, calls) = flaky(429, Some("1"), 1).await;
        let client = retry_client(3);

        let start = Instant::now();
        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            start.elapsed() >= Duration::from_secs(1),
            "waited {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn retries_503_with_backoff_when_no_retry_after() {
        let (url, calls) = flaky(503, None, 2).await;
        let client = retry_client(3);

        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn gives_up_after_max_retries_and_returns_the_last_answer() {
        let (url, calls) = flaky(429, Some("0"), usize::MAX).await;
        let client = retry_client(3);

        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(calls.load(Ordering::SeqCst), 4, "1 try + 3 retries");
    }

    #[tokio::test]
    async fn too_long_retry_after_is_returned_instead_of_waited() {
        let (url, calls) = flaky(429, Some("3600"), usize::MAX).await;
        let client = retry_client(3);

        let start = Instant::now();
        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn other_errors_are_not_retried() {
        let (url, calls) = flaky(500, None, usize::MAX).await;
        let client = retry_client(3);

        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_429_pauses_other_requests_to_the_same_host() {
        // /busy answers 429 + Retry-After: 1 once; /other is always fine.
        let busy_calls = Arc::new(AtomicUsize::new(0));
        let b = busy_calls.clone();
        let app = Router::new()
            .route(
                "/busy",
                get(move || {
                    let b = b.clone();
                    async move {
                        if b.fetch_add(1, Ordering::SeqCst) == 0 {
                            axum::http::Response::builder()
                                .status(429)
                                .header("retry-after", "1")
                                .body(axum::body::Body::from("slow down"))
                                .unwrap()
                        } else {
                            axum::http::Response::builder()
                                .status(200)
                                .body(axum::body::Body::from("ok"))
                                .unwrap()
                        }
                    }
                }),
            )
            .route("/other", get(|| async { "ok" }));
        let base = serve(app).await;
        let client = Arc::new(retry_client(3));

        let c = client.clone();
        let busy_url = format!("{base}/busy");
        let first = tokio::spawn(async move { c.get(&busy_url).await.unwrap() });
        tokio::time::sleep(Duration::from_millis(200)).await; // the 429 has arrived

        let start = Instant::now();
        client.get(&format!("{base}/other")).await.unwrap();
        assert!(
            start.elapsed() >= Duration::from_millis(600),
            "same host should still be paused, waited {:?}",
            start.elapsed()
        );
        assert_eq!(first.await.unwrap().status(), StatusCode::OK);
    }

    // ---- adaptive mode (M4) ----

    fn adaptive_client() -> Client {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        Client::builder()
            .http_client(http)
            .limits(Limits::new(100.0, 100).unwrap())
            .adaptive(true)
            .max_retries(0)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn adaptive_client_slows_down_after_429_and_speeds_up_after_oks() {
        // First call: 429. Then always 200.
        let (url, _calls) = flaky(429, None, 1).await;
        let client = adaptive_client();
        assert_eq!(client.current_rate(&url), 100.0);

        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(client.current_rate(&url), 50.0);

        for _ in 0..10 {
            client.get(&url).await.unwrap();
        }
        assert_eq!(client.current_rate(&url), 60.0);
    }

    #[tokio::test]
    async fn adaptive_is_off_by_default() {
        let (url, _calls) = flaky(429, None, 1).await;
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = Client::builder()
            .http_client(http)
            .max_retries(0)
            .build()
            .unwrap();

        client.get(&url).await.unwrap();
        assert_eq!(client.current_rate(&url), 10.0);
    }

    #[tokio::test]
    async fn server_errors_do_not_count_as_ok() {
        let (url, _calls) = flaky(500, None, usize::MAX).await;
        let client = adaptive_client();
        client
            .limiter
            .record_slow_down(&host_key(&parse_url(&url).unwrap()).unwrap());
        assert_eq!(client.current_rate(&url), 50.0);

        for _ in 0..20 {
            client.get(&url).await.unwrap();
        }
        assert_eq!(client.current_rate(&url), 50.0, "500s must not speed it up");
    }

    #[test]
    fn which_answers_count_as_ok() {
        for code in [200, 201, 301, 404] {
            assert!(
                is_ok_for_speed(StatusCode::from_u16(code).unwrap()),
                "{code}"
            );
        }
        for code in [429, 500, 502, 503] {
            assert!(
                !is_ok_for_speed(StatusCode::from_u16(code).unwrap()),
                "{code}"
            );
        }
    }

    // ---- User-Agent ----

    /// A server that answers with the User-Agent it received.
    async fn echo_user_agent() -> String {
        let app = Router::new().route(
            "/",
            get(|headers: axum::http::HeaderMap| async move {
                headers
                    .get("user-agent")
                    .map(|v| v.to_str().unwrap().to_string())
                    .unwrap_or_else(|| "(none)".to_string())
            }),
        );
        format!("{}/", serve(app).await)
    }

    #[test]
    fn user_agent_is_ratewise_and_its_version() {
        assert_eq!(
            USER_AGENT,
            format!("ratewise/{}", env!("CARGO_PKG_VERSION"))
        );
    }

    #[tokio::test]
    async fn default_client_sends_the_ratewise_user_agent() {
        let url = echo_user_agent().await;
        // The same client ratewise makes by default, minus system proxies.
        let http = default_http().no_proxy().build().unwrap();
        let client = Client::builder().http_client(http).build().unwrap();

        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.text(), USER_AGENT);
    }

    #[tokio::test]
    async fn your_own_http_client_keeps_its_user_agent() {
        let url = echo_user_agent().await;
        let http = reqwest::Client::builder()
            .no_proxy()
            .user_agent("my-app/2.0")
            .build()
            .unwrap();
        let client = Client::builder().http_client(http).build().unwrap();

        let resp = client.get(&url).await.unwrap();
        assert_eq!(resp.text(), "my-app/2.0");
    }

    #[test]
    fn client_new_builds() {
        let _client = Client::new();
    }
}
