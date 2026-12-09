//! An HTTP client that waits for the rate limit and a free slot per host
//! before sending each request.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use reqwest::header::HeaderMap;
use reqwest::{Method, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::{Limits, RateLimiter};

/// How many requests may run at the same time per host, by default.
pub const DEFAULT_CONCURRENCY: usize = 4;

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

    /// Use your own `reqwest::Client` (for timeouts, proxies, headers...).
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    /// Builds the client. Fails only if concurrency is 0.
    pub fn build(self) -> Result<Client, Error> {
        if self.concurrency == 0 {
            return Err(Error::InvalidConcurrency);
        }
        Ok(Client {
            http: self.http.unwrap_or_default(),
            limiter: RateLimiter::new(self.limits),
            concurrency: self.concurrency,
            slots: Mutex::new(HashMap::new()),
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
            .expect("default concurrency is valid")
    }

    /// Start building a client with custom limits.
    pub fn builder() -> ClientBuilder {
        ClientBuilder {
            limits: Limits::default(),
            concurrency: DEFAULT_CONCURRENCY,
            http: None,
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
    pub async fn execute(&self, request: reqwest::Request) -> Result<Response, Error> {
        let key = host_key(request.url())?;

        // 1. Wait for a free table: at most `concurrency` running per host.
        let slot = self
            .slot(&key)
            .acquire_owned()
            .await
            .expect("semaphore is never closed");
        // 2. Wait for a token: at most `per_second` starting per host.
        self.limiter.acquire(&key).await;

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
}
