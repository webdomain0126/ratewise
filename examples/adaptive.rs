//! Adaptive speed against a local server that only allows 4 requests per
//! second: ratewise starts at 20 per second, gets 429s, and slows down.
//!
//! Run it with:  cargo run --example adaptive
//! With logs:    RUST_LOG=ratewise=info cargo run --example adaptive
//! (PowerShell:  $env:RUST_LOG="ratewise=info"; cargo run --example adaptive)

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{Router, http::StatusCode, routing::get};
use ratewise::{Client, Limits};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // The server allows one request every 250 ms (4 per second); faster
    // than that, it answers 429 Too Many Requests.
    let last = Arc::new(Mutex::new(None::<Instant>));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/", listener.local_addr()?);
    tokio::spawn(async move {
        let app = Router::new().route(
            "/",
            get(move || {
                let last = last.clone();
                async move {
                    let mut last = last.lock().unwrap();
                    let now = Instant::now();
                    let too_soon = last.is_some_and(|t| now - t < Duration::from_millis(250));
                    if too_soon {
                        StatusCode::TOO_MANY_REQUESTS
                    } else {
                        *last = Some(now);
                        StatusCode::OK
                    }
                }
            }),
        );
        axum::serve(listener, app).await.unwrap();
    });

    let client = Client::builder()
        .limits(Limits::new(20.0, 1)?) // our top speed: 20 per second
        .adaptive(true)
        .max_retries(0) // keep the example simple: show every answer
        .http_client(reqwest::Client::builder().no_proxy().build()?)
        .build()?;

    let (mut ok, mut slow_down) = (0, 0);
    for i in 1..=40 {
        let response = client.get(&url).await?;
        if response.status().is_success() {
            ok += 1;
        } else {
            slow_down += 1;
        }
        if i % 5 == 0 {
            println!(
                "after {i:>2} requests: speed {:>4.1}/s  (ok {ok}, 429 {slow_down})",
                client.current_rate(&url)
            );
        }
    }
    Ok(())
}
