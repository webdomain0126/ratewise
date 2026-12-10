//! Shows the rate limit at work against a small local server.
//!
//! Run it with:  cargo run --example basic
//! With logs:    RUST_LOG=ratewise=debug cargo run --example basic
//! (PowerShell:  $env:RUST_LOG="ratewise=debug"; cargo run --example basic)

use std::time::Instant;

use axum::{Router, routing::get};
use ratewise::{Client, Limits};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_logs();

    // A tiny local server, so the example works without the internet.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/", listener.local_addr()?);
    tokio::spawn(async move {
        let app = Router::new().route("/", get(|| async { "hello" }));
        axum::serve(listener, app).await.unwrap();
    });

    // 5 requests per second, burst 3: the first 3 go at once,
    // then one every 200 ms.
    let client = Client::builder()
        .limits(Limits::new(5.0, 3)?)
        .http_client(reqwest::Client::builder().no_proxy().build()?)
        .build()?;

    let start = Instant::now();
    for i in 1..=8 {
        let response = client.get(&url).await?;
        println!(
            "request {i}: {} {:?} after {:>4} ms",
            response.status(),
            response.text(),
            start.elapsed().as_millis()
        );
    }
    Ok(())
}

fn init_logs() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
}
