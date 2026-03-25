//! Subscribe to global and scoped event streams.
//!
//! Run with:
//! `OPEN_CODE_URL=http://127.0.0.1:53393 cargo run --example events`

use futures_util::StreamExt;
use opencode_rs::{OpenCode, RequestContext};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base_url = std::env::var("OPEN_CODE_URL")
        .expect("OPEN_CODE_URL env variable not found");

    let client = OpenCode::new(base_url);

    // Legacy global stream endpoint.
    let mut global_stream = client.events().await?;
    if let Some(event) = global_stream.next().await {
        println!("global event: {event:?}");
    }

    // Context-aware stream endpoint.
    let mut scoped_stream = client.subscribe(RequestContext::default()).await?;
    if let Some(event) = scoped_stream.next().await {
        println!("scoped event: {event:?}");
    }

    Ok(())
}
