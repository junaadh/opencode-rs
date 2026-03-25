# opencode-rs

Unofficial Rust SDK for the OpenCode HTTP API.

## Status

- Crate version: `0.1.0`
- OpenCode spec version: `0.0.3` (from `spec.json`)
- API surface: generated/implemented against the full current OpenAPI path set

## Install

```toml
[dependencies]
opencode-rs = { git = "https://github.com/junaadh/opencode-rs.git" }
```

## Quick Start

```rust
use opencode_rs::{OpenCode, RequestContext};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = OpenCode::new("http://127.0.0.1:53393");

    let health = client.health().await?;
    println!("health: {health:?}");

    let sessions = client
        .session_list(RequestContext::default(), Some(true), None, None, Some(5))
        .await?;
    println!("sessions: {}", sessions.len());

    Ok(())
}
```

## Examples

- `cargo run --example basic`
- `cargo run --example events`

See `examples/README.md` for details.

## Notes

- This crate is library-only.
- No hidden state/cache is used in the client layer.
- Endpoints and payloads are modeled to stay close to the OpenCode spec.
