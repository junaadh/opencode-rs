//! Basic SDK usage against an OpenCode server.
//!
//! Run with:
//! `OPEN_CODE_URL=http://127.0.0.1:53393 cargo run --example basic`

use opencode_rs::{OpenCode, RequestContext};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base_url = std::env::var("OPEN_CODE_URL")
        .expect("OPEN_CODE_URL env variable not found");

    let client = OpenCode::new(base_url);

    let health = client.health().await?;
    println!("health: {health:?}");

    let context = RequestContext::default();

    let project = client.project_current(context).await?;
    println!("current project: {} ({})", project.id, project.worktree);

    let sessions = client
        .session_list(context, Some(true), None, None, Some(5))
        .await?;
    println!("root sessions (up to 5): {}", sessions.len());

    let commands = client.command_list(context).await?;
    println!("registered commands: {}", commands.len());

    Ok(())
}
