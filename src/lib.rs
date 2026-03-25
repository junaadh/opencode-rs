//! Rust SDK for the OpenCode HTTP API.
//!
//! This crate provides:
//! - [`OpenCode`] for all API operations from `spec.json`.
//! - Strongly-typed IDs in [`ids`].
//! - API models in [`types`].
//! - A unified error type in [`Error`].
//!
//! # Example
//! ```no_run
//! use opencode_rs::{OpenCode, RequestContext};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let client = OpenCode::new("http://127.0.0.1:53393");
//! let _health = client.health().await?;
//! let _projects = client.project_list(RequestContext::default()).await?;
//! # Ok(())
//! # }
//! ```

pub mod client;
pub mod error;
pub mod ids;
pub mod types;

pub use client::OpenCode;
pub use error::{Error, Result};
pub use ids::*;
pub use types::*;
