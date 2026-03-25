//! Error types for the OpenCode SDK.

use std::fmt;

/// Unified error type returned by this crate.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Underlying HTTP transport error from `reqwest`.
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    /// Invalid strongly-typed ID.
    #[error("Invalid {resource} ID: {id}")]
    InvalidId { resource: &'static str, id: String },

    /// HTTP 400 response.
    #[error("Bad request: {0}")]
    BadRequest(String),

    /// HTTP 404 response.
    #[error("Resource not found: {0}")]
    NotFound(String),

    /// HTTP 401 response.
    #[error("Unauthorized: {0}")]
    Unauthorized(String),

    /// HTTP 403 response.
    #[error("Forbidden: {0}")]
    Forbidden(String),

    /// HTTP 500 response.
    #[error("Internal server error: {0}")]
    InternalServerError(String),

    /// Any other API error response.
    #[error("API error: {message}")]
    Api { message: String },

    /// JSON serialization failed.
    #[error("Serialization error: {0}")]
    Serialization(String),

    /// JSON deserialization failed.
    #[error("Deserialization error: {0}")]
    Deserialization(String),

    /// Server-sent-events stream parse/transport error.
    #[error("SSE error: {0}")]
    Sse(String),
}

/// Convenience result type used across this crate.
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// Creates an [`Error::InvalidId`] error.
    pub fn invalid_id<T: fmt::Display>(resource: &'static str, id: T) -> Self {
        Self::InvalidId {
            resource,
            id: id.to_string(),
        }
    }
}

impl serde::de::Error for Error {
    fn custom<T>(msg: T) -> Self
    where
        T: fmt::Display,
    {
        Self::Deserialization(msg.to_string())
    }
}

impl serde::ser::Error for Error {
    fn custom<T>(msg: T) -> Self
    where
        T: fmt::Display,
    {
        Self::Serialization(msg.to_string())
    }
}
