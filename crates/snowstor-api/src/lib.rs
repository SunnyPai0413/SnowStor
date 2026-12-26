//! SnowStor read-only HTTP / WebDAV API server.
//!
//! The service exposes only read-only endpoints over plain HTTP:
//!
//! * `GET /v1/health` — health, storage path accessibility, SQLite schema
//!   version, and active vector backend.
//! * `GET /v1/ai/search?q=&limit=` — FTS5 semantic search.
//! * `POST /v1/ai/search/vector` — read-only vector similarity search.
//! * `/{tree_name}/...` — strictly read-only WebDAV (`OPTIONS`, `PROPFIND`,
//!   `GET` with HTTP `Range`, and `HEAD`). All write methods return `405`.
//!
//! There is intentionally no TLS, HTTP/3/QUIC, upload, dedup, multipart
//! resumable upload, Derive/Flake/Inbox/Spool endpoint, or authentication in
//! this crate.

pub mod dto;
pub mod error;
pub mod router;
pub mod server;

pub use dto::*;
pub use error::{ApiError, ErrorBody, ErrorResponse};
pub use router::{build_router, AppState};
pub use server::{RunningServer, ServerBindConfig, ServerError};
