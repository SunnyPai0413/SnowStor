//! SnowStor v0.1 RESTful API server supporting HTTP/1.1, HTTP/2 (h2c + TLS ALPN), and HTTP/3 (QUIC).

pub mod dto;
pub mod error;
pub mod router;
pub mod server;
pub mod tls;

pub use dto::*;
pub use error::{ApiError, ErrorBody, ErrorResponse};
pub use router::{build_router, AppState};
pub use server::{RunningServer, ServerBindConfig, ServerError};
pub use tls::{install_crypto_provider, TlsError, TlsMaterial};
