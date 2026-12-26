//! Plain HTTP server binding for the read-only SnowStor API.

use std::net::SocketAddr;

use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::router::{build_router, AppState};

/// Configuration for binding the plain HTTP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerBindConfig {
    /// Plain HTTP bind address (`127.0.0.1:8080` by default).
    pub http_bind: String,
}

impl Default for ServerBindConfig {
    fn default() -> Self {
        Self {
            http_bind: "127.0.0.1:8080".to_string(),
        }
    }
}

impl ServerBindConfig {
    /// Create a bind configuration with the given HTTP bind address.
    pub fn new(http_bind: impl Into<String>) -> Self {
        Self {
            http_bind: http_bind.into(),
        }
    }
}

/// Errors produced while starting the plain HTTP server.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// Network listener bind or socket configuration failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The server was started outside an active Tokio runtime.
    #[error("no active Tokio runtime for server startup")]
    NoRuntime,
}

/// Handle to a running plain HTTP server.
pub struct RunningServer {
    /// Bound HTTP listener address.
    pub http_addr: SocketAddr,
    shutdown_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
}

impl RunningServer {
    /// Bind the configured HTTP listener and spawn the accept loop.
    ///
    /// Must be called from within a Tokio runtime context.
    pub fn start(state: AppState, config: ServerBindConfig) -> Result<Self, ServerError> {
        let handle = tokio::runtime::Handle::try_current().map_err(|_| ServerError::NoRuntime)?;
        let std_listener = std::net::TcpListener::bind(&config.http_bind)?;
        std_listener.set_nonblocking(true)?;
        let http_addr = std_listener.local_addr()?;
        let listener = {
            let _guard = handle.enter();
            TcpListener::from_std(std_listener)?
        };
        let router = build_router(state);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let task = handle.spawn(async move {
            let shutdown_signal = async move {
                loop {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            };
            if let Err(err) = axum::serve(listener, router)
                .with_graceful_shutdown(shutdown_signal)
                .await
            {
                tracing::warn!(error = %err, "HTTP server ended with error");
            }
        });
        Ok(Self {
            http_addr,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }

    /// Cleanly stop the accept loop and wait for it to finish.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
    }
}
