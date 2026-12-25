//! Multi-protocol server bindings: HTTP/1.1 + h2c over plaintext TCP, HTTP/1.1
//! + HTTP/2 ALPN over TLS TCP, and HTTP/3 over QUIC UDP.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::header::HeaderName;
use axum::http::{HeaderValue, Request};
use axum::response::Response;
use axum::Router;
use bytes::{Buf, Bytes};
use http_body_util::BodyExt;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

use crate::router::{build_router, AppState, PAYLOAD_TOO_LARGE_MARKER};
use crate::tls::{TlsError, TlsMaterial};

/// Configuration for binding the multi-protocol server.
#[derive(Debug, Clone)]
pub struct ServerBindConfig {
    /// Plaintext HTTP/1.1 + h2c bind address.
    pub http_bind: String,
    /// Optional TLS (HTTPS HTTP/1.1 + HTTP/2 ALPN + UDP HTTP/3) bind address.
    pub tls_bind: Option<String>,
    /// Optional TLS certificate PEM path; `None` auto-generates an ephemeral cert.
    pub tls_cert_path: Option<PathBuf>,
    /// Optional TLS private key PEM path; `None` auto-generates an ephemeral key.
    pub tls_key_path: Option<PathBuf>,
    /// Whether to bind UDP HTTP/3 on the same port as the TLS listener.
    pub enable_h3: bool,
}

impl Default for ServerBindConfig {
    fn default() -> Self {
        Self {
            http_bind: "[::]:8080".to_string(),
            tls_bind: None,
            tls_cert_path: None,
            tls_key_path: None,
            enable_h3: false,
        }
    }
}

impl ServerBindConfig {
    /// Create a bind configuration with the given plaintext HTTP bind address.
    pub fn new(http_bind: impl Into<String>) -> Self {
        Self {
            http_bind: http_bind.into(),
            ..Self::default()
        }
    }

    /// Enable TLS on `tls_bind`, optionally using explicit certificate/key paths.
    pub fn with_tls(
        mut self,
        tls_bind: impl Into<String>,
        cert_path: Option<PathBuf>,
        key_path: Option<PathBuf>,
    ) -> Self {
        self.tls_bind = Some(tls_bind.into());
        self.tls_cert_path = cert_path;
        self.tls_key_path = key_path;
        self
    }

    /// Enable or disable HTTP/3 over QUIC on the TLS port.
    pub fn with_h3(mut self, enable_h3: bool) -> Self {
        self.enable_h3 = enable_h3;
        self
    }
}

/// Errors produced while starting the multi-protocol server.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// Network listener bind failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// TLS certificate/key loading or configuration failure.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// HTTP/3 was requested without a TLS listener.
    #[error("HTTP/3 requires TLS to be enabled")]
    H3RequiresTls,
}

/// Handle to a running multi-protocol server.
pub struct RunningServer {
    /// Bound plaintext HTTP/1.1 + h2c listener address.
    pub http_addr: SocketAddr,
    /// Bound TLS HTTPS listener address, when enabled.
    pub tls_addr: Option<SocketAddr>,
    /// Bound UDP HTTP/3 address, when enabled.
    pub h3_addr: Option<SocketAddr>,
    /// Ephemeral or loaded TLS certificate PEM, when TLS is enabled.
    pub tls_cert_pem: Option<String>,
    shutdown_tx: Option<watch::Sender<bool>>,
    accept_tasks: Vec<JoinHandle<()>>,
}

impl RunningServer {
    /// Bind all configured listeners and spawn their accept loops.
    pub async fn start(mut state: AppState, config: ServerBindConfig) -> Result<Self, ServerError> {
        let http_listener = TcpListener::bind(&config.http_bind).await?;
        let http_addr = http_listener.local_addr()?;

        let mut tls_material: Option<TlsMaterial> = None;
        let mut tls_listener: Option<TcpListener> = None;
        let mut tls_acceptor: Option<TlsAcceptor> = None;
        let mut tls_addr: Option<SocketAddr> = None;
        let mut quic_endpoint: Option<quinn::Endpoint> = None;
        let mut h3_addr: Option<SocketAddr> = None;
        let mut alt_svc: Option<String> = None;

        if let Some(tls_bind) = config.tls_bind.as_deref() {
            let material = TlsMaterial::load(
                config.tls_cert_path.as_deref(),
                config.tls_key_path.as_deref(),
            )?;
            let tcp_config = material.build_tcp_server_config()?;
            let listener = TcpListener::bind(tls_bind).await?;
            let addr = listener.local_addr()?;
            let acceptor = TlsAcceptor::from(Arc::new(tcp_config));

            if config.enable_h3 {
                let quic_config = material.build_quic_server_config()?;
                let endpoint = quinn::Endpoint::server(quic_config, addr)?;
                h3_addr = Some(endpoint.local_addr()?);
                quic_endpoint = Some(endpoint);
                alt_svc = Some(format!("h3=\":{}\"; ma=86400", addr.port()));
            }

            tls_addr = Some(addr);
            tls_listener = Some(listener);
            tls_acceptor = Some(acceptor);
            tls_material = Some(material);
        } else if config.enable_h3 {
            return Err(ServerError::H3RequiresTls);
        }

        state.http_addr = http_addr;
        state.tls_addr = tls_addr;
        state.h3_port = h3_addr.map(|addr| addr.port());
        let tls_cert_pem = tls_material
            .as_ref()
            .map(|material| material.cert_pem.clone());

        let h3_max_blob_bytes = state.max_blob_bytes;
        let request_timeout = Duration::from_secs(state.request_timeout_secs.max(1));
        let router = build_router(state);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut accept_tasks = Vec::new();

        {
            let plain_router = router.clone();
            let plain_shutdown = shutdown_rx.clone();
            accept_tasks.push(tokio::spawn(async move {
                serve_plain_tcp(http_listener, plain_router, plain_shutdown).await;
            }));
        }

        if let (Some(listener), Some(acceptor)) = (tls_listener, tls_acceptor) {
            let tls_router = if let Some(header) = alt_svc.as_deref() {
                let header = HeaderValue::from_str(header)
                    .map_err(|err| ServerError::Tls(TlsError::Rustls(err.to_string())))?;
                router.clone().layer(axum::middleware::map_response(
                    move |mut response: Response| {
                        let header = header.clone();
                        async move {
                            response
                                .headers_mut()
                                .insert(HeaderName::from_static("alt-svc"), header);
                            response
                        }
                    },
                ))
            } else {
                router.clone()
            };
            let tls_shutdown = shutdown_rx.clone();
            accept_tasks.push(tokio::spawn(async move {
                serve_tls_tcp(listener, acceptor, tls_router, tls_shutdown).await;
            }));
        }

        if let Some(endpoint) = quic_endpoint {
            let h3_router = router.clone();
            let h3_shutdown = shutdown_rx.clone();
            let alt_svc_header = alt_svc
                .as_deref()
                .and_then(|value| HeaderValue::from_str(value).ok());
            accept_tasks.push(tokio::spawn(async move {
                serve_h3(
                    endpoint,
                    h3_router,
                    alt_svc_header,
                    h3_shutdown,
                    h3_max_blob_bytes,
                    request_timeout,
                )
                .await;
            }));
        }

        Ok(Self {
            http_addr,
            tls_addr,
            h3_addr,
            tls_cert_pem,
            shutdown_tx: Some(shutdown_tx),
            accept_tasks,
        })
    }

    /// Cleanly stop all accept loops and connection tasks.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        for handle in self.accept_tasks.drain(..) {
            let _ = handle.await;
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

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn serve_plain_tcp(
    listener: TcpListener,
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => break,
            res = listener.accept() => {
                match res {
                    Ok((stream, _peer)) => {
                        let router = router.clone();
                        let conn_shutdown = shutdown.clone();
                        connections.spawn(async move {
                            serve_hyper_io(stream, router, conn_shutdown).await;
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "plaintext TCP accept failed");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            Some(res) = connections.join_next(), if !connections.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "plaintext connection task failed");
                }
            }
        }
    }
    connections.shutdown().await;
}

async fn serve_tls_tcp(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => break,
            res = listener.accept() => {
                match res {
                    Ok((stream, _peer)) => {
                        let acceptor = acceptor.clone();
                        let router = router.clone();
                        let conn_shutdown = shutdown.clone();
                        connections.spawn(async move {
                            match acceptor.accept(stream).await {
                                Ok(tls_stream) => {
                                    serve_hyper_io(tls_stream, router, conn_shutdown).await;
                                }
                                Err(err) => {
                                    tracing::debug!(error = %err, "TLS handshake failed");
                                }
                            }
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "TLS TCP accept failed");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            Some(res) = connections.join_next(), if !connections.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "TLS connection task failed");
                }
            }
        }
    }
    connections.shutdown().await;
}

async fn serve_hyper_io<I>(io: I, router: Router, mut shutdown: watch::Receiver<bool>)
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(io);
    let service = TowerToHyperService::new(router);
    let builder = auto::Builder::new(TokioExecutor::new());
    let conn = builder.serve_connection(io, service);
    tokio::pin!(conn);
    tokio::select! {
        res = conn.as_mut() => {
            if let Err(err) = res {
                tracing::debug!(error = %err, "HTTP connection ended with error");
            }
        }
        _ = wait_for_shutdown(&mut shutdown) => {
            conn.as_mut().graceful_shutdown();
            if let Err(err) = conn.await {
                tracing::debug!(error = %err, "HTTP connection shutdown error");
            }
        }
    }
}

async fn serve_h3(
    endpoint: quinn::Endpoint,
    router: Router,
    alt_svc: Option<HeaderValue>,
    mut shutdown: watch::Receiver<bool>,
    max_blob_bytes: u64,
    request_timeout: Duration,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => break,
            incoming = endpoint.accept() => {
                match incoming {
                    Some(incoming) => {
                        let router = router.clone();
                        let alt_svc = alt_svc.clone();
                        let conn_shutdown = shutdown.clone();
                        connections.spawn(async move {
                            match incoming.await {
                                Ok(conn) => {
                                    serve_h3_connection(
                                        conn,
                                        router,
                                        alt_svc,
                                        conn_shutdown,
                                        max_blob_bytes,
                                        request_timeout,
                                    )
                                    .await;
                                }
                                Err(err) => {
                                    tracing::debug!(error = %err, "QUIC connection handshake failed");
                                }
                            }
                        });
                    }
                    None => break,
                }
            }
            Some(res) = connections.join_next(), if !connections.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "HTTP/3 connection task failed");
                }
            }
        }
    }
    connections.shutdown().await;
    endpoint.close(quinn::VarInt::from_u32(0), b"server shutdown");
    let _ = tokio::time::timeout(Duration::from_secs(1), endpoint.wait_idle()).await;
}

async fn serve_h3_connection(
    conn: quinn::Connection,
    router: Router,
    alt_svc: Option<HeaderValue>,
    mut shutdown: watch::Receiver<bool>,
    max_blob_bytes: u64,
    request_timeout: Duration,
) {
    let h3_conn = h3::server::Connection::<h3_quinn::Connection, Bytes>::new(
        h3_quinn::Connection::new(conn.clone()),
    )
    .await;
    let mut h3_conn = match h3_conn {
        Ok(conn) => conn,
        Err(err) => {
            tracing::debug!(error = %err, "failed to start HTTP/3 connection");
            conn.close(quinn::VarInt::from_u32(0), b"h3 init failed");
            return;
        }
    };

    let mut streams = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => break,
            accepted = h3_conn.accept() => {
                match accepted {
                    Ok(Some(resolver)) => {
                        let router = router.clone();
                        let alt_svc = alt_svc.clone();
                        streams.spawn(async move {
                            if let Err(err) = handle_h3_request(
                                resolver,
                                router,
                                alt_svc,
                                max_blob_bytes,
                                request_timeout,
                            )
                            .await
                            {
                                tracing::debug!(error = %err, "HTTP/3 request failed");
                            }
                        });
                    }
                    Ok(None) => break,
                    Err(err) => {
                        tracing::debug!(error = %err, "HTTP/3 accept failed");
                        break;
                    }
                }
            }
            Some(res) = streams.join_next(), if !streams.is_empty() => {
                if let Err(err) = res {
                    tracing::debug!(error = %err, "HTTP/3 stream task failed");
                }
            }
        }
    }
    streams.shutdown().await;
    let _ = h3_conn.shutdown(0).await;
    conn.close(quinn::VarInt::from_u32(0), b"connection closed");
}

/// Whether an HTTP/3 request is a streaming blob transfer or a long-running
/// administrative operation that must not be bounded by a single wall-clock
/// whole-request timeout.
fn is_long_running_h3_request(method: &http::Method, path: &str) -> bool {
    match path {
        "/v1/blobs" | "/v1/gc" | "/v1/scrub" => *method == http::Method::POST,
        _ => {
            path.starts_with("/v1/blobs/")
                && (*method == http::Method::PUT || *method == http::Method::GET)
        }
    }
}

async fn handle_h3_request(
    resolver: h3::server::RequestResolver<h3_quinn::Connection, Bytes>,
    router: Router,
    alt_svc: Option<HeaderValue>,
    max_blob_bytes: u64,
    request_timeout: Duration,
) -> Result<(), String> {
    let (req, stream) = tokio::time::timeout(request_timeout, resolver.resolve_request())
        .await
        .map_err(|_| "HTTP/3 request header timeout".to_string())?
        .map_err(|err| err.to_string())?;
    let (parts, _) = req.into_parts();
    let is_long_running = is_long_running_h3_request(&parts.method, parts.uri.path());
    let (mut send_stream, mut recv_stream) = stream.split();

    let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(16);
    let reader = tokio::spawn(async move {
        let mut total: u64 = 0;
        loop {
            // Per-chunk inactivity timeout: active long-running uploads keep
            // flowing indefinitely, while stalled streams fail cleanly.
            let next = match tokio::time::timeout(request_timeout, recv_stream.recv_data()).await {
                Ok(next) => next,
                Err(_) => {
                    let _ = tx
                        .send(Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "HTTP/3 request body read timed out",
                        )))
                        .await;
                    break;
                }
            };
            match next {
                Ok(Some(mut chunk)) => {
                    let remaining = chunk.remaining();
                    if remaining == 0 {
                        continue;
                    }
                    let bytes = chunk.copy_to_bytes(remaining);
                    let exceeded = match total.checked_add(bytes.len() as u64) {
                        Some(next) => next > max_blob_bytes,
                        None => true,
                    };
                    if exceeded {
                        let _ = tx
                            .send(Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!(
                                    "{PAYLOAD_TOO_LARGE_MARKER}: limit is {max_blob_bytes} bytes"
                                ),
                            )))
                            .await;
                        break;
                    }
                    total += bytes.len() as u64;
                    if tx.send(Ok(bytes)).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    let _ = tx.send(Err(std::io::Error::other(err.to_string()))).await;
                    break;
                }
            }
        }
    });

    let body = Body::from_stream(futures::stream::poll_fn(move |cx| rx.poll_recv(cx)));

    let mut builder = Request::builder()
        .method(parts.method)
        .uri(parts.uri)
        .version(http::Version::HTTP_3);
    for (name, value) in parts.headers.iter() {
        builder = builder.header(name.clone(), value.clone());
    }
    let axum_request = builder.body(body).map_err(|err| err.to_string())?;

    let exchange = async {
        let response = match router.oneshot(axum_request).await {
            Ok(response) => response,
            Err(infallible) => match infallible {},
        };

        let (mut response_parts, response_body) = response.into_parts();
        if let Some(alt_svc) = alt_svc {
            response_parts
                .headers
                .insert(HeaderName::from_static("alt-svc"), alt_svc);
        }

        send_stream
            .send_response(http::Response::from_parts(response_parts, ()))
            .await
            .map_err(|err| err.to_string())?;

        let mut body = response_body;
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|err| err.to_string())?;
            if let Ok(data) = frame.into_data() {
                if !data.is_empty() {
                    send_stream
                        .send_data(data)
                        .await
                        .map_err(|err| err.to_string())?;
                }
            }
        }
        send_stream.finish().await.map_err(|err| err.to_string())?;
        Ok::<(), String>(())
    };

    let send_result = if is_long_running {
        exchange.await
    } else {
        match tokio::time::timeout(request_timeout, exchange).await {
            Ok(inner) => inner,
            Err(_) => Err("HTTP/3 response timeout".to_string()),
        }
    };

    reader.abort();
    send_result
}
