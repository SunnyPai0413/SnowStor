//! Multi-protocol client for the SnowStor REST API.
//!
//! Supports HTTP/1.1, HTTP/2 cleartext (h2c), HTTP/2 over TLS ALPN, and real
//! QUIC HTTP/3 with custom CA certificate verification or explicit insecure
//! mode.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use bytes::{Buf, Bytes, BytesMut};
use clap::ValueEnum;
use futures::StreamExt;
use http::{Method, Request};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use snowstor_api::dto::*;
use snowstor_api::{install_crypto_provider, ErrorResponse};
use snowstor_core::{sha256_bytes, BlobKey, FsTree, Manifest, SnowFlake, SnowPath, TreeKey};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use url::{Host, Url};

/// Transport protocol mode used by [`SnowClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProtocolMode {
    /// HTTPS uses TLS ALPN (HTTP/2 / HTTP/1.1); plaintext HTTP uses HTTP/1.1.
    #[value(name = "auto")]
    Auto,
    /// Plaintext HTTP/1.1 over TCP.
    #[value(name = "http1")]
    Http1,
    /// Plaintext HTTP/2 prior knowledge (h2c) over TCP.
    #[value(name = "h2c")]
    H2c,
    /// HTTP/2 over TLS ALPN.
    #[value(name = "h2")]
    H2,
    /// HTTP/3 over QUIC UDP.
    #[value(name = "h3")]
    H3,
}

impl std::fmt::Display for ProtocolMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::Http1 => "http1",
            Self::H2c => "h2c",
            Self::H2 => "h2",
            Self::H3 => "h3",
        })
    }
}

/// Configuration for a [`SnowClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    /// API endpoint base URL (for example `http://127.0.0.1:8080`).
    pub endpoint: String,
    /// Transport protocol mode.
    pub protocol: ProtocolMode,
    /// Optional PEM-encoded CA certificate used to verify TLS/QUIC peers.
    pub ca_cert_pem: Option<Vec<u8>>,
    /// Explicitly skip TLS certificate verification (dangerous).
    pub insecure_skip_verify: bool,
}

impl ClientConfig {
    /// Create a client configuration with `Auto` protocol and no custom CA.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            protocol: ProtocolMode::Auto,
            ca_cert_pem: None,
            insecure_skip_verify: false,
        }
    }

    /// Set the transport protocol mode.
    pub fn with_protocol(mut self, protocol: ProtocolMode) -> Self {
        self.protocol = protocol;
        self
    }

    /// Set the PEM-encoded CA certificate.
    pub fn with_ca_cert_pem(mut self, ca_cert_pem: Vec<u8>) -> Self {
        self.ca_cert_pem = Some(ca_cert_pem);
        self
    }

    /// Enable or disable explicit certificate verification bypass.
    pub fn with_insecure_skip_verify(mut self, insecure: bool) -> Self {
        self.insecure_skip_verify = insecure;
        self
    }
}

/// Negotiated response metadata returned by health/probe calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseMeta {
    /// HTTP status code.
    pub status: u16,
    /// Negotiated HTTP protocol version (for example `HTTP/1.1`, `HTTP/2`, `HTTP/3`).
    pub version: String,
    /// Optional `Alt-Svc` response header value.
    pub alt_svc: Option<String>,
}

/// Errors produced by [`SnowClient`].
#[derive(Debug, Error)]
pub enum ClientError {
    /// Transport-level failure (connection, TLS, QUIC, or HTTP framing).
    #[error("HTTP transport error: {0}")]
    Transport(String),
    /// Non-success API response with parsed error code/message when available.
    #[error("server returned status {status} ({code}): {message}")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Stable machine-readable error code.
        code: String,
        /// Human-readable error message.
        message: String,
    },
    /// Client-side digest or integrity verification failure.
    #[error("integrity error: {0}")]
    Integrity(String),
    /// JSON serialization/deserialization failure.
    #[error("serialization error: {0}")]
    Serialization(String),
    /// Invalid client configuration.
    #[error("invalid client configuration: {0}")]
    Config(String),
    /// Local I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Core domain validation failure.
    #[error("core error: {0}")]
    Core(#[from] snowstor_core::CoreError),
}

impl ClientError {
    /// Return the HTTP status code when this error came from an API response.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// Return the stable API error code when this error came from an API response.
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Api { code, .. } => Some(code.as_str()),
            _ => None,
        }
    }

    /// Return whether the server reported that the sidecar is disabled.
    pub fn is_sidecar_disabled(&self) -> bool {
        matches!(
            self,
            Self::Api { status: 501, code, .. } if code == "sidecar_disabled"
        )
    }
}

/// Convenience result alias for client operations.
pub type ClientResult<T> = Result<T, ClientError>;

struct RawResponse {
    status: u16,
    version: String,
    alt_svc: Option<String>,
    content_length: Option<u64>,
    body: Bytes,
}

/// A connected HTTP/3 client session with its QUIC driver task.
struct H3Connection {
    endpoint: quinn::Endpoint,
    send_request: h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    driver: JoinHandle<()>,
}

impl Drop for H3Connection {
    fn drop(&mut self) {
        self.driver.abort();
        self.endpoint
            .close(quinn::VarInt::from_u32(0), b"client closed");
    }
}

struct H3State {
    lookup_host: String,
    target_port: u16,
    authority: String,
    base_path: String,
    server_name: String,
    client_config: quinn::ClientConfig,
    conn: Mutex<Option<H3Connection>>,
}

enum Transport {
    Reqwest(reqwest::Client),
    H3(Box<H3State>),
}

/// Multi-protocol SnowStor REST API client.
pub struct SnowClient {
    config: ClientConfig,
    base: Url,
    transport: Transport,
}

impl SnowClient {
    /// Build a new client from configuration.
    pub fn new(config: ClientConfig) -> ClientResult<Self> {
        let parsed = Url::parse(&config.endpoint).map_err(|err| {
            ClientError::Config(format!("invalid endpoint `{}`: {err}", config.endpoint))
        })?;
        if parsed.host().is_none() {
            return Err(ClientError::Config(format!(
                "endpoint `{}` has no host",
                config.endpoint
            )));
        }
        if matches!(config.protocol, ProtocolMode::H2 | ProtocolMode::H3)
            && parsed.scheme() != "https"
        {
            return Err(ClientError::Config(format!(
                "protocol {} requires an https:// endpoint",
                config.protocol
            )));
        }

        let transport = match config.protocol {
            ProtocolMode::H3 => Transport::H3(Box::new(build_h3_state(&config, &parsed)?)),
            _ => Transport::Reqwest(build_reqwest_client(&config, &parsed)?),
        };

        Ok(Self {
            config,
            base: parsed,
            transport,
        })
    }

    /// Build a client from an endpoint URL and protocol mode.
    pub fn from_endpoint(
        endpoint: impl Into<String>,
        protocol: ProtocolMode,
    ) -> ClientResult<Self> {
        Self::new(ClientConfig::new(endpoint).with_protocol(protocol))
    }

    /// Return the client configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// Return the configured endpoint string.
    pub fn endpoint(&self) -> &str {
        &self.config.endpoint
    }

    fn validate_response_version(&self, version: http::Version) -> ClientResult<()> {
        if self.config.protocol == ProtocolMode::H2 && version != http::Version::HTTP_2 {
            return Err(ClientError::Transport(format!(
                "protocol mode h2 expected an HTTP/2 response, but server negotiated {}",
                version_string(version)
            )));
        }
        Ok(())
    }

    // ---------------------------------------------------------------------
    // Low-level request helpers
    // ---------------------------------------------------------------------

    async fn send_raw(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<Bytes>,
        content_type: Option<&str>,
    ) -> ClientResult<RawResponse> {
        match &self.transport {
            Transport::Reqwest(client) => {
                let url = format!(
                    "{}{}",
                    self.base.as_str().trim_end_matches('/'),
                    path_and_query
                );
                let mut request = client.request(method, url);
                if let Some(content_type) = content_type {
                    request = request.header(CONTENT_TYPE, content_type);
                }
                if let Some(body) = body {
                    request = request.body(body);
                }
                let response = request
                    .send()
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
                self.validate_response_version(response.version())?;
                reqwest_response_to_raw(response).await
            }
            Transport::H3(state) => {
                self.send_h3(state, method, path_and_query, body, content_type)
                    .await
            }
        }
    }

    async fn send_h3(
        &self,
        state: &H3State,
        method: Method,
        path_and_query: &str,
        body: Option<Bytes>,
        content_type: Option<&str>,
    ) -> ClientResult<RawResponse> {
        let retryable = h3_request_is_retryable(&method, path_and_query);
        let max_attempts = if retryable { 2 } else { 1 };
        let mut guard = state.conn.lock().await;
        let mut last_error: Option<ClientError> = None;
        for attempt in 0..max_attempts {
            if guard.is_none() {
                match connect_h3(state).await {
                    Ok(connection) => *guard = Some(connection),
                    Err(err) => return Err(err),
                }
            }
            let connection = guard
                .as_mut()
                .expect("HTTP/3 connection was just established");
            match h3_roundtrip(
                connection,
                state,
                method.clone(),
                path_and_query,
                body.clone(),
                content_type,
            )
            .await
            {
                Ok(response) => return Ok(response),
                Err(err) => {
                    last_error = Some(err);
                    if let Some(old) = guard.take() {
                        drop(old);
                    }
                    if attempt + 1 >= max_attempts {
                        break;
                    }
                }
            }
        }
        Err(last_error
            .unwrap_or_else(|| ClientError::Transport("HTTP/3 request failed".to_string())))
    }

    // ---------------------------------------------------------------------
    // Health / probe
    // ---------------------------------------------------------------------

    /// Fetch `/v1/health` together with negotiated protocol metadata.
    pub async fn health_with_meta(&self) -> ClientResult<(HealthResponse, ResponseMeta)> {
        let response = self.send_raw(Method::GET, "/v1/health", None, None).await?;
        let meta = ResponseMeta {
            status: response.status,
            version: response.version.clone(),
            alt_svc: response.alt_svc.clone(),
        };
        let health: HealthResponse = decode_json(&response)?;
        Ok((health, meta))
    }

    /// Fetch `/v1/health`.
    pub async fn health(&self) -> ClientResult<HealthResponse> {
        let (health, _meta) = self.health_with_meta().await?;
        Ok(health)
    }

    /// Probe `/v1/health` and return only the negotiated response metadata.
    pub async fn probe(&self) -> ClientResult<ResponseMeta> {
        let (_health, meta) = self.health_with_meta().await?;
        Ok(meta)
    }

    // ---------------------------------------------------------------------
    // Blobs
    // ---------------------------------------------------------------------

    /// Upload a blob with a precomputed content-addressed key.
    pub async fn put_blob(
        &self,
        blob_key: &BlobKey,
        data: Bytes,
    ) -> ClientResult<BlobUploadResult> {
        let path = format!("/v1/blobs/{}", encode_component(blob_key.as_str()));
        let response = self
            .send_raw(
                Method::PUT,
                &path,
                Some(data),
                Some("application/octet-stream"),
            )
            .await?;
        decode_json(&response)
    }

    /// Stream a local file to `/v1/blobs/{blob_key}` in 64 KiB chunks.
    ///
    /// HTTP/1.1, h2c, and HTTP/2 use `reqwest::Body::wrap_stream` with an exact
    /// `Content-Length`; HTTP/3 sends chunked `send_data` frames. The server
    /// verifies the bytes against `blob_key` and performs conditional
    /// `If-None-Match: *` deduplication with integrity verification.
    pub async fn put_blob_file(
        &self,
        blob_key: &BlobKey,
        path: &Path,
    ) -> ClientResult<BlobUploadResult> {
        let request_path = format!("/v1/blobs/{}", encode_component(blob_key.as_str()));
        match &self.transport {
            Transport::Reqwest(client) => {
                let file = tokio::fs::File::open(path).await?;
                let size = file.metadata().await?.len();
                let stream = file_chunk_stream(file);
                let body = reqwest::Body::wrap_stream(stream);
                let url = format!(
                    "{}{}",
                    self.base.as_str().trim_end_matches('/'),
                    request_path
                );
                let response = client
                    .request(Method::PUT, url)
                    .header(CONTENT_TYPE, "application/octet-stream")
                    .header(CONTENT_LENGTH, size.to_string())
                    .body(body)
                    .send()
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
                self.validate_response_version(response.version())?;
                let raw = reqwest_response_to_raw(response).await?;
                decode_json(&raw)
            }
            Transport::H3(state) => {
                let mut guard = state.conn.lock().await;
                let mut last_error: Option<ClientError> = None;
                for attempt in 0..2 {
                    if guard.is_none() {
                        match connect_h3(state).await {
                            Ok(connection) => *guard = Some(connection),
                            Err(err) => return Err(err),
                        }
                    }
                    let connection = guard
                        .as_mut()
                        .expect("HTTP/3 connection was just established");
                    match h3_put_blob_file(connection, state, &request_path, path).await {
                        Ok(response) => return decode_json(&response),
                        Err(err) => {
                            last_error = Some(err);
                            if let Some(old) = guard.take() {
                                drop(old);
                            }
                            if attempt + 1 >= 2 {
                                break;
                            }
                        }
                    }
                }
                Err(last_error.unwrap_or_else(|| {
                    ClientError::Transport("HTTP/3 blob upload failed".to_string())
                }))
            }
        }
    }

    /// Stream a blob from `/v1/blobs/{blob_key}` directly into `file` while
    /// verifying its SHA-256 digest incrementally.
    ///
    /// Returns the number of bytes written. The caller is responsible for
    /// unlinking or discarding the file if an integrity error is returned.
    pub async fn download_blob_to_file(
        &self,
        blob_key: &BlobKey,
        file: &mut tokio::fs::File,
    ) -> ClientResult<u64> {
        let request_path = format!("/v1/blobs/{}", encode_component(blob_key.as_str()));
        match &self.transport {
            Transport::Reqwest(client) => {
                let url = format!(
                    "{}{}",
                    self.base.as_str().trim_end_matches('/'),
                    request_path
                );
                let response = client
                    .request(Method::GET, url)
                    .send()
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
                self.validate_response_version(response.version())?;
                let status = response.status().as_u16();
                if !(200..300).contains(&status) {
                    let raw = reqwest_response_to_raw(response).await?;
                    check_status(&raw)?;
                    return Err(ClientError::Api {
                        status,
                        code: "http_error".to_string(),
                        message: String::new(),
                    });
                }
                let mut hasher = Sha256::new();
                let mut total = 0u64;
                let mut stream = response.bytes_stream();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.map_err(|err| ClientError::Transport(err.to_string()))?;
                    hasher.update(&chunk);
                    file.write_all(&chunk).await?;
                    total += chunk.len() as u64;
                }
                file.flush().await?;
                let actual = hex::encode(hasher.finalize());
                if actual != blob_key.hex() {
                    return Err(ClientError::Integrity(format!(
                        "blob {} digest mismatch: expected {}, actual {}",
                        blob_key.as_str(),
                        blob_key.hex(),
                        actual
                    )));
                }
                Ok(total)
            }
            Transport::H3(state) => {
                let mut guard = state.conn.lock().await;
                let mut last_error: Option<ClientError> = None;
                for attempt in 0..2 {
                    if attempt > 0 {
                        file.set_len(0).await?;
                        file.seek(std::io::SeekFrom::Start(0)).await?;
                    }
                    if guard.is_none() {
                        match connect_h3(state).await {
                            Ok(connection) => *guard = Some(connection),
                            Err(err) => return Err(err),
                        }
                    }
                    let connection = guard
                        .as_mut()
                        .expect("HTTP/3 connection was just established");
                    match h3_download_to_file(connection, state, &request_path, blob_key, file)
                        .await
                    {
                        Ok(total) => return Ok(total),
                        Err(err) => {
                            last_error = Some(err);
                            if let Some(old) = guard.take() {
                                drop(old);
                            }
                            if attempt + 1 >= 2 {
                                break;
                            }
                        }
                    }
                }
                Err(last_error.unwrap_or_else(|| {
                    ClientError::Transport("HTTP/3 blob download failed".to_string())
                }))
            }
        }
    }

    /// Upload a blob without a precomputed hash.
    pub async fn post_blob(&self, data: Bytes) -> ClientResult<BlobUploadResult> {
        let response = self
            .send_raw(
                Method::POST,
                "/v1/blobs",
                Some(data),
                Some("application/octet-stream"),
            )
            .await?;
        decode_json(&response)
    }

    /// Check whether a blob exists, returning its size when present.
    pub async fn head_blob(&self, blob_key: &BlobKey) -> ClientResult<Option<u64>> {
        let path = format!("/v1/blobs/{}", encode_component(blob_key.as_str()));
        let response = self.send_raw(Method::HEAD, &path, None, None).await?;
        if response.status == 404 {
            return Ok(None);
        }
        check_status(&response)?;
        Ok(Some(response.content_length.unwrap_or(0)))
    }

    /// Download a blob and re-verify its SHA-256 digest on the client side.
    pub async fn get_blob(&self, blob_key: &BlobKey) -> ClientResult<Bytes> {
        let path = format!("/v1/blobs/{}", encode_component(blob_key.as_str()));
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        check_status(&response)?;
        let actual = sha256_bytes(&response.body);
        if actual != *blob_key.digest() {
            return Err(ClientError::Integrity(format!(
                "blob {} digest mismatch: expected {}, actual {}",
                blob_key.as_str(),
                blob_key.hex(),
                actual.as_str()
            )));
        }
        Ok(response.body)
    }

    // ---------------------------------------------------------------------
    // Objects and DAG queries
    // ---------------------------------------------------------------------

    /// Submit a manifest to `/v1/objects`.
    pub async fn put_object(&self, manifest: &Manifest) -> ClientResult<ManifestPutResult> {
        let body = json_body(manifest)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/objects",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    /// Submit an updated manifest for an existing object, cascading through
    /// all referencing ancestors, trees, and the active flake.
    pub async fn derive_object(
        &self,
        old_snow_path: &SnowPath,
        request: &DeriveObjectRequest,
    ) -> ClientResult<CascadeUpdateResult> {
        let body = json_body(request)?;
        let path = format!(
            "/v1/objects/{}/derive",
            encode_component(old_snow_path.as_str())
        );
        let response = self
            .send_raw(Method::POST, &path, Some(body), Some("application/json"))
            .await?;
        decode_json(&response)
    }

    /// Fetch a manifest and verify both its digest and decoded name suffix
    /// match `snow_path`.
    pub async fn get_object(&self, snow_path: &SnowPath) -> ClientResult<Manifest> {
        let path = format!("/v1/objects/{}", encode_component(snow_path.as_str()));
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        let manifest: Manifest = decode_json(&response)?;
        manifest.validate()?;
        let actual = manifest.snow_path()?;
        if actual != *snow_path {
            return Err(ClientError::Integrity(format!(
                "manifest {} does not match requested snow path {} (digest or name mismatch)",
                actual.as_str(),
                snow_path.as_str()
            )));
        }
        Ok(manifest)
    }

    /// Compute the transitive closure of a snow object.
    pub async fn closure(&self, snow_path: &SnowPath) -> ClientResult<ClosureResult> {
        let path = format!(
            "/v1/objects/{}/closure",
            encode_component(snow_path.as_str())
        );
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        decode_json(&response)
    }

    /// Compute direct referrers of a snow object.
    pub async fn referrers(&self, snow_path: &SnowPath) -> ClientResult<ReferrersResponse> {
        let path = format!(
            "/v1/objects/{}/referrers",
            encode_component(snow_path.as_str())
        );
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        decode_json(&response)
    }

    // ---------------------------------------------------------------------
    // Trees
    // ---------------------------------------------------------------------

    /// Create an immutable `FsTree` snapshot.
    pub async fn create_tree(&self, request: &CreateTreeRequest) -> ClientResult<TreePutResult> {
        let body = json_body(request)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/trees",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    /// Fetch an `FsTree` snapshot as persisted bytes via
    /// `GET /v1/trees/{tree_key}?format=raw` and independently verify the
    /// SHA-256 digest and canonical JSONL against `tree_key`.
    pub async fn get_tree(&self, tree_key: &TreeKey) -> ClientResult<FsTree> {
        let path = format!("/v1/trees/{}?format=raw", tree_key.as_str());
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        check_status(&response)?;
        let actual = sha256_bytes(&response.body);
        if actual != *tree_key.digest() {
            return Err(ClientError::Integrity(format!(
                "tree {} digest mismatch: expected {}, actual {}",
                tree_key.as_str(),
                tree_key.digest().as_str(),
                actual.as_str()
            )));
        }
        FsTree::from_verified_bytes(&response.body, tree_key).map_err(|err| {
            ClientError::Integrity(format!(
                "tree {} persisted bytes failed verification: {err}",
                tree_key.as_str()
            ))
        })
    }

    /// Compute the diff between two tree snapshots.
    pub async fn diff_trees(&self, from: &TreeKey, to: &TreeKey) -> ClientResult<TreeDiff> {
        let path = format!(
            "/v1/trees/diff?from={}&to={}",
            encode_component(from.as_str()),
            encode_component(to.as_str())
        );
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        decode_json(&response)
    }

    // ---------------------------------------------------------------------
    // Snow Flake
    // ---------------------------------------------------------------------

    /// Fetch the active `SnowFlake` and its ETag.
    pub async fn get_flake(&self) -> ClientResult<FlakeResponse> {
        let response = self.send_raw(Method::GET, "/v1/flake", None, None).await?;
        decode_json(&response)
    }

    /// List retained historical `SnowFlake` versions.
    pub async fn flake_history(&self) -> ClientResult<FlakeHistoryResponse> {
        let response = self
            .send_raw(Method::GET, "/v1/flake/history", None, None)
            .await?;
        decode_json(&response)
    }

    /// Pin or advance a tree snapshot in the active flake.
    pub async fn pin_tree(
        &self,
        tree_id: &str,
        expected_generation: u64,
        tree_key: &TreeKey,
    ) -> ClientResult<SnowFlake> {
        let request = PinTreeRequest {
            expected_generation,
            tree_key: tree_key.clone(),
        };
        let body = json_body(&request)?;
        let path = format!("/v1/flake/trees/{}", encode_component(tree_id));
        let response = self
            .send_raw(Method::POST, &path, Some(body), Some("application/json"))
            .await?;
        decode_json(&response)
    }

    /// Unpin a tree from the active flake.
    pub async fn unpin_tree(
        &self,
        tree_id: &str,
        expected_generation: u64,
    ) -> ClientResult<SnowFlake> {
        let request = ExpectedGenerationRequest {
            expected_generation,
        };
        let body = json_body(&request)?;
        let path = format!("/v1/flake/trees/{}", encode_component(tree_id));
        let response = self
            .send_raw(Method::DELETE, &path, Some(body), Some("application/json"))
            .await?;
        decode_json(&response)
    }

    /// Directly pin a snow object in the active flake.
    pub async fn pin_object(
        &self,
        snow_path: &SnowPath,
        expected_generation: u64,
    ) -> ClientResult<SnowFlake> {
        let request = PinObjectRequest {
            expected_generation,
            snow_path: snow_path.clone(),
        };
        let body = json_body(&request)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/flake/pins",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    /// Unpin a directly pinned snow object from the active flake.
    pub async fn unpin_object(
        &self,
        snow_path: &SnowPath,
        expected_generation: u64,
    ) -> ClientResult<SnowFlake> {
        let request = ExpectedGenerationRequest {
            expected_generation,
        };
        let body = json_body(&request)?;
        let path = format!("/v1/flake/pins/{}", encode_component(snow_path.as_str()));
        let response = self
            .send_raw(Method::DELETE, &path, Some(body), Some("application/json"))
            .await?;
        decode_json(&response)
    }

    /// Roll the active flake back to a retained historical generation.
    pub async fn rollback_flake(
        &self,
        expected_generation: u64,
        target_generation: u64,
    ) -> ClientResult<SnowFlake> {
        let request = RollbackRequest {
            expected_generation,
            target_generation,
        };
        let body = json_body(&request)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/flake/rollback",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    // ---------------------------------------------------------------------
    // GC and scrub
    // ---------------------------------------------------------------------

    /// Trigger Mark-and-Sweep GC.
    pub async fn gc(
        &self,
        dry_run: bool,
        grace_period_secs: Option<u64>,
    ) -> ClientResult<GcReport> {
        self.gc_with_options(dry_run, grace_period_secs, false)
            .await
    }

    /// Trigger Mark-and-Sweep GC with explicit `allow_empty_root` control.
    pub async fn gc_with_options(
        &self,
        dry_run: bool,
        grace_period_secs: Option<u64>,
        allow_empty_root: bool,
    ) -> ClientResult<GcReport> {
        let request = GcRequest {
            dry_run,
            grace_period_secs,
            allow_empty_root,
        };
        let body = json_body(&request)?;
        let response = self
            .send_raw(Method::POST, "/v1/gc", Some(body), Some("application/json"))
            .await?;
        decode_json(&response)
    }

    /// Run an integrity scrub over all live objects.
    pub async fn scrub(&self) -> ClientResult<ScrubReport> {
        let response = self.send_raw(Method::POST, "/v1/scrub", None, None).await?;
        decode_json(&response)
    }

    // ---------------------------------------------------------------------
    // Sidecar
    // ---------------------------------------------------------------------

    /// Record a passive ingestion cue via the server sidecar.
    pub async fn record_passive_cue(&self, input: &PassiveCueInput) -> ClientResult<CueIdResponse> {
        let body = json_body(input)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/sidecar/cues",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    /// List passive cues for a snow path.
    pub async fn list_passive_cues(
        &self,
        snow_path: &SnowPath,
    ) -> ClientResult<Vec<PassiveCueRecord>> {
        let path = format!("/v1/sidecar/cues/{}", encode_component(snow_path.as_str()));
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        decode_json(&response)
    }

    /// Record a committed object via the server sidecar.
    pub async fn record_committed_object(
        &self,
        record: &CommittedObjectRecord,
    ) -> ClientResult<AckResponse> {
        let body = json_body(record)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/sidecar/committed",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    /// Fetch the live sidecar todo queue from the server.
    pub async fn sidecar_todo(&self) -> ClientResult<TodoResponse> {
        let response = self
            .send_raw(Method::GET, "/v1/sidecar/todo", None, None)
            .await?;
        decode_json(&response)
    }

    /// Cache an explicit `FsTree` (or all active pinned trees when `None`) in
    /// the server sidecar `fs_tree_cache`.
    pub async fn cache_trees(
        &self,
        tree_key: Option<&TreeKey>,
    ) -> ClientResult<CacheTreesResponse> {
        let request = CacheTreesRequest {
            tree_key: tree_key.cloned(),
        };
        let body = json_body(&request)?;
        let response = self
            .send_raw(
                Method::POST,
                "/v1/sidecar/trees/cache",
                Some(body),
                Some("application/json"),
            )
            .await?;
        decode_json(&response)
    }

    /// Reverse-lookup all cached tree locations that reference `snow_path`,
    /// loading any uncached active pinned trees on demand.
    pub async fn lookup_trees(
        &self,
        snow_path: &SnowPath,
    ) -> ClientResult<Vec<CachedTreeLocation>> {
        let path = format!(
            "/v1/sidecar/trees/lookup/{}",
            encode_component(snow_path.as_str())
        );
        let response = self.send_raw(Method::GET, &path, None, None).await?;
        decode_json(&response)
    }
}

// -------------------------------------------------------------------------
// Client construction helpers
// -------------------------------------------------------------------------

fn is_loopback(parsed: &Url) -> bool {
    match parsed.host() {
        Some(Host::Ipv4(addr)) => addr.is_loopback(),
        Some(Host::Ipv6(addr)) => addr.is_loopback(),
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn build_reqwest_client(config: &ClientConfig, parsed: &Url) -> ClientResult<reqwest::Client> {
    let mut builder = reqwest::Client::builder();
    if is_loopback(parsed) {
        builder = builder.no_proxy();
    }

    builder = match config.protocol {
        ProtocolMode::Http1 => builder.http1_only(),
        ProtocolMode::H2c => builder.http2_prior_knowledge(),
        ProtocolMode::H2 => apply_tls_options(builder, config)?,
        ProtocolMode::Auto => {
            if parsed.scheme() == "https" {
                apply_tls_options(builder, config)?
            } else {
                builder.http1_only()
            }
        }
        ProtocolMode::H3 => {
            return Err(ClientError::Config(
                "H3 transport does not use the reqwest client".to_string(),
            ))
        }
    };

    builder
        .build()
        .map_err(|err| ClientError::Config(format!("failed to build HTTP client: {err}")))
}

fn apply_tls_options(
    mut builder: reqwest::ClientBuilder,
    config: &ClientConfig,
) -> ClientResult<reqwest::ClientBuilder> {
    if let Some(pem) = &config.ca_cert_pem {
        let certificate = reqwest::Certificate::from_pem(pem.as_slice()).map_err(|err| {
            ClientError::Config(format!("failed to parse CA certificate PEM: {err}"))
        })?;
        builder = builder
            .add_root_certificate(certificate)
            .tls_built_in_root_certs(false);
    }
    if config.insecure_skip_verify {
        builder = builder.danger_accept_invalid_certs(true);
    }
    Ok(builder)
}

fn build_h3_state(config: &ClientConfig, parsed: &Url) -> ClientResult<H3State> {
    let host = parsed
        .host()
        .ok_or_else(|| ClientError::Config("endpoint has no host".to_string()))?;
    let port = parsed.port_or_known_default().unwrap_or(443);
    let (lookup_host, authority_host, server_name) = match host {
        Host::Ipv4(addr) => (addr.to_string(), addr.to_string(), addr.to_string()),
        Host::Ipv6(addr) => (addr.to_string(), format!("[{addr}]"), addr.to_string()),
        Host::Domain(domain) => (domain.to_string(), domain.to_string(), domain.to_string()),
    };
    let authority = format!("{authority_host}:{port}");
    let base_path = parsed.path().trim_end_matches('/').to_string();
    let client_config = build_quic_client_config(config)?;
    Ok(H3State {
        lookup_host,
        target_port: port,
        authority,
        base_path,
        server_name,
        client_config,
        conn: Mutex::new(None),
    })
}

fn build_quic_client_config(config: &ClientConfig) -> ClientResult<quinn::ClientConfig> {
    install_crypto_provider();
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .ok_or_else(|| ClientError::Config("rustls crypto provider not initialized".to_string()))?;
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|err| ClientError::Config(format!("failed to configure TLS 1.3: {err}")))?;

    let mut tls_config = if config.insecure_skip_verify {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification(provider)))
            .with_no_client_auth()
    } else {
        let pem = config.ca_cert_pem.as_ref().ok_or_else(|| {
            ClientError::Config(
                "HTTP/3 requires CA certificate PEM data or explicit --insecure".to_string(),
            )
        })?;
        let mut roots = rustls::RootCertStore::empty();
        let mut reader = pem.as_slice();
        let certs = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| {
                ClientError::Config(format!("failed to parse CA certificate PEM: {err}"))
            })?;
        if certs.is_empty() {
            return Err(ClientError::Config(
                "no certificates found in CA certificate PEM".to_string(),
            ));
        }
        for cert in certs {
            roots
                .add(cert)
                .map_err(|err| ClientError::Config(format!("invalid CA certificate: {err}")))?;
        }
        builder.with_root_certificates(roots).with_no_client_auth()
    };
    tls_config.alpn_protocols = vec![b"h3".to_vec()];

    let quic_crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls_config)
        .map_err(|err| ClientError::Config(format!("failed to configure QUIC TLS: {err}")))?;
    Ok(quinn::ClientConfig::new(Arc::new(quic_crypto)))
}

#[derive(Debug)]
struct NoCertificateVerification(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

async fn connect_h3(state: &H3State) -> ClientResult<H3Connection> {
    let mut addresses: Vec<SocketAddr> =
        tokio::net::lookup_host((state.lookup_host.as_str(), state.target_port))
            .await
            .map_err(|err| {
                ClientError::Transport(format!("failed to resolve {}: {err}", state.lookup_host))
            })?
            .collect();
    if addresses.is_empty() {
        return Err(ClientError::Transport(format!(
            "no addresses resolved for {}",
            state.lookup_host
        )));
    }
    addresses.sort_by_key(|addr| u8::from(addr.is_ipv6()));

    let mut last_error: Option<String> = None;
    for addr in addresses {
        let bind_addr: SocketAddr = if addr.is_ipv4() {
            "0.0.0.0:0".parse().expect("valid IPv4 bind address")
        } else {
            "[::]:0".parse().expect("valid IPv6 bind address")
        };
        let mut endpoint = match quinn::Endpoint::client(bind_addr) {
            Ok(endpoint) => endpoint,
            Err(err) => {
                last_error = Some(format!("failed to create QUIC endpoint: {err}"));
                continue;
            }
        };
        endpoint.set_default_client_config(state.client_config.clone());
        let connecting = match endpoint.connect(addr, &state.server_name) {
            Ok(connecting) => connecting,
            Err(err) => {
                last_error = Some(err.to_string());
                continue;
            }
        };
        match connecting.await {
            Ok(connection) => {
                let (mut driver, send_request) =
                    match h3::client::new(h3_quinn::Connection::new(connection)).await {
                        Ok(pair) => pair,
                        Err(err) => {
                            last_error = Some(format!("HTTP/3 handshake failed: {err}"));
                            endpoint.close(quinn::VarInt::from_u32(0), b"h3 init failed");
                            continue;
                        }
                    };
                let driver_task = tokio::spawn(async move {
                    let _ = futures::future::poll_fn(|cx| driver.poll_close(cx)).await;
                });
                return Ok(H3Connection {
                    endpoint,
                    send_request,
                    driver: driver_task,
                });
            }
            Err(err) => {
                last_error = Some(err.to_string());
                endpoint.close(quinn::VarInt::from_u32(0), b"connect failed");
            }
        }
    }

    Err(ClientError::Transport(format!(
        "failed to connect HTTP/3 to {}: {}",
        state.authority,
        last_error.unwrap_or_else(|| "no usable address".to_string())
    )))
}

fn h3_request_is_retryable(method: &Method, path_and_query: &str) -> bool {
    match *method {
        Method::GET | Method::HEAD => true,
        Method::PUT => path_and_query.starts_with("/v1/blobs/"),
        _ => false,
    }
}

fn h3_uri(state: &H3State, path_and_query: &str) -> String {
    format!(
        "https://{}{}{}",
        state.authority, state.base_path, path_and_query
    )
}

fn h3_raw_from_response(response: &http::Response<()>, body: Bytes) -> RawResponse {
    let alt_svc = response
        .headers()
        .get("alt-svc")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let content_length = response
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());
    RawResponse {
        status: response.status().as_u16(),
        version: "HTTP/3".to_string(),
        alt_svc,
        content_length,
        body,
    }
}

async fn h3_put_blob_file(
    connection: &mut H3Connection,
    state: &H3State,
    path_and_query: &str,
    path: &Path,
) -> ClientResult<RawResponse> {
    let mut file = tokio::fs::File::open(path).await?;
    let request = Request::builder()
        .method(Method::PUT)
        .uri(h3_uri(state, path_and_query))
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(())
        .map_err(|err| ClientError::Transport(format!("failed to build HTTP/3 request: {err}")))?;
    let mut stream = connection
        .send_request
        .send_request(request)
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 send_request failed: {err}")))?;
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        stream
            .send_data(Bytes::copy_from_slice(&buffer[..read]))
            .await
            .map_err(|err| ClientError::Transport(format!("HTTP/3 send_data failed: {err}")))?;
    }
    stream
        .finish()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 finish failed: {err}")))?;
    let response = stream
        .recv_response()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_response failed: {err}")))?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let mut data = BytesMut::new();
    while let Some(mut chunk) = stream
        .recv_data()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_data failed: {err}")))?
    {
        let remaining = chunk.remaining();
        if remaining > 0 {
            data.extend_from_slice(&chunk.copy_to_bytes(remaining));
        }
    }
    let response = http::Response::builder()
        .status(status)
        .body(())
        .map_err(|err| ClientError::Transport(format!("invalid HTTP/3 response: {err}")))?;
    let mut response = response;
    *response.headers_mut() = headers;
    Ok(h3_raw_from_response(&response, data.freeze()))
}

async fn h3_download_to_file(
    connection: &mut H3Connection,
    state: &H3State,
    path_and_query: &str,
    blob_key: &BlobKey,
    file: &mut tokio::fs::File,
) -> ClientResult<u64> {
    let request = Request::builder()
        .method(Method::GET)
        .uri(h3_uri(state, path_and_query))
        .body(())
        .map_err(|err| ClientError::Transport(format!("failed to build HTTP/3 request: {err}")))?;
    let mut stream = connection
        .send_request
        .send_request(request)
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 send_request failed: {err}")))?;
    stream
        .finish()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 finish failed: {err}")))?;
    let response = stream
        .recv_response()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_response failed: {err}")))?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    if !(200..300).contains(&status) {
        let mut data = BytesMut::new();
        while let Some(mut chunk) = stream
            .recv_data()
            .await
            .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_data failed: {err}")))?
        {
            let remaining = chunk.remaining();
            if remaining > 0 {
                data.extend_from_slice(&chunk.copy_to_bytes(remaining));
            }
        }
        let mut response = http::Response::builder()
            .status(status)
            .body(())
            .map_err(|err| ClientError::Transport(format!("invalid HTTP/3 response: {err}")))?;
        *response.headers_mut() = headers;
        let raw = h3_raw_from_response(&response, data.freeze());
        check_status(&raw)?;
        return Err(ClientError::Api {
            status,
            code: "http_error".to_string(),
            message: String::new(),
        });
    }
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    while let Some(mut chunk) = stream
        .recv_data()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_data failed: {err}")))?
    {
        let remaining = chunk.remaining();
        if remaining == 0 {
            continue;
        }
        let bytes = chunk.copy_to_bytes(remaining);
        hasher.update(&bytes);
        file.write_all(&bytes).await?;
        total += bytes.len() as u64;
    }
    file.flush().await?;
    let actual = hex::encode(hasher.finalize());
    if actual != blob_key.hex() {
        return Err(ClientError::Integrity(format!(
            "blob {} digest mismatch: expected {}, actual {}",
            blob_key.as_str(),
            blob_key.hex(),
            actual
        )));
    }
    Ok(total)
}

async fn h3_roundtrip(
    connection: &mut H3Connection,
    state: &H3State,
    method: Method,
    path_and_query: &str,
    body: Option<Bytes>,
    content_type: Option<&str>,
) -> ClientResult<RawResponse> {
    let uri = h3_uri(state, path_and_query);
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(content_type) = content_type {
        builder = builder.header(CONTENT_TYPE, content_type);
    }
    let request = builder
        .body(())
        .map_err(|err| ClientError::Transport(format!("failed to build HTTP/3 request: {err}")))?;
    let mut stream = connection
        .send_request
        .send_request(request)
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 send_request failed: {err}")))?;
    if let Some(body) = body {
        if !body.is_empty() {
            stream
                .send_data(body)
                .await
                .map_err(|err| ClientError::Transport(format!("HTTP/3 send_data failed: {err}")))?;
        }
    }
    stream
        .finish()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 finish failed: {err}")))?;
    let response = stream
        .recv_response()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_response failed: {err}")))?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let alt_svc = headers
        .get("alt-svc")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let content_length = headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());

    let mut data = BytesMut::new();
    while let Some(mut chunk) = stream
        .recv_data()
        .await
        .map_err(|err| ClientError::Transport(format!("HTTP/3 recv_data failed: {err}")))?
    {
        let remaining = chunk.remaining();
        if remaining > 0 {
            data.extend_from_slice(&chunk.copy_to_bytes(remaining));
        }
    }

    Ok(RawResponse {
        status,
        version: "HTTP/3".to_string(),
        alt_svc,
        content_length,
        body: data.freeze(),
    })
}

async fn reqwest_response_to_raw(response: reqwest::Response) -> ClientResult<RawResponse> {
    let status = response.status().as_u16();
    let version = version_string(response.version());
    let alt_svc = response
        .headers()
        .get("alt-svc")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let content_length = response
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok());
    let body = response
        .bytes()
        .await
        .map_err(|err| ClientError::Transport(err.to_string()))?;
    Ok(RawResponse {
        status,
        version,
        alt_svc,
        content_length,
        body,
    })
}

fn file_chunk_stream(
    file: tokio::fs::File,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    const CHUNK_SIZE: usize = 64 * 1024;
    futures::stream::unfold(
        (file, vec![0u8; CHUNK_SIZE], false),
        |(mut file, mut buffer, finished)| async move {
            if finished {
                return None;
            }
            match file.read(&mut buffer).await {
                Ok(0) => None,
                Ok(read) => Some((
                    Ok(Bytes::copy_from_slice(&buffer[..read])),
                    (file, buffer, false),
                )),
                Err(err) => Some((Err(err), (file, buffer, true))),
            }
        },
    )
}

// -------------------------------------------------------------------------
// Response helpers
// -------------------------------------------------------------------------

fn version_string(version: http::Version) -> String {
    match version {
        http::Version::HTTP_09 => "HTTP/0.9".to_string(),
        http::Version::HTTP_10 => "HTTP/1.0".to_string(),
        http::Version::HTTP_11 => "HTTP/1.1".to_string(),
        http::Version::HTTP_2 => "HTTP/2".to_string(),
        http::Version::HTTP_3 => "HTTP/3".to_string(),
        other => format!("{other:?}"),
    }
}

fn check_status(response: &RawResponse) -> ClientResult<()> {
    if (200..300).contains(&response.status) {
        return Ok(());
    }
    if let Ok(error) = serde_json::from_slice::<ErrorResponse>(&response.body) {
        return Err(ClientError::Api {
            status: response.status,
            code: error.error.code,
            message: error.error.message,
        });
    }
    Err(ClientError::Api {
        status: response.status,
        code: "http_error".to_string(),
        message: String::from_utf8_lossy(&response.body).trim().to_string(),
    })
}

fn decode_json<T: DeserializeOwned>(response: &RawResponse) -> ClientResult<T> {
    check_status(response)?;
    serde_json::from_slice(&response.body)
        .map_err(|err| ClientError::Serialization(format!("failed to decode JSON response: {err}")))
}

fn json_body<T: Serialize>(value: &T) -> ClientResult<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|err| ClientError::Serialization(format!("failed to encode JSON request: {err}")))
}

fn encode_component(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    for &byte in input.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            output.push(char::from(byte));
        } else {
            let _ = write!(output, "%{byte:02X}");
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use snowstor_core::{
        FsTree, FsTreeHeader, NodeMetadata, Sha256Hex, TreeCompression, SCHEMA_VERSION,
    };
    use std::collections::{BTreeMap, HashMap};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn start_mock_http(
        routes: HashMap<String, Vec<u8>>,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock HTTP listener");
        let addr = listener.local_addr().expect("mock listener addr");
        let routes = Arc::new(routes);
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _peer)) = listener.accept().await {
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let mut buffer = vec![0u8; 8192];
                    let read = match stream.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => read,
                    };
                    let request = String::from_utf8_lossy(&buffer[..read]);
                    let target = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("");
                    let path = target.split('?').next().unwrap_or(target);
                    let (status, reason, body) = match routes.get(path) {
                        Some(body) => (200, "OK", body.clone()),
                        None => (404, "Not Found", b"{}".to_vec()),
                    };
                    let header = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.flush().await;
                });
            }
        });
        (addr, handle)
    }

    fn sample_snow_path(name: &str) -> SnowPath {
        let digest = Sha256Hex::from_hex(&"a".repeat(64)).expect("valid digest");
        SnowPath::new(digest, name).expect("valid snow path")
    }

    fn sample_tree(id: &str, entry_path: &str) -> FsTree {
        FsTree {
            header: FsTreeHeader {
                schema_version: SCHEMA_VERSION,
                id: id.to_string(),
                name: id.to_string(),
                parent_id: None,
                timestamp: chrono::DateTime::parse_from_rfc3339("2026-12-24T00:00:00Z")
                    .expect("valid timestamp")
                    .with_timezone(&chrono::Utc),
                compression: TreeCompression::None,
            },
            entries: BTreeMap::from([(entry_path.to_string(), sample_snow_path("obj"))]),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_tree_rejects_tampered_raw_bytes_and_accepts_verified_bytes() {
        let tree_a = sample_tree("tree-a", "/a");
        let tree_b = sample_tree("tree-b", "/b");
        let (_bytes_a, key_a) = tree_a.serialize_persisted().expect("serialize tree a");
        let (bytes_b, key_b) = tree_b.serialize_persisted().expect("serialize tree b");
        assert_ne!(key_a, key_b);

        // Serve tree B's bytes under tree A's key: digest mismatch.
        let routes = HashMap::from([
            (format!("/v1/trees/{}", key_a.as_str()), bytes_b.clone()),
            (format!("/v1/trees/{}", key_b.as_str()), bytes_b),
        ]);
        let (addr, server) = start_mock_http(routes).await;
        let client = SnowClient::new(
            ClientConfig::new(format!("http://{addr}")).with_protocol(ProtocolMode::Http1),
        )
        .expect("build mock client");

        let err = client
            .get_tree(&key_a)
            .await
            .expect_err("tampered raw tree bytes must be rejected");
        assert!(
            matches!(err, ClientError::Integrity(_)),
            "unexpected tampered tree error: {err:?}"
        );
        let fetched = client
            .get_tree(&key_b)
            .await
            .expect("verified raw tree bytes decode");
        assert_eq!(fetched, tree_b);
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_object_rejects_manifest_name_mismatch() {
        let manifest = Manifest {
            schema_version: SCHEMA_VERSION,
            name: "actual".to_string(),
            contents: BTreeMap::new(),
            references: BTreeMap::new(),
            metadata: NodeMetadata::default(),
        };
        let actual_path = manifest.snow_path().expect("actual snow path");
        let requested_path =
            SnowPath::new(manifest.digest().expect("manifest digest"), "requested")
                .expect("requested snow path");
        assert_eq!(actual_path.digest(), requested_path.digest());
        assert_ne!(actual_path, requested_path);
        let body = serde_json::to_vec(&manifest).expect("serialize manifest");
        let routes = HashMap::from([
            (
                format!("/v1/objects/{}", requested_path.as_str()),
                body.clone(),
            ),
            (format!("/v1/objects/{}", actual_path.as_str()), body),
        ]);
        let (addr, server) = start_mock_http(routes).await;
        let client = SnowClient::new(
            ClientConfig::new(format!("http://{addr}")).with_protocol(ProtocolMode::Http1),
        )
        .expect("build mock client");

        let err = client
            .get_object(&requested_path)
            .await
            .expect_err("manifest name mismatch must be rejected");
        assert!(
            matches!(err, ClientError::Integrity(_)),
            "unexpected name-mismatch error: {err:?}"
        );
        let fetched = client
            .get_object(&actual_path)
            .await
            .expect("matching manifest verifies");
        assert_eq!(fetched, manifest);
        server.abort();
    }
}
