//! Real S3 path-style object store backed by `reqwest` and AWS SigV4.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use hmac::{Hmac, Mac};
use reqwest::header::HeaderMap;
use reqwest::{Client, Method, Response, StatusCode};
use sha2::Sha256;
use snowstor_core::{sha256_base64, sha256_bytes, AppConfig, ConditionalWriteMode, S3Config};
use tokio::sync::Mutex;
use url::{Host, Url};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};
use crate::object_store::{
    validate_s3_object_key, BoxFuture, ByteStream, GetObjectResponse, GetObjectStreamResponse,
    HeadObjectResponse, ObjectStore, ObjectSummary, PutCondition, PutObjectRequest,
    PutObjectResponse, PutObjectStreamRequest, S3Capabilities,
};

type HmacSha256 = Hmac<Sha256>;

/// Maximum number of bytes read from an S3 error response body.
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

async fn read_bounded_error_body(mut response: Response, timeout: Duration) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut buf = Vec::new();
    let mut truncated = false;
    loop {
        match tokio::time::timeout_at(deadline, response.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                let remaining = MAX_ERROR_BODY_BYTES.saturating_sub(buf.len());
                if chunk.len() <= remaining {
                    buf.extend_from_slice(&chunk);
                } else {
                    buf.extend_from_slice(&chunk[..remaining]);
                    truncated = true;
                    break;
                }
            }
            Ok(Ok(None)) | Ok(Err(_)) => break,
            Err(_) => {
                let mut text = String::from_utf8_lossy(&buf).into_owned();
                if !text.is_empty() {
                    text.push(' ');
                }
                text.push_str("(error response body timed out)");
                return text;
            }
        }
    }
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if truncated {
        text.push_str("...(truncated)");
    }
    text
}

/// Source of S3 configuration for [`S3ObjectStore::new`].
pub trait S3ConfigSource {
    /// Convert this value into an owned S3 configuration.
    fn into_s3_config(self) -> S3Config;
}

impl S3ConfigSource for S3Config {
    fn into_s3_config(self) -> S3Config {
        self
    }
}

impl S3ConfigSource for &S3Config {
    fn into_s3_config(self) -> S3Config {
        self.clone()
    }
}

impl S3ConfigSource for &AppConfig {
    fn into_s3_config(self) -> S3Config {
        self.s3.clone()
    }
}

/// S3 path-style client with AWS SigV4 signing and capability probing.
#[derive(Clone)]
pub struct S3ObjectStore {
    client: Client,
    /// Separate client for request bodies that may stream for a long time.
    ///
    /// It deliberately omits reqwest's fixed `read_timeout`, which starts
    /// ticking before a multi-GiB `PUT` body has finished streaming.
    upload_client: Client,
    /// Resettable inactivity timeout for streaming uploads.
    upload_inactivity_timeout: Duration,
    #[cfg(test)]
    upload_client_request_count: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    bounded_client_request_count: Arc<std::sync::atomic::AtomicUsize>,
    endpoint: String,
    origin: String,
    base_path: String,
    bucket: String,
    region: String,
    access_key_id: String,
    secret_access_key: String,
    conditional_mode: ConditionalWriteMode,
    host_header: String,
    capabilities: Arc<Mutex<Option<S3Capabilities>>>,
}

impl fmt::Debug for S3ObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secret = if self.secret_access_key.is_empty() {
            ""
        } else {
            "[REDACTED]"
        };
        f.debug_struct("S3ObjectStore")
            .field("endpoint", &redact_url_userinfo(&self.endpoint))
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &secret)
            .field("conditional_mode", &self.conditional_mode)
            .finish()
    }
}

impl S3ObjectStore {
    /// Construct an S3 object store from configuration.
    pub fn new(config: impl S3ConfigSource) -> StorageResult<Self> {
        Self::from_config_value(config.into_s3_config())
    }

    /// Construct an S3 object store from a borrowed configuration.
    pub fn from_config(config: &S3Config) -> StorageResult<Self> {
        Self::from_config_value(config.clone())
    }

    /// Construct an S3 object store from an owned configuration value.
    pub fn from_config_value(config: S3Config) -> StorageResult<Self> {
        let parsed = Url::parse(&config.endpoint)
            .map_err(|err| StorageError::Http(format!("invalid S3 endpoint: {err}")))?;
        if !parsed.username().is_empty()
            || parsed.password().is_some()
            || endpoint_has_userinfo(&config.endpoint)
        {
            return Err(StorageError::Http(
                "S3 endpoint must not contain embedded credentials; use access_key_id/secret_access_key"
                    .to_string(),
            ));
        }
        let host = match parsed.host() {
            Some(host) => host,
            None => {
                return Err(StorageError::Http(format!(
                    "S3 endpoint has no host: {}",
                    config.endpoint
                )))
            }
        };

        let is_loopback = match host {
            Host::Ipv4(addr) => addr.is_loopback(),
            Host::Ipv6(addr) => addr.is_loopback(),
            Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        };

        let mut builder = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(300));
        let mut upload_builder = Client::builder().connect_timeout(Duration::from_secs(30));
        if is_loopback {
            builder = builder.no_proxy();
            upload_builder = upload_builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|err| StorageError::Http(err.to_string()))?;
        let upload_client = upload_builder
            .build()
            .map_err(|err| StorageError::Http(err.to_string()))?;

        let host_text = match host {
            Host::Ipv4(addr) => addr.to_string(),
            Host::Ipv6(addr) => format!("[{addr}]"),
            Host::Domain(domain) => domain.to_string(),
        };
        let host_header = match parsed.port() {
            Some(port) => format!("{host_text}:{port}"),
            None => host_text.clone(),
        };
        let origin = match parsed.port() {
            Some(port) => format!("{}://{}:{}", parsed.scheme(), host_text, port),
            None => format!("{}://{}", parsed.scheme(), host_text),
        };

        let endpoint = config.endpoint.trim_end_matches('/').to_string();
        let base_path = parsed.path().trim_end_matches('/').to_string();

        Ok(Self {
            client,
            upload_client,
            upload_inactivity_timeout: Duration::from_secs(300),
            #[cfg(test)]
            upload_client_request_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            bounded_client_request_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            endpoint,
            origin,
            base_path,
            bucket: config.bucket,
            region: config.region,
            access_key_id: config.access_key_id,
            secret_access_key: config.secret_access_key,
            conditional_mode: config.conditional_writes,
            host_header,
            capabilities: Arc::new(Mutex::new(None)),
        })
    }

    /// Builder: override the conditional-write mode.
    pub fn with_conditional_mode(mut self, mode: ConditionalWriteMode) -> Self {
        self.conditional_mode = mode;
        self
    }

    /// Builder: override the resettable inactivity timeout for streaming uploads.
    pub fn with_upload_inactivity_timeout(mut self, timeout: Duration) -> Self {
        self.upload_inactivity_timeout = timeout;
        self
    }

    /// Return the configured bucket name.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Return the configured endpoint.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Return the configured conditional-write mode.
    pub fn conditional_mode(&self) -> ConditionalWriteMode {
        self.conditional_mode
    }

    /// Return the cached capability probe result without probing.
    pub async fn cached_capabilities(&self) -> Option<S3Capabilities> {
        self.capabilities.lock().await.clone()
    }

    /// Probe server capabilities under a temporary probe key and cache them.
    pub async fn probe_capabilities(&self) -> StorageResult<S3Capabilities> {
        let mut guard = self.capabilities.lock().await;
        let caps = self.probe_capabilities_uncached().await;
        if let Ok(caps) = &caps {
            *guard = Some(caps.clone());
        }
        caps
    }

    async fn get_capabilities(&self) -> StorageResult<S3Capabilities> {
        let mut guard = self.capabilities.lock().await;
        if let Some(caps) = guard.as_ref() {
            return Ok(caps.clone());
        }
        let caps = self.probe_capabilities_uncached().await?;
        *guard = Some(caps.clone());
        Ok(caps)
    }

    fn bucket_path(&self) -> String {
        format!(
            "{}/{}",
            self.base_path,
            percent_encode_segment(&self.bucket)
        )
    }

    fn object_path(&self, key: &str) -> String {
        format!("{}/{}", self.bucket_path(), percent_encode_key(key))
    }

    fn is_signed(&self) -> bool {
        !self.access_key_id.is_empty() && !self.secret_access_key.is_empty()
    }

    async fn raw_request(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        extra_headers: BTreeMap<String, String>,
        body: Option<Bytes>,
    ) -> StorageResult<Response> {
        let payload_hash = sha256_bytes(body.as_deref().unwrap_or(&[]))
            .as_str()
            .to_string();
        self.raw_request_with_body(
            method,
            path,
            query,
            extra_headers,
            body.map(reqwest::Body::from),
            payload_hash,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn raw_request_with_body(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        extra_headers: BTreeMap<String, String>,
        body: Option<reqwest::Body>,
        payload_hash: String,
        upload: bool,
    ) -> StorageResult<Response> {
        let canonical_query = canonical_query_string(query);
        let mut url_string = format!("{}{}", self.origin, path);
        if !canonical_query.is_empty() {
            url_string.push('?');
            url_string.push_str(&canonical_query);
        }
        let url = Url::parse(&url_string)
            .map_err(|err| StorageError::Http(format!("invalid request URL: {err}")))?;
        let canonical_uri = url.path().to_string();

        let mut headers = extra_headers;
        headers.insert("x-amz-content-sha256".to_string(), payload_hash.clone());

        if self.is_signed() {
            let now = Utc::now();
            let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
            headers.insert("x-amz-date".to_string(), amz_date);
            let authorization = sign_sigv4(
                method.as_str(),
                &canonical_uri,
                &canonical_query,
                &self.host_header,
                &headers,
                &payload_hash,
                &self.access_key_id,
                &self.secret_access_key,
                &self.region,
                now,
            );
            headers.insert("authorization".to_string(), authorization);
        }

        let client = if upload {
            #[cfg(test)]
            self.upload_client_request_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            &self.upload_client
        } else {
            #[cfg(test)]
            self.bounded_client_request_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            &self.client
        };
        let mut request = client.request(method, url);
        for (name, value) in &headers {
            let header_name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|err| StorageError::Http(format!("invalid header name {name}: {err}")))?;
            let header_value = reqwest::header::HeaderValue::from_str(value)
                .map_err(|err| StorageError::Http(format!("invalid header value: {err}")))?;
            request = request.header(header_name, header_value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }

        request
            .send()
            .await
            .map_err(|err| StorageError::Http(err.to_string()))
    }

    async fn raw_delete(&self, key: &str) -> StorageResult<()> {
        let path = self.object_path(key);
        let response = self
            .raw_request(Method::DELETE, &path, &[], BTreeMap::new(), None)
            .await?;
        let status = response.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            let body = read_bounded_error_body(response, self.upload_inactivity_timeout).await;
            Err(StorageError::S3Status {
                status: status.as_u16(),
                key: key.to_string(),
                body,
            })
        }
    }

    async fn response_error(
        &self,
        response: Response,
        key: &str,
        conditional_sent: bool,
    ) -> StorageError {
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return StorageError::NotFound(key.to_string());
        }
        if status == StatusCode::PRECONDITION_FAILED
            || (conditional_sent && status == StatusCode::CONFLICT)
        {
            return StorageError::PreconditionFailed(key.to_string());
        }
        let body = read_bounded_error_body(response, self.upload_inactivity_timeout).await;
        StorageError::S3Status {
            status: status.as_u16(),
            key: key.to_string(),
            body,
        }
    }

    async fn cleanup_probe_key(&self, key: &str) {
        if let Err(err) = self.raw_delete(key).await {
            tracing::warn!(
                key = %key,
                error = %err,
                "failed to clean up S3 capability probe object"
            );
        }
    }

    async fn probe_checksum_support(
        &self,
        probe_key: &str,
    ) -> StorageResult<(bool, Option<String>)> {
        let path = self.object_path(probe_key);
        let checksum_body = Bytes::from(format!("snowstor-checksum-probe-{probe_key}"));
        let mut checksum_headers = BTreeMap::new();
        checksum_headers.insert(
            "x-amz-checksum-sha256".to_string(),
            sha256_base64(&checksum_body),
        );
        let response = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                checksum_headers,
                Some(checksum_body.clone()),
            )
            .await?;
        let status = response.status();
        if is_auth_error(status) {
            return Err(auth_status_error(response, probe_key).await);
        }
        if is_transient_status(status) {
            let body = response.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "x-amz-checksum-sha256 probe transient failure {status}: {body}"
            )));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some(
                    "x-amz-checksum-sha256 unsupported: server returned 501 Not Implemented"
                        .to_string(),
                ),
            ));
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Ok((
                false,
                Some(format!(
                    "x-amz-checksum-sha256 probe failed with status {status}: {body}"
                )),
            ));
        }

        let mut mismatch_headers = BTreeMap::new();
        mismatch_headers.insert(
            "x-amz-checksum-sha256".to_string(),
            sha256_base64(b"snowstor-deliberate-mismatch"),
        );
        let response = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                mismatch_headers,
                Some(checksum_body),
            )
            .await?;
        let status = response.status();
        if is_auth_error(status) {
            return Err(auth_status_error(response, probe_key).await);
        }
        if is_transient_status(status) {
            let body = response.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "x-amz-checksum-sha256 mismatch probe transient failure {status}: {body}"
            )));
        }
        if status.is_success() {
            return Ok((
                true,
                Some(
                    "x-amz-checksum-sha256 accepted but not enforced: mismatched checksum PUT succeeded (passive acceptance)"
                        .to_string(),
                ),
            ));
        }
        if status == StatusCode::BAD_REQUEST {
            let body = response.text().await.unwrap_or_default();
            if body.contains("BadDigest") || body.contains("InvalidDigest") {
                return Ok((
                    true,
                    Some(
                        "x-amz-checksum-sha256 enforced: mismatched checksum rejected with 400 BadDigest/InvalidDigest"
                            .to_string(),
                    ),
                ));
            }
            return Ok((
                true,
                Some(format!(
                    "x-amz-checksum-sha256 mismatch probe rejected with {status}: {body}"
                )),
            ));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some(
                    "x-amz-checksum-sha256 unsupported: mismatch probe returned 501 Not Implemented"
                        .to_string(),
                ),
            ));
        }
        let body = response.text().await.unwrap_or_default();
        Ok((
            false,
            Some(format!(
                "x-amz-checksum-sha256 mismatch probe returned status {status}: {body}"
            )),
        ))
    }

    async fn probe_if_none_match_support(
        &self,
        probe_key: &str,
    ) -> StorageResult<(bool, Option<String>)> {
        let path = self.object_path(probe_key);
        let mut headers = BTreeMap::new();
        headers.insert("if-none-match".to_string(), "*".to_string());
        let first = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                headers.clone(),
                Some(Bytes::from_static(b"probe-first")),
            )
            .await?;
        let status = first.status();
        if is_auth_error(status) {
            return Err(auth_status_error(first, probe_key).await);
        }
        if is_transient_status(status) {
            let body = first.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "If-None-Match probe transient failure {status}: {body}"
            )));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some("If-None-Match unsupported: server returned 501 Not Implemented".to_string()),
            ));
        }
        if !status.is_success() {
            let body = first.text().await.unwrap_or_default();
            return Ok((
                false,
                Some(format!(
                    "If-None-Match probe failed with status {status}: {body}"
                )),
            ));
        }

        let second = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                headers,
                Some(Bytes::from_static(b"probe-second")),
            )
            .await?;
        let status = second.status();
        if is_auth_error(status) {
            return Err(auth_status_error(second, probe_key).await);
        }
        if status == StatusCode::PRECONDITION_FAILED || status == StatusCode::CONFLICT {
            return Ok((true, None));
        }
        if status.is_success() {
            return Ok((
                false,
                Some("If-None-Match is not enforced: second conditional PUT succeeded".to_string()),
            ));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some("If-None-Match unsupported: server returned 501 Not Implemented".to_string()),
            ));
        }
        if is_transient_status(status) {
            let body = second.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "If-None-Match second probe transient failure {status}: {body}"
            )));
        }
        let body = second.text().await.unwrap_or_default();
        Ok((
            false,
            Some(format!(
                "If-None-Match second probe returned status {status}: {body}"
            )),
        ))
    }

    async fn probe_if_match_support(
        &self,
        probe_key: &str,
    ) -> StorageResult<(bool, Option<String>)> {
        let path = self.object_path(probe_key);
        let create = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                BTreeMap::new(),
                Some(Bytes::from_static(b"probe-create")),
            )
            .await?;
        let status = create.status();
        if is_auth_error(status) {
            return Err(auth_status_error(create, probe_key).await);
        }
        if is_transient_status(status) {
            let body = create.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "If-Match create probe transient failure {status}: {body}"
            )));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some("If-Match unsupported: server returned 501 Not Implemented".to_string()),
            ));
        }
        if !status.is_success() {
            let body = create.text().await.unwrap_or_default();
            return Ok((
                false,
                Some(format!(
                    "If-Match create probe failed with status {status}: {body}"
                )),
            ));
        }
        let Some(etag) = header_string(create.headers(), "etag") else {
            return Ok((
                false,
                Some("If-Match probe could not read an ETag from the create response".to_string()),
            ));
        };

        let mut valid_headers = BTreeMap::new();
        valid_headers.insert("if-match".to_string(), etag);
        let update = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                valid_headers,
                Some(Bytes::from_static(b"probe-update")),
            )
            .await?;
        let status = update.status();
        if is_auth_error(status) {
            return Err(auth_status_error(update, probe_key).await);
        }
        if is_transient_status(status) {
            let body = update.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "If-Match valid probe transient failure {status}: {body}"
            )));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some("If-Match unsupported: server returned 501 Not Implemented".to_string()),
            ));
        }
        if !status.is_success() {
            let body = update.text().await.unwrap_or_default();
            return Ok((
                false,
                Some(format!(
                    "If-Match valid probe failed with status {status}: {body}"
                )),
            ));
        }

        let mut bogus_headers = BTreeMap::new();
        bogus_headers.insert(
            "if-match".to_string(),
            "\"snowstor-bogus-etag\"".to_string(),
        );
        let bogus = self
            .raw_request(
                Method::PUT,
                &path,
                &[],
                bogus_headers,
                Some(Bytes::from_static(b"probe-bogus")),
            )
            .await?;
        let status = bogus.status();
        if is_auth_error(status) {
            return Err(auth_status_error(bogus, probe_key).await);
        }
        if status == StatusCode::PRECONDITION_FAILED || status == StatusCode::CONFLICT {
            return Ok((true, None));
        }
        if status.is_success() {
            return Ok((
                false,
                Some("If-Match is not enforced: bogus ETag PUT succeeded".to_string()),
            ));
        }
        if status == StatusCode::NOT_IMPLEMENTED {
            return Ok((
                false,
                Some("If-Match unsupported: server returned 501 Not Implemented".to_string()),
            ));
        }
        if is_transient_status(status) {
            let body = bogus.text().await.unwrap_or_default();
            return Err(transient_probe_error(format!(
                "If-Match bogus probe transient failure {status}: {body}"
            )));
        }
        let body = bogus.text().await.unwrap_or_default();
        Ok((
            false,
            Some(format!(
                "If-Match bogus probe returned status {status}: {body}"
            )),
        ))
    }

    async fn probe_capabilities_uncached(&self) -> StorageResult<S3Capabilities> {
        let probe_id = Uuid::new_v4();
        let checksum_key = format!(".uploads/.probe-{probe_id}-checksum");
        let if_none_match_key = format!(".uploads/.probe-{probe_id}-inm");
        let if_match_key = format!(".uploads/.probe-{probe_id}-im");
        let mut notes = Vec::new();

        let checksum_result = self.probe_checksum_support(&checksum_key).await;
        self.cleanup_probe_key(&checksum_key).await;
        let (checksum_sha256, note) = checksum_result?;
        if let Some(note) = note {
            notes.push(note);
        }

        let if_none_match_result = self.probe_if_none_match_support(&if_none_match_key).await;
        self.cleanup_probe_key(&if_none_match_key).await;
        let (if_none_match, note) = if_none_match_result?;
        if let Some(note) = note {
            notes.push(note);
        }

        let if_match_result = self.probe_if_match_support(&if_match_key).await;
        self.cleanup_probe_key(&if_match_key).await;
        let (if_match, note) = if_match_result?;
        if let Some(note) = note {
            notes.push(note);
        }

        if !checksum_sha256 {
            tracing::warn!(
                key = %checksum_key,
                "S3 server does not support x-amz-checksum-sha256; checksum headers will be omitted in auto mode"
            );
        }
        if !if_none_match {
            tracing::warn!(
                key = %if_none_match_key,
                "S3 server does not enforce If-None-Match; conditional immutable writes will fall back in auto mode"
            );
        }
        if !if_match {
            tracing::warn!(
                key = %if_match_key,
                "S3 server does not enforce If-Match; flake updates will fall back in auto mode"
            );
        }

        Ok(S3Capabilities {
            checksum_sha256,
            if_none_match,
            if_match,
            probed_at: Utc::now(),
            notes,
        })
    }
}

impl S3ObjectStore {
    async fn resolve_put_condition(
        &self,
        key: &str,
        mut condition: PutCondition,
        mut checksum: Option<String>,
    ) -> StorageResult<(PutCondition, Option<String>)> {
        match self.conditional_mode {
            ConditionalWriteMode::Off => {
                condition = PutCondition::Unconditional;
            }
            ConditionalWriteMode::Auto | ConditionalWriteMode::Require => {
                let caps = self.get_capabilities().await?;
                if checksum.is_some() && !caps.checksum_sha256 {
                    tracing::warn!(
                        key = %key,
                        "omitting x-amz-checksum-sha256 because the server does not support it"
                    );
                    checksum = None;
                }
                match &condition {
                    PutCondition::Unconditional => {}
                    PutCondition::IfNoneMatchStar => {
                        if !caps.if_none_match {
                            if self.conditional_mode == ConditionalWriteMode::Require {
                                return Err(StorageError::ConditionalWriteUnsupported(
                                    "server does not enforce If-None-Match".to_string(),
                                ));
                            }
                            tracing::warn!(
                                key = %key,
                                "omitting If-None-Match because the server does not enforce it"
                            );
                            condition = PutCondition::Unconditional;
                        }
                    }
                    PutCondition::IfMatch(_) => {
                        if !caps.if_match {
                            if self.conditional_mode == ConditionalWriteMode::Require {
                                return Err(StorageError::ConditionalWriteUnsupported(
                                    "server does not enforce If-Match".to_string(),
                                ));
                            }
                            tracing::warn!(
                                key = %key,
                                "omitting If-Match because the server does not enforce it"
                            );
                            condition = PutCondition::Unconditional;
                        }
                    }
                }
            }
        }
        Ok((condition, checksum))
    }

    /// Convenience wrapper for [`ObjectStore::ensure_bucket`].
    pub async fn ensure_bucket(&self) -> StorageResult<()> {
        ObjectStore::ensure_bucket(self).await
    }

    /// Convenience wrapper for [`ObjectStore::put_object`].
    pub async fn put_object(&self, req: PutObjectRequest) -> StorageResult<PutObjectResponse> {
        ObjectStore::put_object(self, req).await
    }

    /// Convenience wrapper for [`ObjectStore::put_object_stream`].
    pub async fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> StorageResult<PutObjectResponse> {
        ObjectStore::put_object_stream(self, req).await
    }

    /// Convenience wrapper for [`ObjectStore::get_object`].
    pub async fn get_object(&self, key: &str) -> StorageResult<GetObjectResponse> {
        ObjectStore::get_object(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::get_object_stream`].
    pub async fn get_object_stream(&self, key: &str) -> StorageResult<GetObjectStreamResponse> {
        ObjectStore::get_object_stream(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::head_object`].
    pub async fn head_object(&self, key: &str) -> StorageResult<Option<HeadObjectResponse>> {
        ObjectStore::head_object(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::delete_object`].
    pub async fn delete_object(&self, key: &str) -> StorageResult<()> {
        ObjectStore::delete_object(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::list_objects`].
    pub async fn list_objects(&self, prefix: &str) -> StorageResult<Vec<ObjectSummary>> {
        ObjectStore::list_objects(self, prefix).await
    }

    /// Convenience wrapper for [`ObjectStore::capabilities`].
    pub async fn capabilities(&self) -> StorageResult<S3Capabilities> {
        ObjectStore::capabilities(self).await
    }
}

/// Wrap an upload stream so that every non-empty chunk and the final EOF
/// signal progress to `progress`. Errors deliberately do not notify.
fn progress_notifying_stream(inner: ByteStream, progress: Arc<tokio::sync::Notify>) -> ByteStream {
    Box::pin(futures::stream::unfold(
        (inner, progress, false),
        |(mut inner, progress, finished)| async move {
            if finished {
                return None;
            }
            match inner.next().await {
                Some(Ok(chunk)) => {
                    if !chunk.is_empty() {
                        progress.notify_one();
                    }
                    Some((Ok(chunk), (inner, progress, false)))
                }
                Some(Err(err)) => Some((Err(err), (inner, progress, true))),
                None => {
                    progress.notify_one();
                    None
                }
            }
        },
    ))
}

impl ObjectStore for S3ObjectStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move {
            let path = self.bucket_path();
            let response = self
                .raw_request(Method::HEAD, &path, &[], BTreeMap::new(), None)
                .await?;
            let status = response.status();
            if status.is_success() {
                return Ok(());
            }
            if status == StatusCode::NOT_FOUND {
                let put_response = self
                    .raw_request(Method::PUT, &path, &[], BTreeMap::new(), Some(Bytes::new()))
                    .await?;
                let put_status = put_response.status();
                if put_status.is_success() || put_status == StatusCode::CONFLICT {
                    return Ok(());
                }
                let body = put_response.text().await.unwrap_or_default();
                return Err(StorageError::S3Status {
                    status: put_status.as_u16(),
                    key: self.bucket.clone(),
                    body,
                });
            }
            let body = response.text().await.unwrap_or_default();
            Err(StorageError::S3Status {
                status: status.as_u16(),
                key: self.bucket.clone(),
                body,
            })
        })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            let PutObjectRequest {
                key,
                body,
                content_type,
                checksum_sha256_b64,
                condition,
            } = req;
            validate_s3_object_key(&key)?;
            let (condition, checksum) = self
                .resolve_put_condition(&key, condition, checksum_sha256_b64)
                .await?;

            let mut headers = BTreeMap::new();
            if let Some(content_type) = content_type {
                headers.insert("content-type".to_string(), content_type);
            }
            if let Some(checksum) = checksum {
                headers.insert("x-amz-checksum-sha256".to_string(), checksum);
            }
            let mut conditional_sent = false;
            match condition {
                PutCondition::Unconditional => {}
                PutCondition::IfNoneMatchStar => {
                    headers.insert("if-none-match".to_string(), "*".to_string());
                    conditional_sent = true;
                }
                PutCondition::IfMatch(etag) => {
                    headers.insert("if-match".to_string(), etag);
                    conditional_sent = true;
                }
            }

            let path = self.object_path(&key);
            let payload_hash = sha256_bytes(&body).as_str().to_string();
            let response = self
                .raw_request_with_body(
                    Method::PUT,
                    &path,
                    &[],
                    headers,
                    Some(reqwest::Body::from(body)),
                    payload_hash,
                    false,
                )
                .await?;
            let status = response.status();
            if status.is_success() {
                let etag = header_string(response.headers(), "etag");
                return Ok(PutObjectResponse { etag });
            }
            Err(self.response_error(response, &key, conditional_sent).await)
        })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            let PutObjectStreamRequest {
                key,
                body,
                content_length,
                content_sha256_hex,
                content_type,
                checksum_sha256_b64,
                condition,
            } = req;
            validate_s3_object_key(&key)?;
            let (condition, checksum) = self
                .resolve_put_condition(&key, condition, checksum_sha256_b64)
                .await?;

            let mut headers = BTreeMap::new();
            if let Some(content_type) = content_type {
                headers.insert("content-type".to_string(), content_type);
            }
            if let Some(checksum) = checksum {
                headers.insert("x-amz-checksum-sha256".to_string(), checksum);
            }
            headers.insert("content-length".to_string(), content_length.to_string());
            let mut conditional_sent = false;
            match condition {
                PutCondition::Unconditional => {}
                PutCondition::IfNoneMatchStar => {
                    headers.insert("if-none-match".to_string(), "*".to_string());
                    conditional_sent = true;
                }
                PutCondition::IfMatch(etag) => {
                    headers.insert("if-match".to_string(), etag);
                    conditional_sent = true;
                }
            }

            let path = self.object_path(&key);
            let progress = Arc::new(tokio::sync::Notify::new());
            let progress_body = progress_notifying_stream(body, Arc::clone(&progress));
            let stream_body = reqwest::Body::wrap_stream(progress_body);
            let mut request = Box::pin(self.raw_request_with_body(
                Method::PUT,
                &path,
                &[],
                headers,
                Some(stream_body),
                content_sha256_hex,
                true,
            ));
            let mut inactivity = Box::pin(tokio::time::sleep(self.upload_inactivity_timeout));
            let response = loop {
                tokio::select! {
                    result = request.as_mut() => break result?,
                    _ = progress.notified() => {
                        inactivity
                            .as_mut()
                            .reset(tokio::time::Instant::now() + self.upload_inactivity_timeout);
                    }
                    _ = inactivity.as_mut() => {
                        return Err(StorageError::Http(format!(
                            "upload inactivity timeout after {:?} without progress for key {key}",
                            self.upload_inactivity_timeout
                        )));
                    }
                }
            };
            let status = response.status();
            if status.is_success() {
                let etag = header_string(response.headers(), "etag");
                return Ok(PutObjectResponse { etag });
            }
            Err(self.response_error(response, &key, conditional_sent).await)
        })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move {
            validate_s3_object_key(key)?;
            let path = self.object_path(key);
            let response = self
                .raw_request(Method::GET, &path, &[], BTreeMap::new(), None)
                .await?;
            let status = response.status();
            if !status.is_success() {
                return Err(self.response_error(response, key, false).await);
            }
            let etag = header_string(response.headers(), "etag");
            let last_modified = header_string(response.headers(), "last-modified")
                .and_then(|value| parse_http_datetime(&value));
            let body = response
                .bytes()
                .await
                .map_err(|err| StorageError::Http(err.to_string()))?;
            Ok(GetObjectResponse {
                body,
                etag,
                last_modified,
            })
        })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move {
            validate_s3_object_key(key)?;
            let path = self.object_path(key);
            let response = self
                .raw_request(Method::GET, &path, &[], BTreeMap::new(), None)
                .await?;
            let status = response.status();
            if !status.is_success() {
                return Err(self.response_error(response, key, false).await);
            }
            let etag = header_string(response.headers(), "etag");
            let last_modified = header_string(response.headers(), "last-modified")
                .and_then(|value| parse_http_datetime(&value));
            let content_length = header_string(response.headers(), "content-length")
                .and_then(|value| value.trim().parse::<u64>().ok())
                .or_else(|| response.content_length());
            let body: ByteStream = Box::pin(
                response
                    .bytes_stream()
                    .map(|chunk| chunk.map_err(|err| StorageError::Http(err.to_string()))),
            );
            Ok(GetObjectStreamResponse {
                body,
                content_length,
                etag,
                last_modified,
            })
        })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move {
            validate_s3_object_key(key)?;
            let path = self.object_path(key);
            let response = self
                .raw_request(Method::HEAD, &path, &[], BTreeMap::new(), None)
                .await?;
            let status = response.status();
            if status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !status.is_success() {
                return Err(self.response_error(response, key, false).await);
            }
            let etag = header_string(response.headers(), "etag");
            let last_modified = header_string(response.headers(), "last-modified")
                .and_then(|value| parse_http_datetime(&value));
            let size = header_string(response.headers(), "content-length")
                .and_then(|value| value.trim().parse::<u64>().ok())
                .or_else(|| response.content_length())
                .unwrap_or(0);
            Ok(Some(HeadObjectResponse {
                size,
                etag,
                last_modified,
            }))
        })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            validate_s3_object_key(key)?;
            let path = self.object_path(key);
            let response = self
                .raw_request(Method::DELETE, &path, &[], BTreeMap::new(), None)
                .await?;
            let status = response.status();
            if status.is_success() {
                return Ok(());
            }
            Err(self.response_error(response, key, false).await)
        })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move {
            let path = self.bucket_path();
            let mut summaries = Vec::new();
            let mut continuation: Option<String> = None;
            let mut seen_tokens: HashSet<String> = HashSet::new();
            loop {
                let mut query = vec![
                    ("list-type".to_string(), "2".to_string()),
                    ("prefix".to_string(), prefix.to_string()),
                ];
                if let Some(token) = &continuation {
                    query.push(("continuation-token".to_string(), token.clone()));
                }
                let response = self
                    .raw_request(Method::GET, &path, &query, BTreeMap::new(), None)
                    .await?;
                let status = response.status();
                if !status.is_success() {
                    let key = format!("list:{prefix}");
                    return Err(self.response_error(response, &key, false).await);
                }
                let mut body = Vec::new();
                let mut body_stream = response.bytes_stream();
                while let Some(chunk) = body_stream.next().await {
                    let chunk = chunk.map_err(|err| StorageError::Http(err.to_string()))?;
                    if body.len().saturating_add(chunk.len()) > MAX_LIST_XML_BYTES {
                        return Err(StorageError::Http(format!(
                            "ListObjectsV2 response for prefix {prefix:?} exceeds maximum XML size of {MAX_LIST_XML_BYTES} bytes"
                        )));
                    }
                    body.extend_from_slice(&chunk);
                }
                let text = String::from_utf8(body).map_err(|err| {
                    StorageError::Http(format!(
                        "ListObjectsV2 response for prefix {prefix:?} is not valid UTF-8: {err}"
                    ))
                })?;
                let page = parse_list_objects_v2(&text)?;
                for summary in &page.objects {
                    if !summary.key.starts_with(prefix) {
                        return Err(StorageError::Http(format!(
                            "ListObjectsV2 returned key {:?} outside requested prefix {:?}",
                            summary.key, prefix
                        )));
                    }
                }
                summaries.extend(page.objects);
                if page.is_truncated {
                    let token = match page.next_continuation_token {
                        Some(token) if !token.is_empty() => token,
                        _ => {
                            return Err(StorageError::Http(format!(
                                "ListObjectsV2 truncated response for prefix {:?} is missing NextContinuationToken",
                                prefix
                            )))
                        }
                    };
                    if !seen_tokens.insert(token.clone()) {
                        return Err(StorageError::Http(format!(
                            "ListObjectsV2 pagination loop detected for prefix {:?}: duplicate continuation token",
                            prefix
                        )));
                    }
                    continuation = Some(token);
                } else {
                    break;
                }
            }
            Ok(summaries)
        })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { self.get_capabilities().await })
    }
}

fn is_auth_error(status: StatusCode) -> bool {
    status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN
}

async fn auth_status_error(response: Response, key: &str) -> StorageError {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    StorageError::S3Status {
        status: status.as_u16(),
        key: key.to_string(),
        body,
    }
}

fn transient_probe_error(message: impl fmt::Display) -> StorageError {
    StorageError::Http(format!(
        "transient S3 capability probe failure (will retry): {message}"
    ))
}

fn is_transient_status(status: StatusCode) -> bool {
    (status.is_server_error() && status != StatusCode::NOT_IMPLEMENTED)
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
}

fn endpoint_has_userinfo(endpoint: &str) -> bool {
    let after_scheme = endpoint
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(endpoint);
    let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    authority.contains('@')
}

fn redact_url_userinfo(endpoint: &str) -> String {
    if !endpoint_has_userinfo(endpoint) {
        return endpoint.to_string();
    }
    if let Ok(mut parsed) = Url::parse(endpoint) {
        let _ = parsed.set_username("REDACTED");
        let _ = parsed.set_password(None);
        return parsed.to_string();
    }
    if let Some((scheme, rest)) = endpoint.split_once("://") {
        if let Some((_userinfo, after_at)) = rest.split_once('@') {
            return format!("{scheme}://REDACTED@{after_at}");
        }
    }
    endpoint.to_string()
}

fn build_canonical_request(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host: &str,
    headers: &BTreeMap<String, String>,
    payload_hash: &str,
) -> (String, String) {
    let mut canonical_headers = BTreeMap::new();
    canonical_headers.insert("host".to_string(), normalize_header_value(host));
    for (name, value) in headers {
        canonical_headers.insert(name.to_ascii_lowercase(), normalize_header_value(value));
    }
    let canonical_headers_block: String = canonical_headers
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let signed_headers: String = canonical_headers
        .keys()
        .cloned()
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers_block}\n{signed_headers}\n{payload_hash}"
    );
    (canonical_request, signed_headers)
}

#[allow(clippy::too_many_arguments)]
fn sign_sigv4(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host: &str,
    headers: &BTreeMap<String, String>,
    payload_hash: &str,
    access_key_id: &str,
    secret_access_key: &str,
    region: &str,
    now: DateTime<Utc>,
) -> String {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let (canonical_request, signed_headers) = build_canonical_request(
        method,
        canonical_uri,
        canonical_query,
        host,
        headers,
        payload_hash,
    );
    let request_hash = sha256_bytes(canonical_request.as_bytes());
    let scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        request_hash.as_str()
    );
    let k_date = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac =
        <HmacSha256 as Mac>::new_from_slice(key).expect("HMAC-SHA256 accepts keys of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn normalize_header_value(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn percent_encode_segment(input: &str) -> String {
    use std::fmt::Write as _;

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

fn percent_encode_key(key: &str) -> String {
    key.split('/')
        .map(percent_encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

fn canonical_query_string(query: &[(String, String)]) -> String {
    let mut encoded: Vec<(String, String)> = query
        .iter()
        .map(|(name, value)| (percent_encode_segment(name), percent_encode_segment(value)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

fn parse_http_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc2822(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    if let Ok(parsed) = DateTime::parse_from_rfc3339(value) {
        return Some(parsed.with_timezone(&Utc));
    }
    if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(value, "%a, %d %b %Y %H:%M:%S GMT") {
        return Some(naive.and_utc());
    }
    DateTime::parse_from_str(value, "%a, %d %b %Y %H:%M:%S %z")
        .ok()
        .map(|parsed| parsed.with_timezone(&Utc))
}

fn unescape_xml(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(index) = rest.find('&') {
        output.push_str(&rest[..index]);
        let after = &rest[index..];
        if let Some(semicolon) = after.find(';') {
            let entity = &after[1..semicolon];
            let replacement = match entity {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ => {
                    let numeric = if let Some(hex) = entity
                        .strip_prefix("#x")
                        .or_else(|| entity.strip_prefix("#X"))
                    {
                        u32::from_str_radix(hex, 16).ok()
                    } else if let Some(decimal) = entity.strip_prefix('#') {
                        decimal.parse::<u32>().ok()
                    } else {
                        None
                    };
                    numeric.and_then(char::from_u32)
                }
            };
            if let Some(ch) = replacement {
                output.push(ch);
                rest = &after[semicolon + 1..];
                continue;
            }
        }
        output.push('&');
        rest = &rest[index + 1..];
    }
    output.push_str(rest);
    output
}

const MAX_LIST_XML_BYTES: usize = 32 * 1024 * 1024;

struct ListPage {
    objects: Vec<ObjectSummary>,
    is_truncated: bool,
    next_continuation_token: Option<String>,
}

fn xml_error(detail: impl fmt::Display) -> StorageError {
    StorageError::Http(format!("ListObjectsV2 XML response {detail}"))
}

/// One structural XML event emitted by [`XmlTokenizer`].
enum XmlEvent<'a> {
    Start { name: &'a str, self_closing: bool },
    End { name: &'a str },
    Text(&'a str),
}

/// A small, bounded structural XML tokenizer (no external dependencies).
///
/// It understands XML declarations / processing instructions, comments,
/// opening tags with arbitrary whitespace and attributes, self-closing tags,
/// closing tags, and raw text runs. Well-formedness (matching tag nesting and
/// EOF checks) is enforced by the consumer.
struct XmlTokenizer<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> XmlTokenizer<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, pos: 0 }
    }

    fn skip_whitespace(&mut self) {
        while let Some(ch) = self.input[self.pos..].chars().next() {
            if ch.is_whitespace() {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
    }

    fn parse_name(&mut self) -> StorageResult<&'a str> {
        let start = self.pos;
        let rest = &self.input[start..];
        let mut chars = rest.char_indices();
        let Some((_, first)) = chars.next() else {
            return Err(xml_error("has an unexpected end of input in a tag name"));
        };
        if !(first.is_ascii_alphabetic() || first == '_' || first == ':') {
            return Err(xml_error("has a malformed tag or attribute name"));
        }
        let mut end = first.len_utf8();
        for (index, ch) in chars {
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | ':') {
                end = index + ch.len_utf8();
            } else {
                break;
            }
        }
        self.pos = start + end;
        Ok(&self.input[start..start + end])
    }

    fn next_event(&mut self) -> StorageResult<Option<XmlEvent<'a>>> {
        loop {
            if self.pos >= self.input.len() {
                return Ok(None);
            }
            let rest = &self.input[self.pos..];
            if let Some(after) = rest.strip_prefix("<!--") {
                let Some(end) = after.find("-->") else {
                    return Err(xml_error("has an unterminated comment"));
                };
                self.pos += 4 + end + 3;
                continue;
            }
            if let Some(after) = rest.strip_prefix("<?") {
                let Some(end) = after.find("?>") else {
                    return Err(xml_error("has an unterminated XML declaration"));
                };
                self.pos += 2 + end + 2;
                continue;
            }
            if rest.starts_with("</") {
                self.pos += 2;
                let name = self.parse_name()?;
                self.skip_whitespace();
                if !self.input[self.pos..].starts_with('>') {
                    return Err(xml_error("has a malformed closing tag"));
                }
                self.pos += 1;
                return Ok(Some(XmlEvent::End { name }));
            }
            if rest.starts_with('<') {
                if rest.starts_with("<!") {
                    return Err(xml_error("contains an unsupported markup declaration"));
                }
                self.pos += 1;
                let name = self.parse_name()?;
                loop {
                    self.skip_whitespace();
                    let rest = &self.input[self.pos..];
                    if rest.starts_with("/>") {
                        self.pos += 2;
                        return Ok(Some(XmlEvent::Start {
                            name,
                            self_closing: true,
                        }));
                    }
                    if rest.starts_with('>') {
                        self.pos += 1;
                        return Ok(Some(XmlEvent::Start {
                            name,
                            self_closing: false,
                        }));
                    }
                    if rest.is_empty() {
                        return Err(xml_error("has an unterminated start tag"));
                    }
                    // Parse an attribute name, optional whitespace, `=`, and a
                    // quoted value. Attribute values are structural only.
                    self.parse_name()?;
                    self.skip_whitespace();
                    if !self.input[self.pos..].starts_with('=') {
                        return Err(xml_error("has a malformed tag attribute"));
                    }
                    self.pos += 1;
                    self.skip_whitespace();
                    let rest = &self.input[self.pos..];
                    let Some(quote) = rest.chars().next().filter(|ch| *ch == '"' || *ch == '\'')
                    else {
                        return Err(xml_error("has an unterminated attribute value"));
                    };
                    self.pos += quote.len_utf8();
                    let after = &self.input[self.pos..];
                    let Some(end) = after.find(quote) else {
                        return Err(xml_error("has an unterminated attribute value"));
                    };
                    self.pos += end + quote.len_utf8();
                }
            }
            let end = rest.find('<').unwrap_or(rest.len());
            let text = &rest[..end];
            self.pos += end;
            if text.is_empty() {
                continue;
            }
            return Ok(Some(XmlEvent::Text(text)));
        }
    }
}

#[derive(Default)]
struct ContentsBuilder {
    key: Option<String>,
    size: u64,
    seen_size: bool,
    etag: Option<String>,
    seen_etag: bool,
    last_modified: Option<DateTime<Utc>>,
    seen_last_modified: bool,
}

struct XmlFrame<'a> {
    name: &'a str,
    text: String,
}

struct ListParser<'a> {
    stack: Vec<XmlFrame<'a>>,
    root_seen: bool,
    root_closed: bool,
    objects: Vec<ObjectSummary>,
    is_truncated: Option<bool>,
    seen_is_truncated: bool,
    next_continuation_token: Option<String>,
    seen_next_continuation_token: bool,
    current_contents: Option<ContentsBuilder>,
}

impl<'a> ListParser<'a> {
    fn new() -> Self {
        Self {
            stack: Vec::new(),
            root_seen: false,
            root_closed: false,
            objects: Vec::new(),
            is_truncated: None,
            seen_is_truncated: false,
            next_continuation_token: None,
            seen_next_continuation_token: false,
            current_contents: None,
        }
    }

    fn is_text_field(name: &str) -> bool {
        matches!(
            name,
            "IsTruncated" | "NextContinuationToken" | "Key" | "Size" | "ETag" | "LastModified"
        )
    }

    fn on_start(&mut self, name: &'a str, self_closing: bool) -> StorageResult<()> {
        let parent = self.stack.last().map(|frame| frame.name);
        if let Some(parent_name) = parent {
            if Self::is_text_field(parent_name) {
                return Err(xml_error(format!(
                    "has nested <{name}> element inside scalar field <{parent_name}>"
                )));
            }
        }
        if self.stack.is_empty() {
            if self.root_closed {
                return Err(xml_error(
                    "has trailing content after the </ListBucketResult> root element",
                ));
            }
            if !self.root_seen {
                if name != "ListBucketResult" {
                    return Err(xml_error("is missing the <ListBucketResult> root element"));
                }
                self.root_seen = true;
            } else {
                return Err(xml_error("has more than one root element"));
            }
        }
        match name {
            "IsTruncated" => {
                if parent != Some("ListBucketResult") {
                    return Err(xml_error(
                        "<IsTruncated> must be a direct child of <ListBucketResult>",
                    ));
                }
                if self.seen_is_truncated {
                    return Err(xml_error("has duplicate <IsTruncated> elements"));
                }
                self.seen_is_truncated = true;
            }
            "NextContinuationToken" => {
                if parent != Some("ListBucketResult") {
                    return Err(xml_error(
                        "<NextContinuationToken> must be a direct child of <ListBucketResult>",
                    ));
                }
                if self.seen_next_continuation_token {
                    return Err(xml_error("has duplicate <NextContinuationToken> elements"));
                }
                self.seen_next_continuation_token = true;
            }
            "Contents" => {
                if parent != Some("ListBucketResult") {
                    return Err(xml_error(
                        "<Contents> must be a direct child of <ListBucketResult>",
                    ));
                }
                if self.current_contents.is_some() {
                    return Err(xml_error("has nested <Contents> elements"));
                }
                self.current_contents = Some(ContentsBuilder::default());
            }
            "Key" | "Size" | "ETag" | "LastModified" => {
                if parent != Some("Contents") || self.current_contents.is_none() {
                    return Err(xml_error(format!(
                        "<{name}> must be inside a <Contents> element"
                    )));
                }
                let Some(contents) = self.current_contents.as_mut() else {
                    return Err(xml_error(format!(
                        "<{name}> must be inside a <Contents> element"
                    )));
                };
                match name {
                    "Key" => {
                        if contents.key.is_some() {
                            return Err(xml_error(
                                "<Contents> block has more than one <Key> element",
                            ));
                        }
                    }
                    "Size" => {
                        if contents.seen_size {
                            return Err(xml_error("has duplicate <Size> elements"));
                        }
                        contents.seen_size = true;
                    }
                    "ETag" => {
                        if contents.seen_etag {
                            return Err(xml_error("has duplicate <ETag> elements"));
                        }
                        contents.seen_etag = true;
                    }
                    "LastModified" => {
                        if contents.seen_last_modified {
                            return Err(xml_error("has duplicate <LastModified> elements"));
                        }
                        contents.seen_last_modified = true;
                    }
                    _ => unreachable!("matched scalar field"),
                }
            }
            _ => {}
        }
        let frame = XmlFrame {
            name,
            text: String::new(),
        };
        if self_closing {
            self.close_frame(frame)
        } else {
            self.stack.push(frame);
            Ok(())
        }
    }

    fn on_end(&mut self, name: &'a str) -> StorageResult<()> {
        let Some(frame) = self.stack.pop() else {
            return Err(xml_error(format!(
                "has an unexpected closing tag </{name}>"
            )));
        };
        if frame.name != name {
            return Err(xml_error(format!(
                "has a mismatched closing tag </{name}> (expected </{}>)",
                frame.name
            )));
        }
        self.close_frame(frame)
    }

    fn on_text(&mut self, text: &str) -> StorageResult<()> {
        let Some(frame) = self.stack.last_mut() else {
            if !text.chars().all(char::is_whitespace) {
                return Err(xml_error(
                    "has non-whitespace content outside <ListBucketResult>",
                ));
            }
            return Ok(());
        };
        if Self::is_text_field(frame.name) {
            frame.text.push_str(text);
        }
        Ok(())
    }

    fn close_frame(&mut self, frame: XmlFrame<'a>) -> StorageResult<()> {
        match frame.name {
            "IsTruncated" => {
                let raw = unescape_xml(&frame.text);
                let value = match raw.trim() {
                    "true" => true,
                    "false" => false,
                    other => {
                        return Err(xml_error(format!(
                            "has invalid <IsTruncated> value {other:?}"
                        )))
                    }
                };
                self.is_truncated = Some(value);
            }
            "NextContinuationToken" => {
                let value = unescape_xml(&frame.text).trim().to_string();
                self.next_continuation_token = if value.is_empty() { None } else { Some(value) };
            }
            "Key" => {
                let key = unescape_xml(&frame.text);
                if key.is_empty() {
                    return Err(xml_error("<Contents> block has an empty <Key> element"));
                }
                let Some(contents) = self.current_contents.as_mut() else {
                    return Err(xml_error("<Key> element is outside a <Contents> block"));
                };
                if contents.key.is_some() {
                    return Err(xml_error(
                        "<Contents> block has more than one <Key> element",
                    ));
                }
                contents.key = Some(key);
            }
            "Size" => {
                let raw = unescape_xml(&frame.text);
                let trimmed = raw.trim();
                let size = trimmed
                    .parse::<u64>()
                    .map_err(|_| xml_error(format!("has invalid <Size> value {trimmed:?}")))?;
                let Some(contents) = self.current_contents.as_mut() else {
                    return Err(xml_error("<Size> element is outside a <Contents> block"));
                };
                contents.size = size;
            }
            "ETag" => {
                let etag = unescape_xml(&frame.text);
                let Some(contents) = self.current_contents.as_mut() else {
                    return Err(xml_error("<ETag> element is outside a <Contents> block"));
                };
                contents.etag = Some(etag);
            }
            "LastModified" => {
                let raw = unescape_xml(&frame.text);
                let trimmed = raw.trim();
                let last_modified = parse_http_datetime(trimmed).ok_or_else(|| {
                    xml_error(format!("has invalid <LastModified> value {trimmed:?}"))
                })?;
                let Some(contents) = self.current_contents.as_mut() else {
                    return Err(xml_error(
                        "<LastModified> element is outside a <Contents> block",
                    ));
                };
                contents.last_modified = Some(last_modified);
            }
            "Contents" => {
                let Some(contents) = self.current_contents.take() else {
                    return Err(xml_error("has an unmatched </Contents> element"));
                };
                let Some(key) = contents.key else {
                    return Err(xml_error("<Contents> block is missing a <Key> element"));
                };
                self.objects.push(ObjectSummary {
                    key,
                    size: contents.size,
                    etag: contents.etag,
                    last_modified: contents.last_modified,
                });
            }
            _ => {}
        }
        if self.stack.is_empty() && frame.name == "ListBucketResult" {
            self.root_closed = true;
        }
        Ok(())
    }

    fn finish(self) -> StorageResult<ListPage> {
        if let Some(frame) = self.stack.last() {
            return Err(xml_error(format!(
                "has an unclosed <{}> element",
                frame.name
            )));
        }
        if !self.root_seen {
            return Err(xml_error("is missing the <ListBucketResult> root element"));
        }
        if !self.root_closed {
            return Err(xml_error("is missing the closing </ListBucketResult> tag"));
        }
        let is_truncated = self
            .is_truncated
            .ok_or_else(|| xml_error("is missing the required <IsTruncated> element"))?;
        Ok(ListPage {
            objects: self.objects,
            is_truncated,
            next_continuation_token: self.next_continuation_token,
        })
    }
}

fn parse_list_objects_v2(xml: &str) -> StorageResult<ListPage> {
    if xml.len() > MAX_LIST_XML_BYTES {
        return Err(StorageError::Http(format!(
            "ListObjectsV2 XML response exceeds maximum size of {MAX_LIST_XML_BYTES} bytes"
        )));
    }
    let xml = xml.strip_prefix('\u{feff}').unwrap_or(xml);
    let mut tokenizer = XmlTokenizer::new(xml);
    let mut parser = ListParser::new();
    while let Some(event) = tokenizer.next_event()? {
        match event {
            XmlEvent::Start { name, self_closing } => parser.on_start(name, self_closing)?,
            XmlEvent::End { name } => parser.on_end(name)?,
            XmlEvent::Text(text) => parser.on_text(text)?,
        }
    }
    parser.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_encoding_preserves_slashes_and_encodes_percent() {
        assert_eq!(percent_encode_key("a/b%20c"), "a/b%2520c");
        assert_eq!(percent_encode_key("a/b c"), "a/b%20c");
        assert_eq!(
            percent_encode_key("meta/objects/sha256-abc-a%2Fb.manifest.json"),
            "meta/objects/sha256-abc-a%252Fb.manifest.json"
        );
    }

    #[test]
    fn canonical_query_is_sorted_and_encoded() {
        let query = vec![
            ("prefix".to_string(), "a/b c".to_string()),
            ("list-type".to_string(), "2".to_string()),
        ];
        assert_eq!(
            canonical_query_string(&query),
            "list-type=2&prefix=a%2Fb%20c"
        );
    }

    #[test]
    fn xml_unescape_handles_named_entities_once() {
        assert_eq!(
            unescape_xml("a&amp;b &lt;c&gt; &quot;d&quot; &apos;e&apos;"),
            "a&b <c> \"d\" 'e'"
        );
        assert_eq!(unescape_xml("&amp;lt;"), "&lt;");
        assert_eq!(unescape_xml("&#34;abc&#x22;"), "\"abc\"");
    }

    #[test]
    fn parses_list_objects_v2_xml() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <Name>bucket</Name>
  <Prefix>meta/</Prefix>
  <KeyCount>2</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok&amp;en</NextContinuationToken>
  <Contents>
    <Key>meta/a&amp;b.json</Key>
    <LastModified>2026-12-24T00:00:00.000Z</LastModified>
    <ETag>&quot;abc123&quot;</ETag>
    <Size>42</Size>
  </Contents>
  <Contents>
    <Key>meta/plain</Key>
    <LastModified>2026-12-23T01:02:03Z</LastModified>
    <ETag>def456</ETag>
    <Size>7</Size>
  </Contents>
</ListBucketResult>"#;
        let page = parse_list_objects_v2(xml).unwrap();
        assert_eq!(page.objects.len(), 2);
        assert_eq!(page.objects[0].key, "meta/a&b.json");
        assert_eq!(page.objects[0].size, 42);
        assert_eq!(page.objects[0].etag.as_deref(), Some("\"abc123\""));
        assert_eq!(
            page.objects[0].last_modified,
            Some(
                DateTime::parse_from_rfc3339("2026-12-24T00:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
        assert_eq!(page.objects[1].key, "meta/plain");
        assert!(page.is_truncated);
        assert_eq!(page.next_continuation_token.as_deref(), Some("tok&en"));
    }

    #[test]
    fn list_objects_v2_parser_rejects_truncated_and_malformed_xml() {
        // Missing root element.
        assert!(parse_list_objects_v2("<Other><IsTruncated>false</IsTruncated></Other>").is_err());

        // Missing closing root element (truncated response).
        assert!(parse_list_objects_v2(
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key></Contents>"
        )
        .is_err());

        // Missing IsTruncated.
        assert!(
            parse_list_objects_v2("<ListBucketResult><Name>b</Name></ListBucketResult>").is_err()
        );

        // Malformed IsTruncated values.
        for value in ["TRUE", "False", "1", "", "yes", "maybe"] {
            let xml =
                format!("<ListBucketResult><IsTruncated>{value}</IsTruncated></ListBucketResult>");
            assert!(
                parse_list_objects_v2(&xml).is_err(),
                "expected IsTruncated={value:?} to be rejected"
            );
        }

        // Truncated <Contents> block without a closing tag.
        let truncated_contents = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><Size>1</Size></ListBucketResult>"#;
        assert!(parse_list_objects_v2(truncated_contents).is_err());

        // <Contents> block missing a <Key> element.
        let missing_key = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Size>1</Size></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(missing_key).is_err());

        // <Contents> block with an empty <Key> element.
        let empty_key = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key></Key><Size>1</Size></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(empty_key).is_err());

        // Valid minimal document with an explicit false value.
        let valid = r#"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"#;
        let page = parse_list_objects_v2(valid).unwrap();
        assert!(page.objects.is_empty());
        assert!(!page.is_truncated);
    }

    #[test]
    fn list_objects_v2_parser_accepts_whitespace_attributes_and_self_closing_tags() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<!-- leading comment -->
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/" >
  <Name>bucket</Name>
  <IsTruncated >false</IsTruncated >
  <NextContinuationToken/>
  <Contents >
    <Key >meta/a&amp;b.json</Key >
    <Size >42</Size >
  </Contents>
</ListBucketResult>
<!-- trailing comment -->"#;
        let page = parse_list_objects_v2(xml).unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].key, "meta/a&b.json");
        assert_eq!(page.objects[0].size, 42);
        assert!(!page.is_truncated);
        assert_eq!(page.next_continuation_token, None);
    }

    #[test]
    fn list_objects_v2_parser_rejects_duplicate_control_elements() {
        let duplicate_is_truncated = r#"<ListBucketResult><IsTruncated>false</IsTruncated><IsTruncated>true</IsTruncated></ListBucketResult>"#;
        assert!(parse_list_objects_v2(duplicate_is_truncated).is_err());

        let duplicate_token = r#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>a</NextContinuationToken><NextContinuationToken>b</NextContinuationToken></ListBucketResult>"#;
        assert!(parse_list_objects_v2(duplicate_token).is_err());

        let duplicate_key = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Key><Key>b</Key></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(duplicate_key).is_err());
    }

    #[test]
    fn list_objects_v2_parser_rejects_duplicate_contents_fields_and_invalid_values() {
        let duplicate_last_modified = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><LastModified>2026-12-24T00:00:00Z</LastModified><LastModified>2020-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(duplicate_last_modified).is_err());

        let duplicate_size = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><Size>1</Size><Size>2</Size></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(duplicate_size).is_err());

        let duplicate_etag = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><ETag>a</ETag><ETag>b</ETag></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(duplicate_etag).is_err());

        for invalid_last_modified in [
            "<LastModified></LastModified>",
            "<LastModified>not-a-timestamp</LastModified>",
            "<LastModified/>",
        ] {
            let xml = format!(
                r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key>{invalid_last_modified}</Contents></ListBucketResult>"#
            );
            assert!(
                parse_list_objects_v2(&xml).is_err(),
                "expected invalid LastModified {invalid_last_modified:?} to be rejected"
            );
        }

        for invalid_size in ["<Size></Size>", "<Size>abc</Size>", "<Size/>"] {
            let xml = format!(
                r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key>{invalid_size}</Contents></ListBucketResult>"#
            );
            assert!(
                parse_list_objects_v2(&xml).is_err(),
                "expected invalid Size {invalid_size:?} to be rejected"
            );
        }

        let valid = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><LastModified>2026-12-24T00:00:00Z</LastModified><ETag>&quot;e&quot;</ETag><Size>3</Size></Contents></ListBucketResult>"#;
        let page = parse_list_objects_v2(valid).unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].size, 3);
        assert_eq!(page.objects[0].etag.as_deref(), Some("\"e\""));
    }

    #[test]
    fn list_objects_v2_parser_rejects_nested_markup_inside_scalar_fields() {
        let nested_key = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>foo<bar/>baz</Key></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(nested_key).is_err());

        let nested_last_modified = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><LastModified>2026-12-24T00:00:00Z<bar/></LastModified></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(nested_last_modified).is_err());

        let child_last_modified = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><LastModified><bar/></LastModified></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(child_last_modified).is_err());

        let nested_is_truncated =
            r#"<ListBucketResult><IsTruncated>false<x/></IsTruncated></ListBucketResult>"#;
        assert!(parse_list_objects_v2(nested_is_truncated).is_err());

        let nested_size = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><Size>12<x/></Size></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(nested_size).is_err());

        let nested_etag = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>meta/a</Key><ETag>e<x/></ETag></Contents></ListBucketResult>"#;
        assert!(parse_list_objects_v2(nested_etag).is_err());
    }

    #[test]
    fn list_objects_v2_parser_rejects_mismatched_unclosed_and_trailing_xml() {
        // Mismatched closing tag.
        assert!(parse_list_objects_v2(
            r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Size></Contents></ListBucketResult>"#
        )
        .is_err());

        // Unclosed element at EOF.
        assert!(parse_list_objects_v2(
            r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Key></Contents>"#
        )
        .is_err());

        // Unterminated start tag at EOF.
        assert!(parse_list_objects_v2(
            r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Key></Contents><"#
        )
        .is_err());

        // Trailing text after the root element.
        assert!(parse_list_objects_v2(
            r#"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>garbage"#
        )
        .is_err());

        // Trailing element after the root element.
        assert!(parse_list_objects_v2(
            r#"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult><Extra/>"#
        )
        .is_err());

        // Non-whitespace content before the root element.
        assert!(parse_list_objects_v2(
            r#"garbage<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"#
        )
        .is_err());

        // Unterminated comment.
        assert!(parse_list_objects_v2(
            r#"<!-- oops <ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"#
        )
        .is_err());

        // Self-closing <Key/> is empty and must be rejected.
        assert!(parse_list_objects_v2(
            r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key/></Contents></ListBucketResult>"#
        )
        .is_err());
    }

    #[test]
    fn parses_http_dates() {
        let parsed = parse_http_datetime("Thu, 24 Dec 2026 00:00:00 GMT").unwrap();
        assert_eq!(parsed.to_rfc3339(), "2026-12-24T00:00:00+00:00");
    }

    #[test]
    fn sigv4_matches_aws_get_object_test_vector() {
        let payload_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let mut headers = BTreeMap::new();
        headers.insert("range".to_string(), "bytes=0-9".to_string());
        headers.insert("x-amz-content-sha256".to_string(), payload_hash.to_string());
        headers.insert("x-amz-date".to_string(), "20130524T000000Z".to_string());
        let (canonical_request, signed_headers) = build_canonical_request(
            "GET",
            "/test.txt",
            "",
            "examplebucket.s3.amazonaws.com",
            &headers,
            payload_hash,
        );
        assert_eq!(signed_headers, "host;range;x-amz-content-sha256;x-amz-date");
        let canonical_hash = sha256_bytes(canonical_request.as_bytes());
        assert_eq!(
            canonical_hash.as_str(),
            "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972"
        );
        let now = DateTime::parse_from_rfc3339("2013-05-24T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let authorization = sign_sigv4(
            "GET",
            "/test.txt",
            "",
            "examplebucket.s3.amazonaws.com",
            &headers,
            payload_hash,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "us-east-1",
            now,
        );
        assert_eq!(
            authorization,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn endpoint_base_path_is_not_duplicated() {
        let config = S3Config {
            endpoint: "http://127.0.0.1:8333/s3/".to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Auto,
        };
        let store = S3ObjectStore::from_config_value(config).unwrap();
        assert_eq!(store.endpoint(), "http://127.0.0.1:8333/s3");
        assert_eq!(store.origin, "http://127.0.0.1:8333");
        assert_eq!(store.bucket_path(), "/s3/bucket");
        assert_eq!(
            store.object_path("meta/snow.flake"),
            "/s3/bucket/meta/snow.flake"
        );
    }

    #[test]
    fn rejects_endpoint_credentials_and_redacts_userinfo() {
        let config = S3Config {
            endpoint: "http://user:pass@127.0.0.1:8333/s3".to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Auto,
        };
        assert!(S3ObjectStore::from_config_value(config).is_err());
        let redacted = redact_url_userinfo("http://user:secret@example.com:8333/s3");
        assert!(!redacted.contains("user"));
        assert!(!redacted.contains("secret"));
        assert!(redacted.contains("REDACTED@example.com:8333"));
    }

    #[tokio::test]
    async fn s3_rejects_malformed_object_keys_before_requests() {
        let config = S3Config {
            endpoint: "http://127.0.0.1:1".to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Off,
        };
        let store = S3ObjectStore::from_config_value(config).unwrap();
        let bad = ".uploads/../meta/snow.flake";
        assert!(store.get_object(bad).await.is_err());
        assert!(store.get_object_stream(bad).await.is_err());
        assert!(store.head_object(bad).await.is_err());
        assert!(store.delete_object(bad).await.is_err());
        assert!(store
            .put_object(PutObjectRequest {
                key: bad.to_string(),
                body: Bytes::new(),
                content_type: None,
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await
            .is_err());
        let body: ByteStream = Box::pin(futures::stream::empty());
        assert!(store
            .put_object_stream(PutObjectStreamRequest {
                key: bad.to_string(),
                body,
                content_length: 0,
                content_sha256_hex:
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
                content_type: None,
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await
            .is_err());
    }

    fn probe_store(endpoint: &str) -> S3ObjectStore {
        let config = S3Config {
            endpoint: endpoint.to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Auto,
        };
        S3ObjectStore::from_config_value(config).unwrap()
    }

    async fn spawn_response_server(
        status: u16,
        response_delay: Duration,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let reason = StatusCode::from_u16(status)
            .ok()
            .and_then(|code| code.canonical_reason())
            .unwrap_or("Test Status");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let request_log = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    let mut scratch = [0u8; 4096];
                    let header_end = loop {
                        let read = match socket.read(&mut scratch).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buffer.extend_from_slice(&scratch[..read]);
                        if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
                    let request_line = headers.lines().next().unwrap_or("").to_string();
                    request_log
                        .lock()
                        .expect("request log lock poisoned")
                        .push(request_line);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            if name.eq_ignore_ascii_case("content-length") {
                                value.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    while buffer.len() < header_end + content_length {
                        let read = match socket.read(&mut scratch).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        buffer.extend_from_slice(&scratch[..read]);
                    }
                    if !response_delay.is_zero() {
                        tokio::time::sleep(response_delay).await;
                    }
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), requests, handle)
    }

    async fn spawn_fixed_status_server(
        status: u16,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        spawn_response_server(status, Duration::ZERO).await
    }

    async fn spawn_malformed_list_server(
        list_xml: String,
    ) -> (
        String,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let flake_bytes = snowstor_core::SnowFlake::empty(Utc::now())
            .canonical_bytes()
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let request_log = Arc::clone(&recorded);
                let list_xml = list_xml.clone();
                let flake_bytes = flake_bytes.clone();
                tokio::spawn(async move {
                    let mut buffer = Vec::new();
                    let mut scratch = [0u8; 4096];
                    let header_end = loop {
                        let read = match socket.read(&mut scratch).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buffer.extend_from_slice(&scratch[..read]);
                        if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
                    let request_line = headers.lines().next().unwrap_or("").to_string();
                    request_log
                        .lock()
                        .expect("request log lock poisoned")
                        .push(request_line.clone());
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            if name.eq_ignore_ascii_case("content-length") {
                                value.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    while buffer.len() < header_end + content_length {
                        let read = match socket.read(&mut scratch).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        buffer.extend_from_slice(&scratch[..read]);
                    }
                    let (status_line, body): (&str, Vec<u8>) = if request_line.starts_with("GET ")
                        && request_line.contains("list-type=2")
                    {
                        ("200 OK", list_xml.as_bytes().to_vec())
                    } else if request_line.starts_with("GET /bucket/meta/snow.flake") {
                        ("200 OK", flake_bytes.clone())
                    } else if request_line.starts_with("DELETE ") {
                        ("204 No Content", Vec::new())
                    } else {
                        ("404 Not Found", Vec::new())
                    };
                    let response = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    if !body.is_empty() {
                        let _ = socket.write_all(&body).await;
                    }
                    let _ = socket.shutdown().await;
                });
            }
        });
        (format!("http://{addr}"), requests, handle)
    }

    #[test]
    fn probe_status_classification_distinguishes_unsupported_auth_and_transient() {
        assert!(!is_transient_status(StatusCode::NOT_IMPLEMENTED));
        assert!(is_transient_status(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(is_transient_status(StatusCode::BAD_GATEWAY));
        assert!(is_transient_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(is_transient_status(StatusCode::GATEWAY_TIMEOUT));
        assert!(is_auth_error(StatusCode::UNAUTHORIZED));
        assert!(is_auth_error(StatusCode::FORBIDDEN));
        assert!(!is_auth_error(StatusCode::NOT_IMPLEMENTED));
    }

    #[tokio::test]
    async fn capability_probe_treats_501_as_unsupported_with_distinct_keys() {
        let (endpoint, requests, handle) = spawn_fixed_status_server(501).await;
        let store = probe_store(&endpoint);
        let caps = store.probe_capabilities().await.unwrap();
        assert!(!caps.checksum_sha256);
        assert!(!caps.if_none_match);
        assert!(!caps.if_match);
        assert!(caps.notes.iter().any(|note| note.contains("501")));
        let cached = store.cached_capabilities().await.unwrap();
        assert_eq!(cached.checksum_sha256, caps.checksum_sha256);
        let lines = requests.lock().expect("request log lock poisoned").clone();
        let put_targets: Vec<String> = lines
            .iter()
            .filter_map(|line| {
                let mut parts = line.split_whitespace();
                match (parts.next(), parts.next()) {
                    (Some("PUT"), Some(target)) => Some(target.to_string()),
                    _ => None,
                }
            })
            .collect();
        assert_eq!(
            put_targets.len(),
            3,
            "expected three distinct probe PUTs: {lines:?}"
        );
        assert!(put_targets
            .iter()
            .any(|target| target.ends_with("-checksum")));
        assert!(put_targets.iter().any(|target| target.ends_with("-inm")));
        assert!(put_targets.iter().any(|target| target.ends_with("-im")));
        assert_eq!(
            put_targets.iter().collect::<HashSet<_>>().len(),
            3,
            "probe keys must be distinct: {put_targets:?}"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn capability_probe_surfaces_auth_errors_instead_of_downgrading() {
        let (endpoint, _requests, handle) = spawn_fixed_status_server(403).await;
        let store = probe_store(&endpoint);
        let result = store.probe_capabilities().await;
        match result {
            Err(StorageError::S3Status { status, .. }) => assert_eq!(status, 403),
            other => panic!("expected S3Status 403, got {other:?}"),
        }
        assert!(store.cached_capabilities().await.is_none());
        handle.abort();
    }

    #[tokio::test]
    async fn capability_probe_does_not_cache_transient_503() {
        let (endpoint, requests, handle) = spawn_fixed_status_server(503).await;
        let store = probe_store(&endpoint);
        for _ in 0..2 {
            let result = store.probe_capabilities().await;
            match result {
                Err(StorageError::Http(message)) => {
                    assert!(
                        message.contains("transient"),
                        "unexpected message: {message}"
                    )
                }
                other => panic!("expected transient Http error, got {other:?}"),
            }
            assert!(store.cached_capabilities().await.is_none());
        }
        let lines = requests.lock().expect("request log lock poisoned").clone();
        let probe_puts = lines.iter().filter(|line| line.starts_with("PUT ")).count();
        assert_eq!(probe_puts, 2, "transient failure must not be cached");
        handle.abort();
    }

    #[tokio::test]
    async fn upload_client_is_constructed_and_supports_streaming_puts() {
        let (endpoint, requests, handle) = spawn_fixed_status_server(200).await;
        let config = S3Config {
            endpoint,
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Off,
        };
        let store = S3ObjectStore::from_config_value(config).unwrap();
        let payload = b"streamed upload body";
        let body: ByteStream = Box::pin(futures::stream::iter(vec![
            Ok::<Bytes, StorageError>(Bytes::from_static(b"streamed ")),
            Ok(Bytes::from_static(b"upload body")),
        ]));
        let response = store
            .put_object_stream(PutObjectStreamRequest {
                key: "blobs/streamed-upload".to_string(),
                body,
                content_length: payload.len() as u64,
                content_sha256_hex: sha256_bytes(payload).as_str().to_string(),
                content_type: Some("application/octet-stream".to_string()),
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await
            .unwrap();
        assert!(response.etag.is_none());
        let lines = requests.lock().expect("request log lock poisoned").clone();
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("PUT /bucket/blobs/streamed-upload")),
            "expected streaming PUT request, got {lines:?}"
        );

        // The dedicated upload client is also built cleanly for non-loopback
        // endpoints, where proxy configuration is left intact.
        let remote_config = S3Config {
            endpoint: "http://s3.example.invalid:8333".to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Off,
        };
        let remote = S3ObjectStore::from_config_value(remote_config).unwrap();
        assert_eq!(remote.endpoint(), "http://s3.example.invalid:8333");
        let _ = &remote.upload_client;
        handle.abort();
    }

    fn streaming_store(endpoint: &str, inactivity: Duration) -> S3ObjectStore {
        let config = S3Config {
            endpoint: endpoint.to_string(),
            bucket: "bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Off,
        };
        S3ObjectStore::from_config_value(config)
            .unwrap()
            .with_upload_inactivity_timeout(inactivity)
    }

    #[tokio::test]
    async fn streaming_upload_progress_resets_inactivity_timeout() {
        let (endpoint, requests, handle) = spawn_fixed_status_server(200).await;
        let store = streaming_store(&endpoint, Duration::from_millis(250));
        let payload: String = (0..8).map(|index| format!("chunk-{index}")).collect();
        let body: ByteStream = Box::pin(futures::stream::unfold(0usize, |index| async move {
            if index >= 8 {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            let chunk = format!("chunk-{index}");
            Some((Ok::<Bytes, StorageError>(Bytes::from(chunk)), index + 1))
        }));
        let started = std::time::Instant::now();
        let response = store
            .put_object_stream(PutObjectStreamRequest {
                key: "blobs/progressing-upload".to_string(),
                body,
                content_length: payload.len() as u64,
                content_sha256_hex: sha256_bytes(payload.as_bytes()).as_str().to_string(),
                content_type: Some("application/octet-stream".to_string()),
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await
            .unwrap();
        assert!(response.etag.is_none());
        assert!(
            started.elapsed() >= Duration::from_millis(700),
            "upload should have progressed across multiple inactivity windows"
        );
        assert_eq!(
            store
                .upload_client_request_count
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(
            store
                .bounded_client_request_count
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        let lines = requests.lock().expect("request log lock poisoned").clone();
        assert!(lines
            .iter()
            .any(|line| line.starts_with("PUT /bucket/blobs/progressing-upload")));
        handle.abort();
    }

    #[tokio::test]
    async fn streaming_upload_stalled_body_times_out() {
        let (endpoint, _requests, handle) = spawn_fixed_status_server(200).await;
        let store = streaming_store(&endpoint, Duration::from_millis(250));
        let body: ByteStream = Box::pin(futures::stream::unfold(0usize, |index| async move {
            if index == 0 {
                Some((Ok::<Bytes, StorageError>(Bytes::from_static(b"partial")), 1))
            } else {
                std::future::pending::<()>().await;
                None
            }
        }));
        let started = std::time::Instant::now();
        let result = store
            .put_object_stream(PutObjectStreamRequest {
                key: "blobs/stalled-body".to_string(),
                body,
                content_length: 1024,
                content_sha256_hex: "0".repeat(64),
                content_type: None,
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await;
        let elapsed = started.elapsed();
        match result {
            Err(StorageError::Http(message)) => {
                assert!(
                    message.contains("inactivity timeout"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected upload inactivity timeout, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_secs(2),
            "inactivity timeout took too long: {elapsed:?}"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn streaming_upload_stalled_response_headers_times_out() {
        let (endpoint, _requests, handle) =
            spawn_response_server(200, Duration::from_secs(2)).await;
        let store = streaming_store(&endpoint, Duration::from_millis(250));
        let payload = b"complete upload body";
        let body: ByteStream = Box::pin(futures::stream::iter(vec![Ok::<Bytes, StorageError>(
            Bytes::from_static(payload),
        )]));
        let started = std::time::Instant::now();
        let result = store
            .put_object_stream(PutObjectStreamRequest {
                key: "blobs/stalled-response".to_string(),
                body,
                content_length: payload.len() as u64,
                content_sha256_hex: sha256_bytes(payload).as_str().to_string(),
                content_type: None,
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await;
        let elapsed = started.elapsed();
        match result {
            Err(StorageError::Http(message)) => {
                assert!(
                    message.contains("inactivity timeout"),
                    "unexpected message: {message}"
                );
            }
            other => panic!("expected upload inactivity timeout, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_secs(1),
            "inactivity timeout took too long: {elapsed:?}"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn streaming_upload_stalled_error_body_times_out() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut buffer = Vec::new();
            let mut scratch = [0u8; 4096];
            let header_end = loop {
                let read = match socket.read(&mut scratch).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                buffer.extend_from_slice(&scratch[..read]);
                if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            while buffer.len() < header_end + content_length {
                let read = match socket.read(&mut scratch).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                buffer.extend_from_slice(&scratch[..read]);
            }
            // Send HTTP 500 headers declaring a 4096-byte body, send only a partial
            // prefix, and stall without closing or completing the error body.
            let partial =
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4096\r\nConnection: close\r\n\r\npartial error body";
            let _ = socket.write_all(partial).await;
            let _ = socket.flush().await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let store = streaming_store(&format!("http://{addr}"), Duration::from_millis(250));
        let payload = b"upload triggering stalled error body";
        let body: ByteStream = Box::pin(futures::stream::iter(vec![Ok::<Bytes, StorageError>(
            Bytes::from_static(payload),
        )]));
        let started = std::time::Instant::now();
        let result = store
            .put_object_stream(PutObjectStreamRequest {
                key: "blobs/stalled-error-body".to_string(),
                body,
                content_length: payload.len() as u64,
                content_sha256_hex: sha256_bytes(payload).as_str().to_string(),
                content_type: None,
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await;
        let elapsed = started.elapsed();
        match result {
            Err(StorageError::S3Status { status, body, .. }) => {
                assert_eq!(status, 500);
                assert!(
                    body.contains("partial error body"),
                    "expected partial error body to be preserved, got {body:?}"
                );
                assert!(
                    body.contains("timed out"),
                    "expected timeout annotation in error body, got {body:?}"
                );
            }
            other => panic!("expected S3Status 500 with bounded timeout, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_secs(1),
            "stalled error body read took too long: {elapsed:?}"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn streaming_upload_oversized_error_body_is_truncated() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut buffer = Vec::new();
            let mut scratch = [0u8; 4096];
            let header_end = loop {
                let read = match socket.read(&mut scratch).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                buffer.extend_from_slice(&scratch[..read]);
                if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            while buffer.len() < header_end + content_length {
                let read = match socket.read(&mut scratch).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                buffer.extend_from_slice(&scratch[..read]);
            }
            let oversized = vec![b'E'; MAX_ERROR_BODY_BYTES * 2];
            let header = format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                oversized.len()
            );
            let _ = socket.write_all(header.as_bytes()).await;
            let _ = socket.write_all(&oversized).await;
            let _ = socket.shutdown().await;
        });

        let store = streaming_store(&format!("http://{addr}"), Duration::from_secs(2));
        let payload = b"upload triggering oversized error body";
        let body: ByteStream = Box::pin(futures::stream::iter(vec![Ok::<Bytes, StorageError>(
            Bytes::from_static(payload),
        )]));
        let result = store
            .put_object_stream(PutObjectStreamRequest {
                key: "blobs/oversized-error-body".to_string(),
                body,
                content_length: payload.len() as u64,
                content_sha256_hex: sha256_bytes(payload).as_str().to_string(),
                content_type: None,
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await;
        match result {
            Err(StorageError::S3Status { status, body, .. }) => {
                assert_eq!(status, 500);
                assert!(
                    body.ends_with("...(truncated)"),
                    "expected truncation suffix, got len={}",
                    body.len()
                );
                assert_eq!(body.len(), MAX_ERROR_BODY_BYTES + "...(truncated)".len());
            }
            other => panic!("expected truncated S3Status 500, got {other:?}"),
        }
        handle.abort();
    }

    #[tokio::test]
    async fn buffered_put_object_uses_bounded_client() {
        let (endpoint, _requests, handle) =
            spawn_response_server(200, Duration::from_millis(150)).await;
        let store = streaming_store(&endpoint, Duration::from_millis(50));
        let response = store
            .put_object(PutObjectRequest {
                key: "meta/buffered".to_string(),
                body: Bytes::from_static(b"buffered metadata"),
                content_type: Some("application/json".to_string()),
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await
            .unwrap();
        assert!(response.etag.is_none());
        assert_eq!(
            store
                .bounded_client_request_count
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(
            store
                .upload_client_request_count
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        handle.abort();
    }

    #[tokio::test]
    async fn gc_fails_closed_before_deleting_on_malformed_list_xml() {
        let malformed_documents = [
            r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>blobs/a</Key><LastModified>2026-12-24T00:00:00Z</LastModified><LastModified>2020-01-01T00:00:00Z</LastModified></Contents></ListBucketResult>"#,
            r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>blobs/a<bad/>tail</Key></Contents></ListBucketResult>"#,
        ];
        for list_xml in malformed_documents {
            let (endpoint, requests, handle) =
                spawn_malformed_list_server(list_xml.to_string()).await;
            let s3 = streaming_store(&endpoint, Duration::from_secs(300));
            let store = crate::SnowStore::new(
                Arc::new(s3),
                snowstor_core::GcConfig {
                    grace_period_secs: 0,
                },
                snowstor_core::FlakeConfig {
                    history_retention: 0,
                },
                ConditionalWriteMode::Off,
            );
            let result = store.gc(crate::GcOptions::default()).await;
            assert!(
                matches!(result, Err(StorageError::Http(_))),
                "expected malformed ListObjectsV2 XML error, got {result:?}"
            );
            let lines = requests.lock().expect("request log lock poisoned").clone();
            assert!(
                lines
                    .iter()
                    .any(|line| line.starts_with("GET ") && line.contains("list-type=2")),
                "expected ListObjectsV2 request, got {lines:?}"
            );
            assert!(
                !lines.iter().any(|line| line.starts_with("DELETE ")),
                "GC must issue zero DELETE requests on malformed ListObjectsV2 XML: {lines:?}"
            );
            handle.abort();
        }
    }
}
