//! Axum router, application state, and RESTful API handlers.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;

use axum::body::{to_bytes, Body};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use snowstor_core::{
    BlobKey, ClosureResult, ContentEntry, Manifest, ServerConfig, SnowFlake, SnowPath, TreeDiff,
    TreeKey,
};
use snowstor_sidecar::{SidecarDb, SidecarResult};
use snowstor_storage::{
    BlobUploadResult, CascadeUpdateResult, GcOptions, GcReport, ManifestPutResult, ScrubReport,
    SnowStore, StorageError, TreePutResult,
};
use tokio::sync::{Mutex, Semaphore};

use crate::dto::{
    AckResponse, CacheTreesRequest, CacheTreesResponse, CachedTreeLocation, CommittedObjectRecord,
    CreateTreeRequest, CueIdResponse, DeriveObjectRequest, ExpectedGenerationRequest,
    FlakeHistoryResponse, FlakeResponse, GcRequest, HealthResponse, PassiveCueInput,
    PassiveCueRecord, PinObjectRequest, PinTreeRequest, ReferrersResponse, RollbackRequest,
    SemanticStateRecord, TodoResponse,
};
use crate::error::ApiError;

/// Marker embedded in HTTP/3 request-body limit errors so the router can map
/// them back to a `413 Payload Too Large` response.
pub(crate) const PAYLOAD_TOO_LARGE_MARKER: &str = "snowstor payload too large";

/// Shared application state for API handlers.
#[derive(Clone)]
pub struct AppState {
    /// High-level SnowStor storage facade.
    pub store: Arc<SnowStore>,
    /// Optional local SQLite sidecar database.
    pub sidecar: Option<Arc<Mutex<SidecarDb>>>,
    /// Plaintext HTTP/1.1 + h2c listener address.
    pub http_addr: SocketAddr,
    /// TLS HTTPS listener address, when enabled.
    pub tls_addr: Option<SocketAddr>,
    /// UDP HTTP/3 port, when enabled.
    pub h3_port: Option<u16>,
    /// Maximum accepted JSON request body size in bytes.
    pub max_json_body_bytes: usize,
    /// Maximum accepted blob upload size in bytes.
    pub max_blob_bytes: u64,
    /// Maximum request handling time in seconds.
    pub request_timeout_secs: u64,
    /// Short deadline for best-effort sidecar work decoupled from the HTTP
    /// request timeout so stalled sidecar work never fails a committed S3 write.
    pub sidecar_best_effort_timeout: Duration,
    /// Bounded permits for detached background best-effort sidecar tasks.
    pub sidecar_bg_permits: Arc<Semaphore>,
}

impl AppState {
    /// Construct a new application state value using the default server limits.
    pub fn new(
        store: Arc<SnowStore>,
        sidecar: Option<SidecarDb>,
        http_addr: SocketAddr,
        tls_addr: Option<SocketAddr>,
        h3_port: Option<u16>,
    ) -> Self {
        let defaults = ServerConfig::default();
        Self {
            store,
            sidecar: sidecar.map(|db| Arc::new(Mutex::new(db))),
            http_addr,
            tls_addr,
            h3_port,
            max_json_body_bytes: defaults.max_json_body_bytes,
            max_blob_bytes: defaults.max_blob_bytes,
            request_timeout_secs: defaults.request_timeout_secs,
            sidecar_best_effort_timeout: Duration::from_secs(2),
            sidecar_bg_permits: Arc::new(Semaphore::new(32)),
        }
    }

    /// Replace the shared sidecar handle with an externally constructed handle.
    ///
    /// This allows callers (and tests) to share the same async mutex around the
    /// sidecar database handle.
    pub fn with_shared_sidecar(mut self, sidecar: Arc<Mutex<SidecarDb>>) -> Self {
        self.sidecar = Some(sidecar);
        self
    }

    /// Replace the short deadline applied to best-effort sidecar work.
    pub fn with_sidecar_best_effort_timeout(mut self, timeout: Duration) -> Self {
        self.sidecar_best_effort_timeout = timeout;
        self
    }

    /// Replace all request body and timeout limits at once.
    pub fn with_limits(
        mut self,
        max_json_body_bytes: usize,
        max_blob_bytes: u64,
        request_timeout_secs: u64,
    ) -> Self {
        self.max_json_body_bytes = max_json_body_bytes;
        self.max_blob_bytes = max_blob_bytes;
        self.request_timeout_secs = request_timeout_secs;
        self
    }

    /// Replace the maximum accepted JSON request body size.
    pub fn with_max_json_body_bytes(mut self, max_json_body_bytes: usize) -> Self {
        self.max_json_body_bytes = max_json_body_bytes;
        self
    }

    /// Replace the maximum accepted blob upload size.
    pub fn with_max_blob_bytes(mut self, max_blob_bytes: u64) -> Self {
        self.max_blob_bytes = max_blob_bytes;
        self
    }

    /// Replace the maximum request handling time in seconds.
    pub fn with_request_timeout_secs(mut self, request_timeout_secs: u64) -> Self {
        self.request_timeout_secs = request_timeout_secs;
        self
    }
}

/// Build the complete SnowStor REST API router.
///
/// Ordinary metadata JSON routes are guarded by the whole-request timeout
/// middleware, while streaming blob transfers and long-running administrative
/// operations (GC and scrub) are deliberately exempt so that multi-GiB
/// transfers and destructive sweeps are never cancelled mid-operation.
pub fn build_router(state: AppState) -> Router {
    let timeout_state = state.clone();
    let timed_routes = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/objects", post(put_object))
        .route("/v1/objects/{snow_path}/derive", post(derive_object))
        .route("/v1/objects/{snow_path}", get(get_object))
        .route("/v1/objects/{snow_path}/closure", get(get_closure))
        .route("/v1/objects/{snow_path}/referrers", get(get_referrers))
        .route("/v1/trees", get(get_tree_by_query).post(create_tree))
        .route("/v1/trees/diff", get(diff_trees))
        .route("/v1/trees/{*tree_key}", get(get_tree_by_path))
        .route("/v1/flake", get(get_flake))
        .route("/v1/flake/history", get(get_flake_history))
        .route(
            "/v1/flake/trees/{tree_id}",
            post(pin_tree).delete(unpin_tree),
        )
        .route("/v1/flake/pins", post(pin_object))
        .route("/v1/flake/pins/{snow_path}", delete(unpin_object))
        .route("/v1/flake/rollback", post(rollback_flake))
        .route("/v1/sidecar/cues", post(record_cue))
        .route("/v1/sidecar/cues/{snow_path}", get(list_cues))
        .route("/v1/sidecar/committed", post(record_committed))
        .route("/v1/sidecar/todo", get(get_todo))
        .route(
            "/v1/sidecar/semantic/{snow_path}",
            post(upsert_semantic).get(get_semantic),
        )
        .route("/v1/sidecar/trees/cache", post(cache_trees))
        .route("/v1/sidecar/trees/lookup/{snow_path}", get(lookup_trees))
        .layer(axum::middleware::from_fn_with_state(
            timeout_state,
            request_timeout_middleware,
        ));

    let untimed_routes = Router::new()
        .route("/v1/blobs", post(upload_blob_stream))
        .route(
            "/v1/blobs/{blob_key}",
            put(put_blob_with_key).head(head_blob).get(get_blob),
        )
        .route("/v1/gc", post(run_gc))
        .route("/v1/scrub", post(run_scrub));

    timed_routes
        .merge(untimed_routes)
        .layer(DefaultBodyLimit::disable())
        .fallback(not_found)
        .with_state(state)
}

async fn not_found(uri: axum::http::Uri) -> ApiError {
    ApiError::NotFound(format!("route {}", uri.path()))
}

async fn request_timeout_middleware(
    State(state): State<AppState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let timeout = Duration::from_secs(state.request_timeout_secs.max(1));
    match tokio::time::timeout(timeout, next.run(request)).await {
        Ok(response) => response,
        Err(_) => ApiError::RequestTimeout.into_response(),
    }
}

// ---------------------------------------------------------------------------
// Request helpers
// ---------------------------------------------------------------------------

fn is_payload_limit_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if source.is::<http_body_util::LengthLimitError>() {
            return true;
        }
        if let Some(io_err) = source.downcast_ref::<std::io::Error>() {
            if io_err.to_string().contains(PAYLOAD_TOO_LARGE_MARKER) {
                return true;
            }
        }
        current = source.source();
    }
    false
}

fn body_stream_error(err: axum::Error, max_blob_bytes: u64) -> StorageError {
    if is_payload_limit_error(&err) {
        return StorageError::PayloadTooLarge {
            limit: max_blob_bytes,
        };
    }
    StorageError::Http(err.to_string())
}

async fn read_body(state: &AppState, body: Body) -> Result<Bytes, ApiError> {
    let limit = state.max_json_body_bytes;
    match to_bytes(body, limit).await {
        Ok(bytes) => Ok(bytes),
        Err(err) if is_payload_limit_error(&err) => Err(ApiError::PayloadTooLarge(format!(
            "request body exceeds limit of {limit} bytes"
        ))),
        Err(err) => Err(ApiError::BadRequest(format!(
            "failed to read request body: {err}"
        ))),
    }
}

fn parse_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    serde_json::from_slice(bytes)
        .map_err(|err| ApiError::BadRequest(format!("invalid JSON body: {err}")))
}

fn parse_blob_key(value: &str) -> Result<BlobKey, ApiError> {
    BlobKey::parse(value).map_err(ApiError::from)
}

fn parse_tree_key(value: &str) -> Result<TreeKey, ApiError> {
    TreeKey::parse(value).map_err(ApiError::from)
}

fn parse_snow_path(raw: &str) -> Result<SnowPath, ApiError> {
    SnowPath::parse(raw).map_err(ApiError::from)
}

fn required_query(query: &HashMap<String, String>, name: &str) -> Result<String, ApiError> {
    query
        .get(name)
        .cloned()
        .ok_or_else(|| ApiError::BadRequest(format!("missing query parameter `{name}`")))
}

async fn expected_generation_from(
    state: &AppState,
    query: &HashMap<String, String>,
    body: Body,
) -> Result<u64, ApiError> {
    if let Some(value) = query.get("expected_generation") {
        return value.parse::<u64>().map_err(|_| {
            ApiError::BadRequest(format!("invalid expected_generation value `{value}`"))
        });
    }
    let bytes = read_body(state, body).await?;
    if bytes.is_empty() {
        return Err(ApiError::BadRequest(
            "expected_generation is required as a query parameter or JSON body field".to_string(),
        ));
    }
    let request: ExpectedGenerationRequest = parse_json(&bytes)?;
    Ok(request.expected_generation)
}

fn require_sidecar(state: &AppState) -> Result<Arc<Mutex<SidecarDb>>, ApiError> {
    state.sidecar.clone().ok_or(ApiError::SidecarDisabled)
}

async fn run_sidecar<T, F>(sidecar: SidecarDb, f: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce(SidecarDb) -> SidecarResult<T> + Send + 'static,
{
    tokio::task::spawn_blocking(move || f(sidecar))
        .await
        .map_err(|err| ApiError::Internal(format!("sidecar task failed: {err}")))?
        .map_err(ApiError::from)
}

async fn run_sidecar_locked<T, F>(sidecar: Arc<Mutex<SidecarDb>>, f: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce(SidecarDb) -> SidecarResult<T> + Send + 'static,
{
    let db = sidecar.lock().await.clone();
    run_sidecar(db, f).await
}

/// Run best-effort sidecar work on a bounded detached background task fully
/// decoupled from the HTTP request future and timeout.
///
/// A failed or timed-out background sidecar operation only logs a warning; it
/// never turns an already-committed S3 write into an HTTP error (in particular
/// never HTTP 408 Request Timeout). When the background queue is saturated the
/// non-critical bookkeeping is skipped immediately.
async fn run_sidecar_best_effort<F>(state: &AppState, label: &'static str, work: F)
where
    F: Future<Output = Result<(), String>> + Send + 'static,
{
    let Ok(permit) = Arc::clone(&state.sidecar_bg_permits).try_acquire_owned() else {
        tracing::warn!(
            label,
            "best-effort sidecar background queue saturated; skipping non-critical bookkeeping"
        );
        return;
    };
    let timeout = state.sidecar_best_effort_timeout;
    tokio::spawn(async move {
        let mut work_handle = tokio::spawn(async move {
            let _permit = permit;
            work.await
        });
        match tokio::time::timeout(timeout, &mut work_handle).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(message))) => {
                tracing::warn!(label, error = %message, "best-effort sidecar operation failed");
            }
            Ok(Err(err)) => {
                tracing::warn!(
                    label,
                    error = %err,
                    "best-effort sidecar background task failed"
                );
            }
            Err(_) => {
                tracing::warn!(
                    label,
                    "best-effort sidecar operation timed out; core S3 commit succeeded"
                );
            }
        }
    });
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

async fn health(State(state): State<AppState>) -> Result<Json<HealthResponse>, ApiError> {
    let capabilities = state.store.capabilities().await?;
    let mut protocols = vec!["http/1.1".to_string(), "h2c".to_string()];
    if state.tls_addr.is_some() {
        protocols.push("h2".to_string());
    }
    if state.h3_port.is_some() {
        protocols.push("h3".to_string());
    }
    Ok(Json(HealthResponse {
        status: "ok".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        protocols,
        http_addr: state.http_addr,
        tls_addr: state.tls_addr,
        h3_port: state.h3_port,
        capabilities,
    }))
}

// ---------------------------------------------------------------------------
// Blobs
// ---------------------------------------------------------------------------

async fn put_blob_with_key(
    State(state): State<AppState>,
    Path(blob_key): Path<String>,
    body: Body,
) -> Result<Response, ApiError> {
    let key = parse_blob_key(&blob_key)?;
    let limit = state.max_blob_bytes;
    let stream = body
        .into_data_stream()
        .map(move |chunk| chunk.map_err(|err| body_stream_error(err, limit)));
    match state
        .store
        .put_blob_with_key_stream(&key, Box::pin(stream), Some(limit))
        .await
    {
        Ok(result) => {
            let status = if result.deduplicated {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            Ok((status, Json(result)).into_response())
        }
        Err(StorageError::UploadDigestMismatch {
            expected, actual, ..
        }) => Err(ApiError::UploadHashMismatch { expected, actual }),
        Err(err) => Err(ApiError::from(err)),
    }
}

async fn upload_blob_stream(
    State(state): State<AppState>,
    body: Body,
) -> Result<(StatusCode, Json<BlobUploadResult>), ApiError> {
    let limit = state.max_blob_bytes;
    let stream = body
        .into_data_stream()
        .map(move |chunk| chunk.map_err(|err| body_stream_error(err, limit)));
    let result = state
        .store
        .put_blob_stream_bounded(Box::pin(stream), Some(limit))
        .await?;
    let status = if result.deduplicated {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(result)))
}

async fn head_blob(
    State(state): State<AppState>,
    Path(blob_key): Path<String>,
) -> Result<Response, ApiError> {
    let key = parse_blob_key(&blob_key)?;
    match state.store.head_blob(&key).await? {
        Some(size) => {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::OK;
            let content_length = HeaderValue::from_str(&size.to_string())
                .map_err(|err| ApiError::Validation(err.to_string()))?;
            response
                .headers_mut()
                .insert(CONTENT_LENGTH, content_length);
            Ok(response)
        }
        None => Err(ApiError::NotFound(key.s3_key())),
    }
}

async fn get_blob(
    State(state): State<AppState>,
    Path(blob_key): Path<String>,
) -> Result<Response, ApiError> {
    let key = parse_blob_key(&blob_key)?;
    let (stream, content_length) = state.store.get_blob_stream(&key).await?;
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Some(length) = content_length {
        let content_length = HeaderValue::from_str(&length.to_string())
            .map_err(|err| ApiError::Validation(err.to_string()))?;
        headers.insert(CONTENT_LENGTH, content_length);
    }
    let etag = HeaderValue::from_str(&format!("\"{}\"", key.hex()))
        .map_err(|err| ApiError::Validation(err.to_string()))?;
    headers.insert(ETAG, etag);
    let digest =
        HeaderValue::from_str(key.as_str()).map_err(|err| ApiError::Validation(err.to_string()))?;
    headers.insert(HeaderName::from_static("x-snowstor-digest"), digest);
    Ok(response)
}

// ---------------------------------------------------------------------------
// Objects
// ---------------------------------------------------------------------------

async fn put_object(
    State(state): State<AppState>,
    body: Body,
) -> Result<(StatusCode, Json<ManifestPutResult>), ApiError> {
    let bytes = read_body(&state, body).await?;
    let manifest: Manifest = parse_json(&bytes)?;
    let result = state.store.put_manifest(&manifest).await?;
    if let Some(sidecar) = state.sidecar.clone() {
        let record = committed_record_for(&manifest, &result.snow_path, Utc::now());
        record_committed_best_effort(&state, sidecar, record).await;
    }
    Ok((StatusCode::CREATED, Json(result)))
}

async fn derive_object(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
    body: Body,
) -> Result<Json<CascadeUpdateResult>, ApiError> {
    let old_snow_path = parse_snow_path(&decoded)?;
    let bytes = read_body(&state, body).await?;
    let request: DeriveObjectRequest = parse_json(&bytes)?;
    let result = state
        .store
        .derive_object_cascade(
            &old_snow_path,
            &request.manifest,
            request.expected_generation,
            request.tree_ids.as_deref(),
        )
        .await?;
    if let Some(sidecar) = state.sidecar.clone() {
        let committed_at = Utc::now();
        let store = Arc::clone(&state.store);
        let new_manifest = request.manifest.clone();
        let new_path = result.new_path.clone();
        let derived_paths: Vec<SnowPath> = result.derived_objects.values().cloned().collect();
        let updated_tree_keys: Vec<TreeKey> = result.updated_trees.values().cloned().collect();
        run_sidecar_best_effort(&state, "derive sidecar records", async move {
            let record = committed_record_for(&new_manifest, &new_path, committed_at);
            let db = sidecar.lock().await.clone();
            run_sidecar(db, move |db| db.record_committed_object(&record))
                .await
                .map_err(|err| format!("failed to record committed object in sidecar: {err}"))?;
            for new_ancestor_path in derived_paths {
                match store.get_manifest(&new_ancestor_path).await {
                    Ok(ancestor_manifest) => {
                        let record = committed_record_for(
                            &ancestor_manifest,
                            &new_ancestor_path,
                            committed_at,
                        );
                        let db = sidecar.lock().await.clone();
                        run_sidecar(db, move |db| db.record_committed_object(&record))
                            .await
                            .map_err(|err| {
                                format!(
                                    "failed to record derived ancestor {} in sidecar: {err}",
                                    new_ancestor_path.as_str()
                                )
                            })?;
                    }
                    Err(err) => tracing::warn!(
                        snow_path = %new_ancestor_path,
                        error = %err,
                        "failed to fetch derived ancestor manifest for sidecar record"
                    ),
                }
            }
            for tree_key in updated_tree_keys {
                let label = tree_key.as_str().to_string();
                match store.get_tree(&tree_key).await {
                    Ok(tree) => {
                        let db = sidecar.lock().await.clone();
                        run_sidecar(db, move |db| db.cache_fs_tree(&tree_key, &tree).map(|_| ()))
                            .await
                            .map_err(|err| {
                                format!("failed to cache FsTree {label} in sidecar: {err}")
                            })?;
                    }
                    Err(err) => tracing::warn!(
                        tree_key = %label,
                        error = %err,
                        "failed to fetch updated FsTree for sidecar cache"
                    ),
                }
            }
            Ok(())
        })
        .await;
    }
    Ok(Json(result))
}

async fn get_object(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
) -> Result<Json<Manifest>, ApiError> {
    let snow_path = parse_snow_path(&decoded)?;
    let manifest = state.store.get_manifest(&snow_path).await?;
    Ok(Json(manifest))
}

async fn get_closure(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
) -> Result<Json<ClosureResult>, ApiError> {
    let snow_path = parse_snow_path(&decoded)?;
    let closure = state.store.compute_closure(&snow_path).await?;
    Ok(Json(closure))
}

async fn get_referrers(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
) -> Result<Json<ReferrersResponse>, ApiError> {
    let snow_path = parse_snow_path(&decoded)?;
    let referrers: Vec<SnowPath> = state
        .store
        .compute_referrers(&snow_path)
        .await?
        .into_iter()
        .collect();
    Ok(Json(ReferrersResponse {
        snow_path,
        referrers,
    }))
}

// ---------------------------------------------------------------------------
// Trees
// ---------------------------------------------------------------------------

async fn create_tree(
    State(state): State<AppState>,
    body: Body,
) -> Result<(StatusCode, Json<TreePutResult>), ApiError> {
    let bytes = read_body(&state, body).await?;
    let request: CreateTreeRequest = parse_json(&bytes)?;
    let tree = request.into_tree();
    let result = state.store.put_tree(&tree).await?;
    if let Some(sidecar) = state.sidecar.clone() {
        let tree_key = result.tree_key.clone();
        run_sidecar_best_effort(&state, "cache FsTree in sidecar", async move {
            let db = sidecar.lock().await.clone();
            run_sidecar(db, move |db| db.cache_fs_tree(&tree_key, &tree))
                .await
                .map(|_| ())
                .map_err(|err| format!("failed to cache FsTree in sidecar: {err}"))
        })
        .await;
    }
    Ok((StatusCode::CREATED, Json(result)))
}

async fn get_tree_by_query(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, ApiError> {
    let key = query
        .get("tree_key")
        .or_else(|| query.get("key"))
        .cloned()
        .ok_or_else(|| ApiError::BadRequest("missing query parameter `tree_key`".to_string()))?;
    let tree_key = parse_tree_key(&key)?;
    tree_response(&state, &tree_key, query.get("format").map(String::as_str)).await
}

async fn get_tree_by_path(
    State(state): State<AppState>,
    Path(tree_key): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Response, ApiError> {
    let tree_key = parse_tree_key(&tree_key)?;
    tree_response(&state, &tree_key, query.get("format").map(String::as_str)).await
}

async fn tree_response(
    state: &AppState,
    tree_key: &TreeKey,
    format: Option<&str>,
) -> Result<Response, ApiError> {
    match format {
        None | Some("json") => {
            let tree = state.store.get_tree(tree_key).await?;
            Ok(Json(tree).into_response())
        }
        Some("raw") => {
            let bytes = state.store.get_tree_persisted_bytes(tree_key).await?;
            let mut response = Response::new(Body::from(bytes));
            *response.status_mut() = StatusCode::OK;
            let headers = response.headers_mut();
            headers.insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            let digest = HeaderValue::from_str(&format!("sha256-{}", tree_key.digest()))
                .map_err(|err| ApiError::Validation(err.to_string()))?;
            headers.insert(HeaderName::from_static("x-snowstor-digest"), digest);
            Ok(response)
        }
        Some(other) => Err(ApiError::BadRequest(format!(
            "unsupported tree format `{other}` (expected `json` or `raw`)"
        ))),
    }
}

async fn diff_trees(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<TreeDiff>, ApiError> {
    let from = parse_tree_key(&required_query(&query, "from")?)?;
    let to = parse_tree_key(&required_query(&query, "to")?)?;
    let diff = state.store.diff_trees(&from, &to).await?;
    Ok(Json(diff))
}

// ---------------------------------------------------------------------------
// Snow Flake
// ---------------------------------------------------------------------------

async fn get_flake(State(state): State<AppState>) -> Result<Json<FlakeResponse>, ApiError> {
    let (flake, etag) = state.store.get_flake().await?;
    Ok(Json(FlakeResponse { flake, etag }))
}

async fn get_flake_history(
    State(state): State<AppState>,
) -> Result<Json<FlakeHistoryResponse>, ApiError> {
    let history = state.store.get_flake_history().await?;
    Ok(Json(FlakeHistoryResponse { history }))
}

async fn pin_tree(
    State(state): State<AppState>,
    Path(tree_id): Path<String>,
    body: Body,
) -> Result<Json<SnowFlake>, ApiError> {
    let bytes = read_body(&state, body).await?;
    let request: PinTreeRequest = parse_json(&bytes)?;
    let flake = state
        .store
        .pin_tree(&tree_id, request.expected_generation, request.tree_key)
        .await?;
    Ok(Json(flake))
}

async fn unpin_tree(
    State(state): State<AppState>,
    Path(tree_id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    body: Body,
) -> Result<Json<SnowFlake>, ApiError> {
    let expected_generation = expected_generation_from(&state, &query, body).await?;
    let flake = state
        .store
        .unpin_tree(&tree_id, expected_generation)
        .await?;
    Ok(Json(flake))
}

async fn pin_object(
    State(state): State<AppState>,
    body: Body,
) -> Result<Json<SnowFlake>, ApiError> {
    let bytes = read_body(&state, body).await?;
    let request: PinObjectRequest = parse_json(&bytes)?;
    let flake = state
        .store
        .pin_object(request.snow_path, request.expected_generation)
        .await?;
    Ok(Json(flake))
}

async fn unpin_object(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    body: Body,
) -> Result<Json<SnowFlake>, ApiError> {
    let snow_path = parse_snow_path(&decoded)?;
    let expected_generation = expected_generation_from(&state, &query, body).await?;
    let flake = state
        .store
        .unpin_object(&snow_path, expected_generation)
        .await?;
    Ok(Json(flake))
}

async fn rollback_flake(
    State(state): State<AppState>,
    body: Body,
) -> Result<Json<SnowFlake>, ApiError> {
    let bytes = read_body(&state, body).await?;
    let request: RollbackRequest = parse_json(&bytes)?;
    let flake = state
        .store
        .rollback_flake(request.expected_generation, request.target_generation)
        .await?;
    Ok(Json(flake))
}

// ---------------------------------------------------------------------------
// GC & scrub
// ---------------------------------------------------------------------------

async fn run_gc(State(state): State<AppState>, body: Body) -> Result<Json<GcReport>, ApiError> {
    let bytes = read_body(&state, body).await?;
    let request: GcRequest = if bytes.is_empty() {
        GcRequest::default()
    } else {
        parse_json(&bytes)?
    };
    let options = GcOptions {
        dry_run: request.dry_run,
        grace_period_secs: request.grace_period_secs,
        now_override: None,
        allow_empty_root: request.allow_empty_root,
    };
    let report = state.store.run_gc(options).await?;
    Ok(Json(report))
}

async fn run_scrub(State(state): State<AppState>) -> Result<Json<ScrubReport>, ApiError> {
    let report = state.store.scrub().await?;
    Ok(Json(report))
}

// ---------------------------------------------------------------------------
// Sidecar
// ---------------------------------------------------------------------------

fn committed_record_for(
    manifest: &Manifest,
    snow_path: &SnowPath,
    committed_at: chrono::DateTime<Utc>,
) -> CommittedObjectRecord {
    let total_bytes = manifest
        .contents
        .values()
        .fold(0u64, |total, entry| match entry {
            ContentEntry::File { size, .. } => total.saturating_add(*size),
            _ => total,
        });
    CommittedObjectRecord {
        snow_path: snow_path.clone(),
        name: manifest.name.clone(),
        total_bytes,
        committed_at,
    }
}

async fn record_committed_best_effort(
    state: &AppState,
    sidecar: Arc<Mutex<SidecarDb>>,
    record: CommittedObjectRecord,
) {
    let snow_path = record.snow_path.as_str().to_string();
    run_sidecar_best_effort(state, "record committed object in sidecar", async move {
        let db = sidecar.lock().await.clone();
        run_sidecar(db, move |db| db.record_committed_object(&record))
            .await
            .map(|_| ())
            .map_err(|err| format!("failed to record {snow_path} in sidecar: {err}"))
    })
    .await;
}

async fn ensure_active_trees_cached(
    state: &AppState,
    sidecar: Arc<Mutex<SidecarDb>>,
) -> Result<Vec<TreeKey>, ApiError> {
    let (flake, _etag) = state.store.get_flake().await?;
    let mut seen = BTreeSet::new();
    let mut active_keys = Vec::new();
    for pinned in flake.pinned_trees.values() {
        if seen.insert(pinned.tree_key.clone()) {
            active_keys.push(pinned.tree_key.clone());
        }
    }
    for tree_key in &active_keys {
        let db_handle = sidecar.lock().await.clone();
        let key_for_check = tree_key.clone();
        let already_cached =
            run_sidecar(db_handle, move |db| db.has_cached_tree(&key_for_check)).await?;
        if !already_cached {
            let tree = state.store.get_tree(tree_key).await?;
            let db_handle = sidecar.lock().await.clone();
            let key_for_cache = tree_key.clone();
            run_sidecar(db_handle, move |db| {
                db.cache_fs_tree(&key_for_cache, &tree).map(|_| ())
            })
            .await?;
        }
    }
    Ok(active_keys)
}

async fn cache_trees(
    State(state): State<AppState>,
    body: Body,
) -> Result<Json<CacheTreesResponse>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let bytes = read_body(&state, body).await?;
    let request: CacheTreesRequest = if bytes.is_empty() {
        CacheTreesRequest::default()
    } else {
        parse_json(&bytes)?
    };
    let cached_tree_keys = match request.tree_key {
        Some(tree_key) => {
            let tree = state.store.get_tree(&tree_key).await?;
            let db_handle = sidecar.lock().await.clone();
            let key_for_cache = tree_key.clone();
            run_sidecar(db_handle, move |db| {
                db.cache_fs_tree(&key_for_cache, &tree).map(|_| ())
            })
            .await?;
            vec![tree_key]
        }
        None => ensure_active_trees_cached(&state, Arc::clone(&sidecar)).await?,
    };
    Ok(Json(CacheTreesResponse { cached_tree_keys }))
}

async fn record_cue(
    State(state): State<AppState>,
    body: Body,
) -> Result<(StatusCode, Json<CueIdResponse>), ApiError> {
    let sidecar = require_sidecar(&state)?;
    let bytes = read_body(&state, body).await?;
    let input: PassiveCueInput = parse_json(&bytes)?;
    let id = run_sidecar_locked(sidecar, move |db| db.record_passive_cue(&input)).await?;
    Ok((StatusCode::CREATED, Json(CueIdResponse { id })))
}

async fn list_cues(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
) -> Result<Json<Vec<PassiveCueRecord>>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let snow_path = parse_snow_path(&decoded)?;
    let cues = run_sidecar_locked(sidecar, move |db| db.list_passive_cues(&snow_path)).await?;
    Ok(Json(cues))
}

async fn record_committed(
    State(state): State<AppState>,
    body: Body,
) -> Result<Json<AckResponse>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let bytes = read_body(&state, body).await?;
    let record: CommittedObjectRecord = parse_json(&bytes)?;
    run_sidecar_locked(sidecar, move |db| db.record_committed_object(&record)).await?;
    Ok(Json(AckResponse { ok: true }))
}

async fn get_todo(State(state): State<AppState>) -> Result<Json<TodoResponse>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let live = state.store.live_snow_paths().await?;
    let todo = run_sidecar_locked(sidecar, move |db| db.compute_todo_queue(&live)).await?;
    Ok(Json(TodoResponse { todo }))
}

async fn upsert_semantic(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
    body: Body,
) -> Result<Json<SemanticStateRecord>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let snow_path = parse_snow_path(&decoded)?;
    let bytes = read_body(&state, body).await?;
    let record: SemanticStateRecord = parse_json(&bytes)?;
    if record.snow_path != snow_path {
        return Err(ApiError::Validation(format!(
            "semantic record snow_path {} does not match path {}",
            record.snow_path.as_str(),
            snow_path.as_str()
        )));
    }
    let stored = run_sidecar_locked(sidecar, move |db| {
        db.upsert_semantic_state(&record)?;
        Ok(record)
    })
    .await?;
    Ok(Json(stored))
}

async fn get_semantic(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
) -> Result<Json<SemanticStateRecord>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let snow_path = parse_snow_path(&decoded)?;
    let missing_label = snow_path.as_str().to_string();
    match run_sidecar_locked(sidecar, move |db| db.get_semantic_state(&snow_path)).await? {
        Some(record) => Ok(Json(record)),
        None => Err(ApiError::NotFound(format!(
            "semantic state for {missing_label}"
        ))),
    }
}

async fn lookup_trees(
    State(state): State<AppState>,
    Path(decoded): Path<String>,
) -> Result<Json<Vec<CachedTreeLocation>>, ApiError> {
    let sidecar = require_sidecar(&state)?;
    let snow_path = parse_snow_path(&decoded)?;
    ensure_active_trees_cached(&state, Arc::clone(&sidecar)).await?;
    let db_handle = sidecar.lock().await.clone();
    let locations =
        run_sidecar(db_handle, move |db| db.lookup_trees_for_object(&snow_path)).await?;
    Ok(Json(locations))
}
