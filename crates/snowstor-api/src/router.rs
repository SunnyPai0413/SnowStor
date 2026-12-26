//! Read-only HTTP / WebDAV router, application state, and handlers.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path as FsPath, PathBuf};

use axum::body::Body;
use axum::extract::{OriginalUri, Path, RawQuery, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use futures::stream;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use snowstor_core::{
    is_ignored_path, validate_tree_name, validate_virtual_path, BlobHash, EntityKind,
};
use snowstor_sidecar::{SidecarDb, SidecarError};
use snowstor_storage::{BLOBS_DIR, STAGING_DIR};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};

use crate::dto::{
    HealthResponse, PathStatus, SemanticSearchResponse, StorageStatus, VectorSearchRequest,
    VectorSearchResponse,
};
use crate::error::ApiError;

/// `Allow` header value for every read-only WebDAV resource.
pub const ALLOW_HEADER_VALUE: &str = "GET, HEAD, PROPFIND, OPTIONS";

const WEBDAV_ALLOW_VALUE: &str = ALLOW_HEADER_VALUE;
const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const MAX_VECTOR_REQUEST_BYTES: usize = 2 * 1024 * 1024;

/// Percent-encoding set that keeps only RFC 3986 unreserved characters.
const HREF_ENCODE_SET: AsciiSet = NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Shared application state for read-only API handlers.
#[derive(Clone)]
pub struct AppState {
    /// Authoritative SQLite sidecar handle.
    pub db: SidecarDb,
    /// Local data root containing `blobs/` and `staging/`.
    pub data_root: PathBuf,
}

impl AppState {
    /// Construct application state from a sidecar handle and data root.
    pub fn new(db: SidecarDb, data_root: impl Into<PathBuf>) -> Self {
        Self {
            db,
            data_root: data_root.into(),
        }
    }
}

/// Build the complete read-only API router.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/v1/health", get(health))
        .route("/v1/ai/search", get(search_fts))
        .route("/v1/ai/search/vector", post(search_vector))
        .route("/{tree_name}", any(webdav_root))
        .route("/{tree_name}/", any(webdav_root))
        .route("/{tree_name}/{*path}", any(webdav_entry))
        .with_state(state)
}

// ----------------------------------------------------------------------
// JSON / health / search handlers
// ----------------------------------------------------------------------

async fn health(State(state): State<AppState>) -> Result<Json<HealthResponse>, ApiError> {
    let db = state.db.clone();
    let data_root = state.data_root.clone();
    let (schema_version, vec_backend, storage) = tokio::task::spawn_blocking(
        move || -> Result<(u32, String, StorageStatus), SidecarError> {
            let schema_version = db.schema_version()?;
            let vec_backend = db.vec_backend().as_str().to_string();
            let blobs_path = data_root.join(BLOBS_DIR);
            let staging_path = data_root.join(STAGING_DIR);
            let storage = StorageStatus {
                data_root: PathStatus {
                    path: path_to_string(&data_root),
                    accessible: probe_accessible(&data_root),
                },
                blobs: PathStatus {
                    path: path_to_string(&blobs_path),
                    accessible: probe_accessible(&blobs_path),
                },
                staging: PathStatus {
                    path: path_to_string(&staging_path),
                    accessible: probe_accessible(&staging_path),
                },
            };
            Ok((schema_version, vec_backend, storage))
        },
    )
    .await
    .map_err(join_error)??;

    let all_accessible = storage.data_root.accessible
        && storage.blobs.accessible
        && storage.staging.accessible;
    Ok(Json(HealthResponse {
        status: if all_accessible { "ok" } else { "degraded" }.to_string(),
        storage,
        schema_version,
        vec_backend,
    }))
}

async fn search_fts(
    State(state): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<SemanticSearchResponse>, ApiError> {
    let params = parse_query(raw_query)?;
    let limit = match params.get("limit") {
        Some(raw_limit) => Some(raw_limit.parse::<usize>().map_err(|_| {
            ApiError::BadRequest(format!("invalid limit parameter: {raw_limit:?}"))
        })?),
        None => None,
    };
    let query = params.get("q").cloned().unwrap_or_default();
    let db = state.db.clone();
    let result = tokio::task::spawn_blocking(move || db.search_semantics(&query, limit))
        .await
        .map_err(join_error)??;
    Ok(Json(SemanticSearchResponse::from(result)))
}

async fn search_vector(
    State(state): State<AppState>,
    body: Body,
) -> Result<Json<VectorSearchResponse>, ApiError> {
    let bytes = axum::body::to_bytes(body, MAX_VECTOR_REQUEST_BYTES)
        .await
        .map_err(|_| ApiError::BadRequest("failed to read request body".to_string()))?;
    let request: VectorSearchRequest = serde_json::from_slice(&bytes)
        .map_err(|err| ApiError::BadRequest(format!("invalid JSON body: {err}")))?;
    if request.vector.is_empty() {
        return Err(ApiError::BadRequest(
            "vector must not be empty".to_string(),
        ));
    }
    if request.vector.iter().any(|value| !value.is_finite()) {
        return Err(ApiError::BadRequest(
            "vector must contain only finite values".to_string(),
        ));
    }
    let db = state.db.clone();
    let vector = request.vector;
    let limit = request.limit;
    let result = tokio::task::spawn_blocking(move || db.search_vector(&vector, limit))
        .await
        .map_err(join_error)??;
    Ok(Json(VectorSearchResponse::from(result)))
}

// ----------------------------------------------------------------------
// WebDAV handlers
// ----------------------------------------------------------------------

async fn webdav_root(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
    Path(tree_name): Path<String>,
) -> Response {
    dispatch_webdav(state, uri, method, headers, tree_name, String::new()).await
}

async fn webdav_entry(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
    Path((tree_name, path)): Path<(String, String)>,
) -> Response {
    dispatch_webdav(state, uri, method, headers, tree_name, path).await
}

async fn dispatch_webdav(
    state: AppState,
    uri: Uri,
    method: Method,
    headers: HeaderMap,
    tree_name: String,
    path: String,
) -> Response {
    if method == Method::OPTIONS {
        return options_response();
    }
    let result = if method.as_str() == "PROPFIND" {
        handle_propfind(&state, &uri, &headers, &tree_name, &path).await
    } else if method == Method::GET || method == Method::HEAD {
        handle_get_or_head(
            &state,
            &uri,
            &headers,
            &tree_name,
            &path,
            method == Method::HEAD,
        )
        .await
    } else {
        Err(ApiError::MethodNotAllowed)
    };
    match result {
        Ok(response) => response,
        Err(ApiError::MethodNotAllowed) => method_not_allowed_response(),
        Err(err) => err.into_response(),
    }
}

fn options_response() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::ALLOW, WEBDAV_ALLOW_VALUE)
        .header("dav", "1")
        .body(Body::empty())
        .expect("valid OPTIONS response")
}

fn method_not_allowed_response() -> Response {
    let mut response = ApiError::MethodNotAllowed.into_response();
    response.headers_mut().insert(
        header::ALLOW,
        HeaderValue::from_static(WEBDAV_ALLOW_VALUE),
    );
    response
}

async fn handle_propfind(
    state: &AppState,
    uri: &Uri,
    headers: &HeaderMap,
    tree_name: &str,
    path: &str,
) -> Result<Response, ApiError> {
    reject_encoded_slash(uri.path())?;
    validate_tree(tree_name)?;
    let normalized = normalize_request_path(path)?;
    if !normalized.is_empty() && is_ignored_path(FsPath::new(&normalized)) {
        return Err(ApiError::NotFound(format!("tree path {tree_name}/{path}")));
    }

    let depth = match headers.get("depth") {
        Some(value) => match value.to_str().map(str::trim) {
            Ok("0") => 0u8,
            Ok("1") => 1u8,
            _ => return Err(ApiError::BadRequest("Depth must be 0 or 1".to_string())),
        },
        None => {
            return Err(ApiError::BadRequest(
                "Depth header is required".to_string(),
            ))
        }
    };

    let db = state.db.clone();
    let tree = tree_name.to_string();
    let target = normalized;
    let outcome = tokio::task::spawn_blocking(move || {
        query_propfind(&db, &tree, &target, depth == 1)
    })
    .await
    .map_err(join_error)??;

    match outcome {
        PropfindOutcome::NotFound => Err(ApiError::NotFound(format!(
            "tree path {tree_name}/{path}"
        ))),
        PropfindOutcome::Found(entries) => {
            let xml = build_multistatus_xml(tree_name, &entries);
            Response::builder()
                .status(StatusCode::MULTI_STATUS)
                .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
                .body(Body::from(xml))
                .map_err(|err| ApiError::Internal(err.to_string()))
        }
    }
}

async fn handle_get_or_head(
    state: &AppState,
    uri: &Uri,
    headers: &HeaderMap,
    tree_name: &str,
    path: &str,
    head: bool,
) -> Result<Response, ApiError> {
    reject_encoded_slash(uri.path())?;
    validate_tree(tree_name)?;
    if path.is_empty() {
        return Err(ApiError::NotFound(format!(
            "tree {tree_name} is a collection"
        )));
    }
    let trailing_slash = path.ends_with('/');
    let normalized = normalize_request_path(path)?;
    if normalized.is_empty() || trailing_slash {
        return Err(ApiError::NotFound(format!(
            "tree path {tree_name}/{path} is not a regular file"
        )));
    }
    if is_ignored_path(FsPath::new(&normalized)) {
        return Err(ApiError::NotFound(format!("tree path {tree_name}/{path}")));
    }

    let db = state.db.clone();
    let tree = tree_name.to_string();
    let target = normalized;
    let blob_hash = tokio::task::spawn_blocking(move || lookup_file_blob(&db, &tree, &target))
        .await
        .map_err(join_error)??;
    let Some(hash) = blob_hash else {
        return Err(ApiError::NotFound(format!("tree path {tree_name}/{path}")));
    };

    let physical = state
        .data_root
        .join(BLOBS_DIR)
        .join(hash.blob_rel_path());
    let mut file = match File::open(&physical).await {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            tracing::warn!(
                tree = %tree_name,
                path = %path,
                hash = %hash,
                physical = %physical.display(),
                "blob file missing for tree entry"
            );
            return Err(ApiError::NotFound(format!("blob {hash}")));
        }
        Err(err) => return Err(ApiError::Internal(format!("failed to open blob: {err}"))),
    };
    let metadata = file
        .metadata()
        .await
        .map_err(|err| ApiError::Internal(format!("failed to stat blob: {err}")))?;
    if !metadata.is_file() {
        return Err(ApiError::NotFound(format!("blob {hash}")));
    }
    let size = metadata.len();

    let range_headers: Vec<&HeaderValue> = headers.get_all(header::RANGE).iter().collect();
    let range = match range_headers.as_slice() {
        [] => None,
        [single] => match single.to_str() {
            Ok(value) => match parse_range_header(value, size) {
                Ok(range) => Some(range),
                Err(()) => return Ok(range_not_satisfiable_response(size)),
            },
            Err(_) => return Ok(range_not_satisfiable_response(size)),
        },
        _ => return Ok(range_not_satisfiable_response(size)),
    };

    match range {
        Some((start, end)) => {
            let length = end - start + 1;
            let body = if head {
                Body::empty()
            } else {
                file.seek(SeekFrom::Start(start))
                    .await
                    .map_err(|err| ApiError::Internal(format!("failed to seek blob: {err}")))?;
                file_body(file, Some(length))
            };
            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}"))
                .header(header::CONTENT_LENGTH, length)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(body)
                .map_err(|err| ApiError::Internal(err.to_string()))
        }
        None => {
            let body = if head {
                Body::empty()
            } else {
                file_body(file, None)
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(header::CONTENT_LENGTH, size)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(body)
                .map_err(|err| ApiError::Internal(err.to_string()))
        }
    }
}

fn lookup_file_blob(
    db: &SidecarDb,
    tree_name: &str,
    path: &str,
) -> Result<Option<BlobHash>, SidecarError> {
    let Some(entry) = db.get_tree_entry(tree_name, path)? else {
        return Ok(None);
    };
    let Some(entity_id) = entry.entity_id else {
        return Ok(None);
    };
    let Some(entity) = db.get_entity(&entity_id)? else {
        return Ok(None);
    };
    if entity.kind != EntityKind::File {
        return Ok(None);
    }
    Ok(entity.blob_hash)
}

fn range_not_satisfiable_response(size: u64) -> Response {
    Response::builder()
        .status(StatusCode::RANGE_NOT_SATISFIABLE)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_RANGE, format!("bytes */{size}"))
        .body(Body::empty())
        .expect("valid 416 response")
}

fn parse_range_header(value: &str, size: u64) -> Result<(u64, u64), ()> {
    if size == 0 {
        return Err(());
    }
    let value = value.trim();
    let spec = value.strip_prefix("bytes=").ok_or(())?;
    if spec.is_empty() || spec.contains(',') {
        return Err(());
    }
    let (start_part, end_part) = spec.split_once('-').ok_or(())?;
    if start_part.contains('-') || end_part.contains('-') {
        return Err(());
    }
    if start_part.is_empty() {
        let suffix: u64 = end_part.parse().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let start = size.saturating_sub(suffix);
        Ok((start, size - 1))
    } else {
        let start: u64 = start_part.parse().map_err(|_| ())?;
        if start >= size {
            return Err(());
        }
        let end = if end_part.is_empty() {
            size - 1
        } else {
            let end: u64 = end_part.parse().map_err(|_| ())?;
            if end < start {
                return Err(());
            }
            end.min(size - 1)
        };
        Ok((start, end))
    }
}

fn file_body(file: File, remaining: Option<u64>) -> Body {
    struct ReadState {
        file: File,
        buf: Vec<u8>,
        remaining: Option<u64>,
    }

    let state = ReadState {
        file,
        buf: vec![0u8; STREAM_CHUNK_BYTES],
        remaining,
    };
    let body_stream = stream::unfold(state, |mut state| async move {
        if state.remaining == Some(0) {
            return None;
        }
        let max_read = match state.remaining {
            Some(remaining) => state.buf.len().min(remaining as usize),
            None => state.buf.len(),
        };
        if max_read == 0 {
            return None;
        }
        let ReadState {
            file,
            buf,
            remaining,
        } = &mut state;
        match file.read(&mut buf[..max_read]).await {
            Ok(0) => None,
            Ok(n) => {
                if let Some(remaining) = remaining.as_mut() {
                    *remaining -= n as u64;
                }
                let chunk = Bytes::copy_from_slice(&buf[..n]);
                Some((Ok::<Bytes, std::io::Error>(chunk), state))
            }
            Err(err) => Some((Err(err), state)),
        }
    });
    Body::from_stream(body_stream)
}

// ----------------------------------------------------------------------
// Path validation helpers
// ----------------------------------------------------------------------

fn reject_encoded_slash(raw_path: &str) -> Result<(), ApiError> {
    if raw_path.to_ascii_lowercase().contains("%2f") {
        return Err(ApiError::BadRequest(
            "encoded slash is not allowed in path".to_string(),
        ));
    }
    Ok(())
}

fn validate_tree(tree_name: &str) -> Result<(), ApiError> {
    validate_tree_name(tree_name)
        .map_err(|_| ApiError::BadRequest(format!("invalid tree name: {tree_name:?}")))
}

/// Validate a request path, accepting one optional trailing slash for
/// collection URLs while still rejecting empty segments and traversal.
fn normalize_request_path(path: &str) -> Result<String, ApiError> {
    if path.is_empty() {
        return Ok(String::new());
    }
    let normalized = if let Some(stripped) = path.strip_suffix('/') {
        if stripped.is_empty() || stripped.ends_with('/') {
            return Err(ApiError::BadRequest(format!(
                "invalid virtual path: {path:?}"
            )));
        }
        stripped.to_string()
    } else {
        path.to_string()
    };
    validate_virtual_path(&normalized)
        .map_err(|_| ApiError::BadRequest(format!("invalid virtual path: {path:?}")))?;
    Ok(normalized)
}

fn parse_query(raw: Option<String>) -> Result<HashMap<String, String>, ApiError> {
    let mut params = HashMap::new();
    let Some(raw) = raw else {
        return Ok(params);
    };
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        params.insert(decode_query_component(key)?, decode_query_component(value)?);
    }
    Ok(params)
}

fn decode_query_component(raw: &str) -> Result<String, ApiError> {
    let plus_decoded = raw.replace('+', " ");
    percent_encoding::percent_decode_str(&plus_decoded)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|_| ApiError::BadRequest("invalid query string encoding".to_string()))
}

fn path_to_string(path: &FsPath) -> String {
    path.to_string_lossy().into_owned()
}

fn probe_accessible(path: &FsPath) -> bool {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::read_dir(path).is_ok(),
        _ => false,
    }
}

fn join_error(err: tokio::task::JoinError) -> ApiError {
    ApiError::Internal(format!("blocking task failed: {err}"))
}

// ----------------------------------------------------------------------
// PROPFIND query and XML rendering
// ----------------------------------------------------------------------

struct PropEntry {
    path: String,
    is_collection: bool,
    display_name: String,
    last_modified: Option<String>,
    content_length: Option<u64>,
}

enum PropfindOutcome {
    NotFound,
    Found(Vec<PropEntry>),
}

fn query_propfind(
    db: &SidecarDb,
    tree_name: &str,
    target: &str,
    depth_one: bool,
) -> Result<PropfindOutcome, SidecarError> {
    let Some(tree) = db.get_tree_by_name(tree_name)? else {
        return Ok(PropfindOutcome::NotFound);
    };
    let all: Vec<_> = db
        .list_tree_entries(tree_name)?
        .into_iter()
        .filter(|entry| !is_ignored_path(FsPath::new(&entry.virtual_path)))
        .collect();

    let prefix = if target.is_empty() {
        String::new()
    } else {
        format!("{target}/")
    };
    let exact = if target.is_empty() {
        None
    } else {
        all.iter().find(|entry| entry.virtual_path == target)
    };
    let has_descendants = !target.is_empty()
        && all
            .iter()
            .any(|entry| entry.virtual_path.starts_with(&prefix));
    if !target.is_empty() && exact.is_none() && !has_descendants {
        return Ok(PropfindOutcome::NotFound);
    }

    let (target_collection, target_last_modified, target_length) = if target.is_empty() {
        (true, Some(tree.created_at.to_rfc3339()), None)
    } else if let Some(entry) = exact {
        describe_entry(db, entry)?
    } else {
        (true, None, None)
    };

    let display_name = if target.is_empty() {
        tree_name.to_string()
    } else {
        target.rsplit('/').next().unwrap_or(target).to_string()
    };
    let mut entries = vec![PropEntry {
        path: target.to_string(),
        is_collection: target_collection,
        display_name,
        last_modified: target_last_modified,
        content_length: target_length,
    }];

    if depth_one && target_collection {
        let mut child_map: BTreeMap<String, (Option<usize>, bool)> = BTreeMap::new();
        for (index, entry) in all.iter().enumerate() {
            let remainder = if target.is_empty() {
                entry.virtual_path.as_str()
            } else if let Some(rest) = entry.virtual_path.strip_prefix(&prefix) {
                rest
            } else {
                continue;
            };
            if remainder.is_empty() {
                continue;
            }
            let (first, rest) = match remainder.split_once('/') {
                Some((first, rest)) => (first, Some(rest)),
                None => (remainder, None),
            };
            let child_path = if target.is_empty() {
                first.to_string()
            } else {
                format!("{target}/{first}")
            };
            let slot = child_map.entry(child_path).or_insert((None, false));
            match rest {
                Some(_) => slot.1 = true,
                None => slot.0 = Some(index),
            }
        }

        for (child_path, (exact_index, _has_descendants)) in child_map {
            let child_name = child_path
                .rsplit('/')
                .next()
                .unwrap_or(&child_path)
                .to_string();
            let (is_collection, last_modified, content_length) = match exact_index {
                Some(index) => describe_entry(db, &all[index])?,
                None => (true, None, None),
            };
            entries.push(PropEntry {
                path: child_path,
                is_collection,
                display_name: child_name,
                last_modified,
                content_length,
            });
        }
    }

    Ok(PropfindOutcome::Found(entries))
}

fn describe_entry(
    db: &SidecarDb,
    entry: &snowstor_sidecar::TreeEntryRecord,
) -> Result<(bool, Option<String>, Option<u64>), SidecarError> {
    let Some(entity_id) = entry.entity_id.as_deref() else {
        return Ok((true, Some(entry.updated_at.to_rfc3339()), None));
    };
    let Some(entity) = db.get_entity(entity_id)? else {
        return Ok((false, Some(entry.updated_at.to_rfc3339()), None));
    };
    let is_collection = entity.kind == EntityKind::Group;
    let last_modified = Some(entity.meta.mtime.clone());
    let content_length = if entity.kind == EntityKind::File {
        match entity.blob_hash.as_ref() {
            Some(hash) => db.get_blob(hash)?.map(|blob| blob.size),
            None => None,
        }
    } else {
        None
    };
    Ok((is_collection, last_modified, content_length))
}

fn encode_href_segment(segment: &str) -> String {
    utf8_percent_encode(segment, &HREF_ENCODE_SET).to_string()
}

fn build_href(tree_name: &str, path: &str, is_collection: bool) -> String {
    let mut href = String::from("/");
    href.push_str(&encode_href_segment(tree_name));
    if !path.is_empty() {
        href.push('/');
        let encoded: Vec<String> = path
            .split('/')
            .map(encode_href_segment)
            .collect();
        href.push_str(&encoded.join("/"));
    }
    if is_collection && !href.ends_with('/') {
        href.push('/');
    }
    href
}

fn xml_escape(input: &str) -> String {
    let mut escaped = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            '\t' | '\n' | '\r' => escaped.push(ch),
            ch if ch >= ' ' => escaped.push(ch),
            _ => {}
        }
    }
    escaped
}

fn build_multistatus_xml(tree_name: &str, entries: &[PropEntry]) -> String {
    let mut xml =
        String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<D:multistatus xmlns:D=\"DAV:\">\n");
    for entry in entries {
        let href = build_href(tree_name, &entry.path, entry.is_collection);
        xml.push_str("<D:response>\n<D:href>");
        xml.push_str(&xml_escape(&href));
        xml.push_str("</D:href>\n<D:propstat>\n<D:prop>\n");
        if entry.is_collection {
            xml.push_str("<D:resourcetype><D:collection/></D:resourcetype>\n");
        } else {
            xml.push_str("<D:resourcetype/>\n");
        }
        xml.push_str("<D:displayname>");
        xml.push_str(&xml_escape(&entry.display_name));
        xml.push_str("</D:displayname>\n");
        if let Some(last_modified) = &entry.last_modified {
            xml.push_str("<D:getlastmodified>");
            xml.push_str(&xml_escape(last_modified));
            xml.push_str("</D:getlastmodified>\n");
        }
        if let Some(content_length) = entry.content_length {
            xml.push_str("<D:getcontentlength>");
            xml.push_str(&content_length.to_string());
            xml.push_str("</D:getcontentlength>\n");
        }
        xml.push_str("</D:prop>\n<D:status>HTTP/1.1 200 OK</D:status>\n</D:propstat>\n</D:response>\n");
    }
    xml.push_str("</D:multistatus>\n");
    xml
}
