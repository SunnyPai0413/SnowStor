//! Integration tests for the read-only SnowStor HTTP / WebDAV API.

use std::path::PathBuf;

use axum::body::Body;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::Router;
use serde_json::Value;
use snowstor_api::{build_router, AppState, RunningServer, ServerBindConfig};
use snowstor_core::{BlobHash, EntityKind};
use snowstor_sidecar::{
    embed_text, AiSemanticInput, AiSemanticStatus, NewEntityInput, SidecarDb,
    DETERMINISTIC_EMBEDDING_MODEL,
};
use snowstor_storage::{BLOBS_DIR, STAGING_DIR};
use tempfile::TempDir;
use tower::ServiceExt;

const ALLOW: &str = "GET, HEAD, PROPFIND, OPTIONS";

struct Fixture {
    _dir: TempDir,
    data_root: PathBuf,
    db: SidecarDb,
    app: Router,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().to_path_buf();
        std::fs::create_dir_all(data_root.join(BLOBS_DIR)).unwrap();
        std::fs::create_dir_all(data_root.join(STAGING_DIR)).unwrap();
        let db = SidecarDb::open(data_root.join("snowstor.sqlite")).unwrap();
        let app = build_router(AppState::new(db.clone(), data_root.clone()));
        Self {
            _dir: dir,
            data_root,
            db,
            app,
        }
    }

    fn write_blob(&self, bytes: &[u8]) -> BlobHash {
        let hash = BlobHash::sha256_from_bytes(bytes);
        let path = self
            .data_root
            .join(BLOBS_DIR)
            .join(hash.blob_rel_path());
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&path, bytes).unwrap();
        hash
    }

    fn create_file_entity(&self, id: &str, bytes: &[u8]) -> BlobHash {
        let hash = self.write_blob(bytes);
        self.db
            .record_blob(&hash, bytes.len() as u64)
            .unwrap();
        let meta = r#"{"mtime":"2026-12-26T12:00:00Z","mode":420}"#;
        self.db
            .create_entity(
                NewEntityInput::new(EntityKind::File, meta)
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
            )
            .unwrap();
        hash
    }

    fn create_ghost_file_entity(&self, id: &str, bytes: &[u8]) -> BlobHash {
        let hash = BlobHash::sha256_from_bytes(bytes);
        self.db
            .record_blob(&hash, bytes.len() as u64)
            .unwrap();
        let meta = r#"{"mtime":"2026-12-26T12:00:00Z","mode":420}"#;
        self.db
            .create_entity(
                NewEntityInput::new(EntityKind::File, meta)
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
            )
            .unwrap();
        hash
    }

    fn create_group_entity(&self, id: &str) {
        let meta = r#"{"mtime":"2026-12-26T12:00:00Z","mode":493}"#;
        self.db
            .create_entity(NewEntityInput::new(EntityKind::Group, meta).with_id(id))
            .unwrap();
    }

    fn create_symlink_entity(&self, id: &str, target: &str) {
        let meta = format!(
            r#"{{"mtime":"2026-12-26T12:00:00Z","mode":511,"symlink_target":"{target}"}}"#
        );
        self.db
            .create_entity(NewEntityInput::new(EntityKind::Symlink, meta).with_id(id))
            .unwrap();
    }
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

async fn get(app: &Router, uri: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
    send(
        app,
        Request::builder()
            .method(Method::GET)
            .uri(uri)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn head(app: &Router, uri: &str, range: Option<&str>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(Method::HEAD).uri(uri);
    if let Some(range) = range {
        builder = builder.header(header::RANGE, range);
    }
    send(app, builder.body(Body::empty()).unwrap()).await
}

async fn get_range(
    app: &Router,
    uri: &str,
    range: &str,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    send(
        app,
        Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(header::RANGE, range)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn propfind(
    app: &Router,
    uri: &str,
    depth: Option<&str>,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method("PROPFIND").uri(uri);
    if let Some(depth) = depth {
        builder = builder.header("Depth", depth);
    }
    let request = builder.body(Body::empty()).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn json(body: &[u8]) -> Value {
    serde_json::from_slice(body).unwrap()
}

fn text(body: &[u8]) -> String {
    String::from_utf8(body.to_vec()).unwrap()
}

fn response_count(xml: &str) -> usize {
    xml.matches("<D:response>").count()
}

#[tokio::test]
async fn health_reports_ok_paths_schema_and_backend() {
    let fixture = Fixture::new();
    let (status, headers, body) = get(&fixture.app, "/v1/health").await;
    assert_eq!(status, StatusCode::OK);
    assert!(header_str(&headers, "content-type")
        .unwrap_or_default()
        .starts_with("application/json"));
    let value = json(&body);
    assert_eq!(value["status"], "ok");
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["vec_backend"], "deterministic-cosine");
    assert_eq!(
        value["storage"]["data_root"]["path"],
        fixture.data_root.to_string_lossy().as_ref()
    );
    assert_eq!(value["storage"]["data_root"]["accessible"], true);
    assert_eq!(value["storage"]["blobs"]["accessible"], true);
    assert_eq!(value["storage"]["staging"]["accessible"], true);
    assert_eq!(
        value["storage"]["blobs"]["path"],
        fixture
            .data_root
            .join(BLOBS_DIR)
            .to_string_lossy()
            .as_ref()
    );
    assert_eq!(
        value["storage"]["staging"]["path"],
        fixture
            .data_root
            .join(STAGING_DIR)
            .to_string_lossy()
            .as_ref()
    );
}

#[tokio::test]
async fn health_reports_degraded_without_creating_missing_directories() {
    let dir = tempfile::tempdir().unwrap();
    let data_root = dir.path().to_path_buf();
    let db = SidecarDb::open(data_root.join("snowstor.sqlite")).unwrap();
    let app = build_router(AppState::new(db, data_root.clone()));

    let (status, _headers, body) = get(&app, "/v1/health").await;
    assert_eq!(status, StatusCode::OK);
    let value = json(&body);
    assert_eq!(value["status"], "degraded");
    assert_eq!(value["storage"]["data_root"]["accessible"], true);
    assert_eq!(value["storage"]["blobs"]["accessible"], false);
    assert_eq!(value["storage"]["staging"]["accessible"], false);
    assert!(
        !data_root.join(BLOBS_DIR).exists(),
        "health probe must not create blobs/"
    );
    assert!(
        !data_root.join(STAGING_DIR).exists(),
        "health probe must not create staging/"
    );
}

#[tokio::test]
async fn health_returns_500_when_database_query_fails() {
    let fixture = Fixture::new();
    fixture
        .db
        .with_raw_connection(|conn| {
            conn.execute_batch(
                "DROP TABLE schema_migrations;
                 CREATE TABLE schema_migrations (wrong_column INTEGER);",
            )
        })
        .unwrap();
    let (status, _headers, body) = get(&fixture.app, "/v1/health").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let value = json(&body);
    assert!(value["error"]["code"].is_string());
    assert!(value["error"]["message"].is_string());
}

#[tokio::test]
async fn fts_search_returns_items_with_parsed_tags_and_limits() {
    let fixture = Fixture::new();
    fixture.create_file_entity("e1", b"red fox");
    fixture.create_file_entity("e2", b"blue whale");
    fixture.create_file_entity("e3", b"fox bad tags");

    fixture
        .db
        .upsert_ai_semantic(&AiSemanticInput {
            entity_id: "e1".to_string(),
            description: Some("red fox jumps".to_string()),
            tags_json: Some(r#"["animals","fox"]"#.to_string()),
            status: AiSemanticStatus::Done,
            model: Some("test-model".to_string()),
        })
        .unwrap();
    fixture
        .db
        .upsert_ai_semantic(&AiSemanticInput {
            entity_id: "e2".to_string(),
            description: Some("blue whale swims".to_string()),
            tags_json: Some("not-json".to_string()),
            status: AiSemanticStatus::Pending,
            model: None,
        })
        .unwrap();
    fixture
        .db
        .upsert_ai_semantic(&AiSemanticInput {
            entity_id: "e3".to_string(),
            description: Some("fox with bad tags".to_string()),
            tags_json: Some(r#"{"not":"an array"}"#.to_string()),
            status: AiSemanticStatus::Ignored,
            model: Some("m2".to_string()),
        })
        .unwrap();

    let (status, _headers, body) = get(&fixture.app, "/v1/ai/search?q=fox").await;
    assert_eq!(status, StatusCode::OK);
    let value = json(&body);
    assert_eq!(value["limit"], 50);
    let results = value["results"].as_array().unwrap();
    let e1 = results
        .iter()
        .find(|item| item["entity_id"] == "e1")
        .expect("e1 hit");
    assert_eq!(e1["description"], "red fox jumps");
    assert_eq!(e1["tags"], serde_json::json!(["animals", "fox"]));
    assert_eq!(e1["status"], "done");
    assert_eq!(e1["model"], "test-model");
    assert!(e1["updated_at"].as_str().is_some());

    let e3 = results
        .iter()
        .find(|item| item["entity_id"] == "e3")
        .expect("e3 hit");
    assert_eq!(e3["tags"], serde_json::json!([]));

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=red%20fox").await;
    assert_eq!(status, StatusCode::OK);
    let value = json(&body);
    assert!(value["results"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["entity_id"] == "e1"));

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=fox&limit=1").await;
    assert_eq!(status, StatusCode::OK);
    let value = json(&body);
    assert_eq!(value["limit"], 1);
    assert_eq!(value["results"].as_array().unwrap().len(), 1);

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=fox&limit=0").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["limit"], 1);

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=fox&limit=999").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["limit"], 200);

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=fox&limit=abc").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value = json(&body);
    assert!(value["error"]["code"].is_string());
    assert!(value["error"]["message"].is_string());

    let (status, _, body) = get(&fixture.app, "/v1/ai/search").await;
    assert_eq!(status, StatusCode::OK);
    let value = json(&body);
    assert_eq!(value["limit"], 50);
    assert_eq!(value["results"], serde_json::json!([]));

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["results"], serde_json::json!([]));

    let (status, _, body) = get(&fixture.app, "/v1/ai/search?q=zzzznomatch").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["results"], serde_json::json!([]));
}

#[tokio::test]
async fn vector_search_returns_similarity_results_and_validates_input() {
    let fixture = Fixture::new();
    fixture.create_file_entity("v1", b"red fox");
    fixture.create_file_entity("v2", b"blue whale");
    fixture
        .db
        .upsert_ai_semantic(&AiSemanticInput {
            entity_id: "v1".to_string(),
            description: Some("red fox jumps".to_string()),
            tags_json: Some(r#"["animals","fox"]"#.to_string()),
            status: AiSemanticStatus::Done,
            model: Some("test-model".to_string()),
        })
        .unwrap();
    fixture
        .db
        .store_text_embedding("v1", "red fox jumps")
        .unwrap();
    fixture
        .db
        .store_text_embedding("v2", "blue whale swims")
        .unwrap();

    let query = embed_text("red fox jumps");
    let request_body = serde_json::json!({ "vector": query }).to_string();
    let (status, _headers, body) = send(
        &fixture.app,
        Request::builder()
            .method(Method::POST)
            .uri("/v1/ai/search/vector")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(request_body))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let value = json(&body);
    assert_eq!(value["limit"], 50);
    assert_eq!(value["backend"], "deterministic-cosine");
    let results = value["results"].as_array().unwrap();
    assert!(!results.is_empty());
    let top = &results[0];
    assert_eq!(top["entity_id"], "v1");
    assert!(top["score"].as_f64().unwrap() > 0.9);
    assert_eq!(top["description"], "red fox jumps");
    assert_eq!(top["tags"], serde_json::json!(["animals", "fox"]));
    assert_eq!(top["status"], "done");
    assert_eq!(top["model"], "test-model");
    assert_eq!(top["embedding_model"], DETERMINISTIC_EMBEDDING_MODEL);

    let v2 = results
        .iter()
        .find(|item| item["entity_id"] == "v2")
        .expect("v2 hit");
    assert_eq!(v2["description"], Value::Null);
    assert_eq!(v2["tags"], serde_json::json!([]));
    assert_eq!(v2["status"], Value::Null);
    assert_eq!(v2["embedding_model"], DETERMINISTIC_EMBEDDING_MODEL);

    // Limit clamping.
    for (limit, expected) in [(0u64, 1u64), (5, 5), (999, 200)] {
        let body = serde_json::json!({ "vector": query, "limit": limit }).to_string();
        let (status, _, response_body) = send(
            &fixture.app,
            Request::builder()
                .method(Method::POST)
                .uri("/v1/ai/search/vector")
                .body(Body::from(body))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json(&response_body)["limit"], expected);
    }

    // Invalid requests all return 400 with the unified error body.
    let invalid_bodies = [
        r#"{"vector":[]}"#.to_string(),
        r#"{"vector":[1.0,1e39]}"#.to_string(),
        r#"{"vector":"nope"}"#.to_string(),
        r#"{"vector":[1.0],"limit":-1}"#.to_string(),
        r#"{"vector":[1.0],"limit":"many"}"#.to_string(),
        r#"{}"#.to_string(),
        "not json".to_string(),
        String::new(),
    ];
    for body in invalid_bodies {
        let (status, _headers, response_body) = send(
            &fixture.app,
            Request::builder()
                .method(Method::POST)
                .uri("/v1/ai/search/vector")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "expected 400 for body: {body:?}"
        );
        let value = json(&response_body);
        assert!(
            value["error"]["code"].is_string(),
            "missing error code for body: {body:?}"
        );
        assert!(
            value["error"]["message"].is_string(),
            "missing error message for body: {body:?}"
        );
    }
}

#[tokio::test]
async fn webdav_options_and_all_write_methods_return_405() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();
    fixture.create_file_entity("f1", b"hello");
    fixture
        .db
        .set_tree_entry("docs", "file.txt", Some("f1"))
        .unwrap();

    for uri in ["/docs/", "/docs/file.txt"] {
        let (status, headers, _body) = send(
            &fixture.app,
            Request::builder()
                .method(Method::OPTIONS)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "OPTIONS {uri}");
        assert_eq!(header_str(&headers, "allow"), Some(ALLOW));
        assert_eq!(header_str(&headers, "dav"), Some("1"));
    }

    for method in [
        "PUT",
        "POST",
        "MKCOL",
        "DELETE",
        "MOVE",
        "COPY",
        "LOCK",
        "UNLOCK",
        "PROPPATCH",
        "PATCH",
    ] {
        for uri in ["/docs/file.txt", "/docs/", "/docs/new-file"] {
            let (status, headers, body) = send(
                &fixture.app,
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {uri} must be rejected"
            );
            assert_eq!(
                header_str(&headers, "allow"),
                Some(ALLOW),
                "{method} {uri} Allow header"
            );
            let value = json(&body);
            assert_eq!(value["error"]["code"], "method_not_allowed");
        }
    }
}

#[tokio::test]
async fn propfind_depth_zero_returns_rfc4918_multistatus() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();
    fixture.create_file_entity("f1", b"hello world");
    fixture
        .db
        .set_tree_entry("docs", "file.txt", Some("f1"))
        .unwrap();
    fixture.db.set_tree_entry("docs", "empty", None).unwrap();

    let (status, headers, body) = propfind(&fixture.app, "/docs/", Some("0")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    assert_eq!(
        header_str(&headers, "content-type"),
        Some("application/xml; charset=utf-8")
    );
    let xml = text(&body);
    assert!(xml.starts_with("<?xml version=\"1.0\" encoding=\"utf-8\"?>"));
    assert!(xml.contains("<D:multistatus xmlns:D=\"DAV:\">"));
    assert!(xml.contains("<D:response>"));
    assert!(xml.contains("<D:href>/docs/</D:href>"));
    assert!(xml.contains("<D:resourcetype><D:collection/></D:resourcetype>"));
    assert!(xml.contains("<D:propstat>"));
    assert!(xml.contains("<D:status>HTTP/1.1 200 OK</D:status>"));
    assert!(xml.contains("</D:multistatus>"));
    assert_eq!(response_count(&xml), 1);

    let (status, _, body) = propfind(&fixture.app, "/docs/file.txt", Some("0")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/file.txt</D:href>"));
    assert!(xml.contains("<D:resourcetype/>"));
    assert!(xml.contains("<D:getcontentlength>11</D:getcontentlength>"));
    assert_eq!(response_count(&xml), 1);

    let (status, _, body) = propfind(&fixture.app, "/docs/empty", Some("0")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/empty/</D:href>"));
    assert!(xml.contains("<D:resourcetype><D:collection/></D:resourcetype>"));

    let (status, _, _) = propfind(&fixture.app, "/docs/missing", Some("0")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _, _) = propfind(&fixture.app, "/missing-tree/", Some("0")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    for depth in [None, Some("infinity"), Some("2"), Some("")] {
        let (status, _, _) = propfind(&fixture.app, "/docs/", depth).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "Depth {depth:?} must be rejected"
        );
    }
}

#[tokio::test]
async fn propfind_depth_one_lists_children_and_hides_ignored_entries() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();

    fixture.create_file_entity("f1", b"file");
    fixture
        .db
        .set_tree_entry("docs", "file.txt", Some("f1"))
        .unwrap();
    fixture.db.set_tree_entry("docs", "empty", None).unwrap();
    fixture.create_group_entity("g1");
    fixture
        .db
        .set_tree_entry("docs", "groupdir", Some("g1"))
        .unwrap();
    fixture.create_symlink_entity("l1", "file.txt");
    fixture
        .db
        .set_tree_entry("docs", "link", Some("l1"))
        .unwrap();
    fixture.create_file_entity("f2", b"deep");
    fixture
        .db
        .set_tree_entry("docs", "implicit/deep.txt", Some("f2"))
        .unwrap();
    fixture.create_file_entity("f3", b"leaf");
    fixture
        .db
        .set_tree_entry("docs", "implicit/nested/leaf.txt", Some("f3"))
        .unwrap();
    fixture.create_file_entity("f4", b"visible");
    fixture
        .db
        .set_tree_entry("docs", "junk/visible.txt", Some("f4"))
        .unwrap();

    // Ignored junk entries present in the database must never be exposed.
    fixture.create_file_entity("ign1", b"ds");
    fixture
        .db
        .set_tree_entry("docs", ".DS_Store", Some("ign1"))
        .unwrap();
    fixture.db.set_tree_entry("docs", ".stfolder", None).unwrap();
    fixture.create_file_entity("ign2", b"thumbs");
    fixture
        .db
        .set_tree_entry("docs", "junk/Thumbs.db", Some("ign2"))
        .unwrap();
    fixture.create_file_entity("ign3", b"only");
    fixture
        .db
        .set_tree_entry("docs", "onlyignored/.DS_Store", Some("ign3"))
        .unwrap();

    let (status, _, body) = propfind(&fixture.app, "/docs/", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/</D:href>"));
    assert!(xml.contains("<D:href>/docs/file.txt</D:href>"));
    assert!(xml.contains("<D:href>/docs/empty/</D:href>"));
    assert!(xml.contains("<D:href>/docs/groupdir/</D:href>"));
    assert!(xml.contains("<D:href>/docs/implicit/</D:href>"));
    assert!(xml.contains("<D:href>/docs/link</D:href>"));
    assert!(xml.contains("<D:href>/docs/junk/</D:href>"));
    assert!(!xml.contains("/docs/junk/visible.txt"));
    // Only direct children are returned.
    assert!(!xml.contains("deep.txt"));
    assert!(!xml.contains("leaf.txt"));
    assert!(!xml.contains("/docs/implicit/nested"));
    // Ignored entries and their subtrees are hidden.
    assert!(!xml.contains(".DS_Store"));
    assert!(!xml.contains("Thumbs.db"));
    assert!(!xml.contains(".stfolder"));
    assert!(!xml.contains("onlyignored"));
    assert_eq!(response_count(&xml), 7);

    // Depth 1 on an implicit intermediate directory.
    let (status, _, body) = propfind(&fixture.app, "/docs/implicit/", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/implicit/</D:href>"));
    assert!(xml.contains("<D:href>/docs/implicit/deep.txt</D:href>"));
    assert!(xml.contains("<D:href>/docs/implicit/nested/</D:href>"));
    assert!(!xml.contains("leaf.txt"));
    assert_eq!(response_count(&xml), 3);

    let (status, _, body) = propfind(&fixture.app, "/docs/implicit/nested", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/implicit/nested/</D:href>"));
    assert!(xml.contains("<D:href>/docs/implicit/nested/leaf.txt</D:href>"));
    assert_eq!(response_count(&xml), 2);

    // Empty directory: self only, still a collection.
    let (status, _, body) = propfind(&fixture.app, "/docs/empty/", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/empty/</D:href>"));
    assert_eq!(response_count(&xml), 1);

    // Group directory: collection, self only.
    let (status, _, body) = propfind(&fixture.app, "/docs/groupdir/", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/groupdir/</D:href>"));
    assert!(xml.contains("<D:resourcetype><D:collection/></D:resourcetype>"));
    assert_eq!(response_count(&xml), 1);

    // File with Depth 1 returns itself only.
    let (status, _, body) = propfind(&fixture.app, "/docs/file.txt", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/file.txt</D:href>"));
    assert_eq!(response_count(&xml), 1);

    // Ignored targets are hidden (404).
    for uri in [
        "/docs/.DS_Store",
        "/docs/junk/Thumbs.db",
        "/docs/.stfolder",
        "/docs/onlyignored/.DS_Store",
    ] {
        let (status, _, _) = propfind(&fixture.app, uri, Some("0")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "PROPFIND {uri}");
    }
}

#[tokio::test]
async fn propfind_escapes_xml_and_percent_encodes_hrefs() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();
    fixture.create_file_entity("weird", b"x");
    fixture
        .db
        .set_tree_entry("docs", "weird/a&b c<d>.txt", Some("weird"))
        .unwrap();

    let (status, _, body) = propfind(&fixture.app, "/docs/weird/", Some("1")).await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    let xml = text(&body);
    assert!(xml.contains("<D:href>/docs/weird/</D:href>"));
    assert!(xml.contains("<D:href>/docs/weird/a%26b%20c%3Cd%3E.txt</D:href>"));
    assert!(xml.contains("<D:displayname>a&amp;b c&lt;d&gt;.txt</D:displayname>"));

    // The percent-encoded request path resolves back to the stored entry.
    let (status, headers, body) = get(&fixture.app, "/docs/weird/a%26b%20c%3Cd%3E.txt").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header_str(&headers, "accept-ranges"), Some("bytes"));
    assert_eq!(body, b"x");
}

#[tokio::test]
async fn get_head_full_and_range_responses() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();
    fixture.create_file_entity("f1", b"0123456789");
    fixture
        .db
        .set_tree_entry("docs", "file.txt", Some("f1"))
        .unwrap();
    fixture.create_file_entity("zero", b"");
    fixture
        .db
        .set_tree_entry("docs", "zero.txt", Some("zero"))
        .unwrap();

    // Full GET.
    let (status, headers, body) = get(&fixture.app, "/docs/file.txt").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header_str(&headers, "accept-ranges"), Some("bytes"));
    assert_eq!(header_str(&headers, "content-length"), Some("10"));
    assert_eq!(body, b"0123456789");

    // HEAD returns matching metadata headers without a body.
    let (status, headers, body) = head(&fixture.app, "/docs/file.txt", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header_str(&headers, "accept-ranges"), Some("bytes"));
    assert_eq!(header_str(&headers, "content-length"), Some("10"));
    assert!(body.is_empty());

    // Single ranges: explicit, open-ended, and suffix.
    let (status, headers, body) = get_range(&fixture.app, "/docs/file.txt", "bytes=0-3").await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(header_str(&headers, "accept-ranges"), Some("bytes"));
    assert_eq!(header_str(&headers, "content-range"), Some("bytes 0-3/10"));
    assert_eq!(header_str(&headers, "content-length"), Some("4"));
    assert_eq!(body, b"0123");

    let (status, headers, body) = get_range(&fixture.app, "/docs/file.txt", "bytes=2-").await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(header_str(&headers, "content-range"), Some("bytes 2-9/10"));
    assert_eq!(header_str(&headers, "content-length"), Some("8"));
    assert_eq!(body, b"23456789");

    let (status, headers, body) = get_range(&fixture.app, "/docs/file.txt", "bytes=-3").await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(header_str(&headers, "content-range"), Some("bytes 7-9/10"));
    assert_eq!(header_str(&headers, "content-length"), Some("3"));
    assert_eq!(body, b"789");

    let (status, headers, body) = get_range(&fixture.app, "/docs/file.txt", "bytes=0-999").await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(header_str(&headers, "content-range"), Some("bytes 0-9/10"));
    assert_eq!(header_str(&headers, "content-length"), Some("10"));
    assert_eq!(body, b"0123456789");

    // HEAD with Range keeps the 206 status and headers but has no body.
    let (status, headers, body) = head(&fixture.app, "/docs/file.txt", Some("bytes=0-3")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(header_str(&headers, "accept-ranges"), Some("bytes"));
    assert_eq!(header_str(&headers, "content-range"), Some("bytes 0-3/10"));
    assert_eq!(header_str(&headers, "content-length"), Some("4"));
    assert!(body.is_empty());

    // Invalid / unsatisfiable / multi-range requests return 416.
    for range in [
        "bytes=5-2",
        "bytes=10-20",
        "bytes=abc",
        "bytes=0-1,4-5",
        "items=0-1",
        "bytes=-0",
        "bytes=",
    ] {
        let (status, headers, _body) = get_range(&fixture.app, "/docs/file.txt", range).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "GET {range}");
        assert_eq!(
            header_str(&headers, "content-range"),
            Some("bytes */10"),
            "GET {range}"
        );

        let (status, headers, body) = head(&fixture.app, "/docs/file.txt", Some(range)).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "HEAD {range}");
        assert_eq!(
            header_str(&headers, "content-range"),
            Some("bytes */10"),
            "HEAD {range}"
        );
        assert!(body.is_empty());
    }

    // Zero-length file: full GET works, any Range is unsatisfiable.
    let (status, headers, body) = get(&fixture.app, "/docs/zero.txt").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(header_str(&headers, "content-length"), Some("0"));
    assert!(body.is_empty());

    let (status, headers, body) = get_range(&fixture.app, "/docs/zero.txt", "bytes=0-0").await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(header_str(&headers, "content-range"), Some("bytes */0"));
    assert!(body.is_empty());
}

#[tokio::test]
async fn get_and_head_reject_directories_groups_symlinks_and_missing_blobs() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();
    fixture.db.set_tree_entry("docs", "empty", None).unwrap();
    fixture.create_group_entity("g1");
    fixture
        .db
        .set_tree_entry("docs", "groupdir", Some("g1"))
        .unwrap();
    fixture.create_symlink_entity("l1", "target");
    fixture
        .db
        .set_tree_entry("docs", "link", Some("l1"))
        .unwrap();
    fixture.create_ghost_file_entity("ghost", b"missing bytes");
    fixture
        .db
        .set_tree_entry("docs", "ghost.txt", Some("ghost"))
        .unwrap();
    fixture.create_file_entity("f1", b"hello");
    fixture
        .db
        .set_tree_entry("docs", "file.txt", Some("f1"))
        .unwrap();

    for uri in [
        "/docs/",
        "/docs",
        "/docs/empty",
        "/docs/empty/",
        "/docs/groupdir",
        "/docs/groupdir/",
        "/docs/link",
        "/docs/link/",
        "/docs/ghost.txt",
        "/docs/missing.txt",
        "/docs/file.txt/",
        "/missing-tree/file.txt",
    ] {
        let (status, _headers, _body) = get(&fixture.app, uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "GET {uri}");
        let (status, _headers, body) = head(&fixture.app, uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "HEAD {uri}");
        assert!(body.is_empty());
    }
}

#[tokio::test]
async fn path_traversal_encoded_bypasses_are_rejected_before_lookup() {
    let fixture = Fixture::new();
    fixture.db.create_tree("docs").unwrap();
    fixture.create_file_entity("f1", b"secret");
    fixture
        .db
        .set_tree_entry("docs", "secret.txt", Some("f1"))
        .unwrap();

    let bad_get_uris = [
        "/docs/%2e%2e/secret.txt",
        "/docs/../secret.txt",
        "/docs/a%2fb",
        "/docs/a%2Fb",
        "/docs/a%5cb",
        "/docs/a%00b",
        "/docs/a//b",
        "/docs//secret.txt",
        "/BadTree/secret.txt",
        "/-bad/secret.txt",
    ];
    for uri in bad_get_uris {
        let (status, _headers, _body) = get(&fixture.app, uri).await;
        assert!(
            matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND),
            "GET {uri} returned {status}"
        );
        let (status, _headers, _body) = propfind(&fixture.app, uri, Some("0")).await;
        assert!(
            matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND),
            "PROPFIND {uri} returned {status}"
        );
    }

    // Double-encoded slash stays a literal segment and naturally misses the DB.
    let (status, _headers, _body) = get(&fixture.app, "/docs/a%252fb").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _headers, _body) = get(&fixture.app, "/docs/%252e%252e/secret.txt").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Ignored junk names are hidden even when present in the database.
    fixture.create_file_entity("ign", b"junk");
    fixture
        .db
        .set_tree_entry("docs", ".DS_Store", Some("ign"))
        .unwrap();
    fixture
        .db
        .set_tree_entry("docs", "sub/Thumbs.db", Some("ign"))
        .unwrap();
    for uri in ["/docs/.DS_Store", "/docs/sub/Thumbs.db"] {
        let (status, _headers, _body) = get(&fixture.app, uri).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "GET {uri}");
        let (status, _headers, _body) = propfind(&fixture.app, uri, Some("0")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "PROPFIND {uri}");
    }

    // Write methods are still rejected with 405 before path validation.
    let (status, headers, _body) = send(
        &fixture.app,
        Request::builder()
            .method("PUT")
            .uri("/docs/%2e%2e/secret.txt")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(header_str(&headers, "allow"), Some(ALLOW));
}

#[tokio::test]
async fn running_server_serves_http_and_shuts_down() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let fixture = Fixture::new();
    assert_eq!(ServerBindConfig::default().http_bind, "127.0.0.1:8080");
    let config = ServerBindConfig::new("127.0.0.1:0");
    let server = RunningServer::start(
        AppState::new(fixture.db.clone(), fixture.data_root.clone()),
        config,
    )
    .unwrap();
    let addr = server.http_addr;
    assert_ne!(addr.port(), 0);

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8_lossy(&response);
    assert!(response.starts_with("HTTP/1.1 200 OK"));
    assert!(response.contains("\"status\":\"ok\""));

    server.shutdown().await;
}
