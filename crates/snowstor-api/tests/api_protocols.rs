use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use chrono::{TimeZone, Utc};
use http::{HeaderMap, Method, Request, StatusCode};
use snowstor_api::dto::*;
use snowstor_api::{
    install_crypto_provider, AppState, ErrorResponse, RunningServer, ServerBindConfig,
};
use snowstor_core::{
    sha256_bytes, BlobKey, ConditionalWriteMode, ContentEntry, FlakeConfig, FsTree, GcConfig,
    NodeMetadata, ACTIVE_FLAKE_KEY, SCHEMA_VERSION,
};
use snowstor_sidecar::SidecarDb;
use snowstor_storage::{MemoryObjectStore, SnowStore, FLAKE_HISTORY_PREFIX};

struct TestEnv {
    memory: MemoryObjectStore,
    #[allow(dead_code)]
    store: Arc<SnowStore>,
    #[allow(dead_code)]
    sidecar: Option<SidecarDb>,
    server: RunningServer,
}

const DEFAULT_MAX_JSON_BODY_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_MAX_BLOB_BYTES: u64 = 64 * 1024 * 1024 * 1024;

async fn start_env() -> TestEnv {
    start_env_with_limits(DEFAULT_MAX_JSON_BODY_BYTES, DEFAULT_MAX_BLOB_BYTES).await
}

async fn start_env_with_limits(max_json_body_bytes: usize, max_blob_bytes: u64) -> TestEnv {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory.clone()),
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));
    let sidecar = Some(SidecarDb::open_in_memory().expect("open in-memory sidecar"));
    let state = AppState::new(
        Arc::clone(&store),
        sidecar.clone(),
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    )
    .with_limits(max_json_body_bytes, max_blob_bytes, 300);
    let server = RunningServer::start(
        state,
        ServerBindConfig {
            http_bind: "127.0.0.1:0".to_string(),
            tls_bind: Some("127.0.0.1:0".to_string()),
            tls_cert_path: None,
            tls_key_path: None,
            enable_h3: true,
        },
    )
    .await
    .expect("start multi-protocol server");
    TestEnv {
        memory,
        store,
        sidecar,
        server,
    }
}

async fn start_plain_server(store: Arc<SnowStore>, sidecar: Option<SidecarDb>) -> RunningServer {
    let state = AppState::new(
        store,
        sidecar,
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    );
    RunningServer::start(state, ServerBindConfig::new("127.0.0.1:0"))
        .await
        .expect("start plaintext server")
}

async fn connect_h3(
    env: &TestEnv,
) -> (
    quinn::Endpoint,
    tokio::task::JoinHandle<()>,
    h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    String,
) {
    let cert_pem = env
        .server
        .tls_cert_pem
        .clone()
        .expect("ephemeral TLS certificate PEM");
    let h3_addr = env.server.h3_addr.expect("HTTP/3 UDP address");
    let endpoint = quic_client_endpoint(&cert_pem);
    let conn = endpoint
        .connect(h3_addr, "localhost")
        .expect("start QUIC connect")
        .await
        .expect("QUIC handshake");
    let (mut driver, send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .expect("HTTP/3 client connection");
    let driver_task = tokio::spawn(async move {
        let _ = futures::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });
    let authority = format!("https://localhost:{}", h3_addr.port());
    (endpoint, driver_task, send_request, authority)
}

fn metadata(mode: u32) -> NodeMetadata {
    NodeMetadata {
        uid: 1000,
        gid: 1000,
        mode,
        mtime_ns: 1_700_000_000_000_000_000,
        atime_ns: None,
        xattr: BTreeMap::new(),
        acl: Vec::new(),
    }
}

fn quic_client_endpoint(cert_pem: &str) -> quinn::Endpoint {
    install_crypto_provider();
    let mut roots = rustls::RootCertStore::empty();
    let mut reader = cert_pem.as_bytes();
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse server certificate PEM");
    for cert in certs {
        roots.add(cert).expect("trust server certificate");
    }

    let provider = rustls::crypto::CryptoProvider::get_default()
        .expect("crypto provider installed")
        .clone();
    let mut tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls_config.alpn_protocols = vec![b"h3".to_vec()];

    let quic_crypto =
        quinn::crypto::rustls::QuicClientConfig::try_from(tls_config).expect("QUIC client config");
    let client_config = quinn::ClientConfig::new(Arc::new(quic_crypto));

    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().expect("client addr"))
        .expect("create QUIC client endpoint");
    endpoint.set_default_client_config(client_config);
    endpoint
}

async fn h3_request(
    send_request: &mut h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    method: Method,
    uri: String,
    body: Bytes,
) -> (StatusCode, HeaderMap, Bytes) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .body(())
        .expect("build HTTP/3 request");
    let mut stream = send_request
        .send_request(request)
        .await
        .expect("send HTTP/3 request");
    if !body.is_empty() {
        stream.send_data(body).await.expect("send HTTP/3 body");
    }
    stream.finish().await.expect("finish HTTP/3 request");
    let response = stream
        .recv_response()
        .await
        .expect("receive HTTP/3 response");
    let status = response.status();
    let headers = response.headers().clone();

    let mut data = BytesMut::new();
    while let Some(mut chunk) = stream.recv_data().await.expect("receive HTTP/3 body chunk") {
        let remaining = chunk.remaining();
        if remaining > 0 {
            data.extend_from_slice(&chunk.copy_to_bytes(remaining));
        }
    }
    (status, headers, data.freeze())
}

async fn wait_for_sidecar_condition<F>(mut condition: F)
where
    F: FnMut() -> bool,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    loop {
        if condition() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "sidecar condition was not satisfied within 1s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn multi_protocol_server_serves_http1_h2c_h2_tls_and_h3() {
    let env = start_env().await;
    let http_base = format!("http://{}", env.server.http_addr);

    // HTTP/1.1 over plaintext TCP.
    let http1_client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let response = http1_client
        .get(format!("{http_base}/v1/health"))
        .send()
        .await
        .expect("HTTP/1.1 health request");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.version(), http::Version::HTTP_11);
    let health: HealthResponse = response.json().await.expect("health JSON");
    assert_eq!(health.status, "ok");
    assert_eq!(health.version, "0.1.0");
    assert_eq!(
        health.protocols,
        vec!["http/1.1", "h2c", "h2", "h3"]
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    );
    assert_eq!(health.http_addr, env.server.http_addr);
    assert_eq!(health.tls_addr, env.server.tls_addr);
    assert_eq!(health.h3_port, env.server.h3_addr.map(|addr| addr.port()));

    // HTTP/2 plaintext (h2c) over plaintext TCP.
    let h2c_client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .expect("h2c client");
    let response = h2c_client
        .get(format!("{http_base}/v1/health"))
        .send()
        .await
        .expect("h2c health request");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.version(), http::Version::HTTP_2);

    // HTTP/2 TLS ALPN over TLS TCP.
    let tls_addr = env.server.tls_addr.expect("TLS listener address");
    let tls_cert_pem = env
        .server
        .tls_cert_pem
        .clone()
        .expect("ephemeral TLS certificate PEM");
    let h3_addr = env.server.h3_addr.expect("HTTP/3 UDP address");
    let root_cert =
        reqwest::Certificate::from_pem(tls_cert_pem.as_bytes()).expect("reqwest root cert");
    let tls_client = reqwest::Client::builder()
        .add_root_certificate(root_cert)
        .tls_built_in_root_certs(false)
        .build()
        .expect("TLS client");
    let response = tls_client
        .get(format!("https://127.0.0.1:{}/v1/health", tls_addr.port()))
        .send()
        .await
        .expect("TLS health request");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.version(), http::Version::HTTP_2);
    let alt_svc = response
        .headers()
        .get("alt-svc")
        .expect("Alt-Svc header on TLS response")
        .to_str()
        .expect("Alt-Svc header is ASCII");
    assert!(
        alt_svc.contains(&format!("h3=\":{}\"", h3_addr.port())),
        "unexpected Alt-Svc header: {alt_svc}"
    );
    assert!(
        alt_svc.contains("ma=86400"),
        "unexpected Alt-Svc header: {alt_svc}"
    );

    // HTTP/3 QUIC over UDP.
    let endpoint = quic_client_endpoint(&tls_cert_pem);
    let conn = endpoint
        .connect(h3_addr, "localhost")
        .expect("start QUIC connect")
        .await
        .expect("QUIC handshake");
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn))
        .await
        .expect("HTTP/3 client connection");
    let driver_task = tokio::spawn(async move {
        let _ = futures::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });

    let authority = format!("https://localhost:{}", h3_addr.port());
    let (status, headers, body) = h3_request(
        &mut send_request,
        Method::GET,
        format!("{authority}/v1/health"),
        Bytes::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(headers.contains_key("content-type"));
    let health: HealthResponse = serde_json::from_slice(&body).expect("HTTP/3 health JSON");
    assert_eq!(health.status, "ok");
    assert_eq!(health.h3_port, Some(h3_addr.port()));

    // POST /v1/blobs + GET /v1/blobs/{key} roundtrip over HTTP/3.
    let payload = b"http3 blob payload \x00\x01\xff".to_vec();
    let (status, _, body) = h3_request(
        &mut send_request,
        Method::POST,
        format!("{authority}/v1/blobs"),
        Bytes::from(payload.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let uploaded: BlobUploadResult = serde_json::from_slice(&body).expect("upload result JSON");
    assert_eq!(uploaded.blob_key, BlobKey::from_bytes(&payload));
    assert_eq!(uploaded.size, payload.len() as u64);
    assert!(!uploaded.deduplicated);

    let (status, headers, body) = h3_request(
        &mut send_request,
        Method::GET,
        format!("{authority}/v1/blobs/{}", uploaded.blob_key.as_str()),
        Bytes::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), payload.as_slice());
    assert!(headers.contains_key("etag"));
    assert_eq!(
        headers
            .get("x-snowstor-digest")
            .expect("digest header")
            .to_str()
            .expect("digest header ASCII"),
        uploaded.blob_key.as_str()
    );

    // PUT /v1/blobs/{key} with precomputed hash over HTTP/3.
    let put_payload = b"http3 put blob".to_vec();
    let put_key = BlobKey::from_bytes(&put_payload);
    let (status, _, body) = h3_request(
        &mut send_request,
        Method::PUT,
        format!("{authority}/v1/blobs/{}", put_key.as_str()),
        Bytes::from(put_payload),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let put_result: BlobUploadResult = serde_json::from_slice(&body).expect("put result JSON");
    assert_eq!(put_result.blob_key, put_key);

    drop(send_request);
    driver_task.abort();
    endpoint.close(quinn::VarInt::from_u32(0), b"done");
    env.server.shutdown().await;
}

#[tokio::test]
async fn full_restful_lifecycle() {
    let env = start_env().await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    // --- Blobs: streaming upload, dedup upload, HEAD, GET ------------------
    let payload = b"hello snowstor v0.1".to_vec();
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(payload.clone())
        .send()
        .await
        .expect("POST /v1/blobs");
    assert_eq!(response.status(), StatusCode::CREATED);
    let uploaded: BlobUploadResult = response.json().await.expect("upload JSON");
    let blob_key = uploaded.blob_key.clone();
    assert_eq!(blob_key, BlobKey::from_bytes(&payload));
    assert_eq!(uploaded.size, payload.len() as u64);
    assert!(!uploaded.deduplicated);

    // A second POST /v1/blobs of identical bytes deduplicates with 200 OK.
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(payload.clone())
        .send()
        .await
        .expect("POST /v1/blobs dedup");
    assert_eq!(response.status(), StatusCode::OK);
    let dedup_post: BlobUploadResult = response.json().await.expect("POST dedup JSON");
    assert_eq!(dedup_post.blob_key, blob_key);
    assert!(dedup_post.deduplicated);

    let response = client
        .put(format!("{base}/v1/blobs/{}", blob_key.as_str()))
        .body(payload.clone())
        .send()
        .await
        .expect("PUT /v1/blobs/{key}");
    assert_eq!(response.status(), StatusCode::OK);
    let dedup: BlobUploadResult = response.json().await.expect("dedup JSON");
    assert_eq!(dedup.blob_key, blob_key);
    assert!(dedup.deduplicated);

    let wrong_key = BlobKey::from_bytes(b"some other bytes");
    let response = client
        .put(format!("{base}/v1/blobs/{}", wrong_key.as_str()))
        .body(payload.clone())
        .send()
        .await
        .expect("PUT mismatched blob");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: ErrorResponse = response.json().await.expect("error JSON");
    assert_eq!(error.error.code, "upload_hash_mismatch");

    let response = client
        .head(format!("{base}/v1/blobs/{}", blob_key.as_str()))
        .send()
        .await
        .expect("HEAD existing blob");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-length")
            .expect("Content-Length on HEAD")
            .to_str()
            .expect("Content-Length ASCII"),
        payload.len().to_string()
    );

    let missing_key = BlobKey::from_bytes(b"never uploaded");
    let response = client
        .head(format!("{base}/v1/blobs/{}", missing_key.as_str()))
        .send()
        .await
        .expect("HEAD missing blob");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = client
        .get(format!("{base}/v1/blobs/{}", blob_key.as_str()))
        .send()
        .await
        .expect("GET blob");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .expect("content-type")
            .to_str()
            .expect("content-type ASCII"),
        "application/octet-stream"
    );
    assert!(response.headers().get("etag").is_some());
    assert_eq!(
        response
            .headers()
            .get("x-snowstor-digest")
            .expect("digest header")
            .to_str()
            .expect("digest header ASCII"),
        blob_key.as_str()
    );
    let downloaded = response.bytes().await.expect("blob bytes");
    assert_eq!(downloaded.as_ref(), payload.as_slice());

    // --- Objects: manifest submit, fetch, closure --------------------------
    let child_manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "child.bin".to_string(),
        contents: BTreeMap::from([(
            "child.bin".to_string(),
            ContentEntry::File {
                blob: blob_key.clone(),
                size: payload.len() as u64,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    };
    let response = client
        .post(format!("{base}/v1/objects"))
        .json(&child_manifest)
        .send()
        .await
        .expect("POST child manifest");
    assert_eq!(response.status(), StatusCode::CREATED);
    let child_put: ManifestPutResult = response.json().await.expect("child put JSON");
    let child_path = child_put.snow_path.clone();
    assert_eq!(child_path, child_manifest.snow_path().expect("snow path"));
    assert_eq!(child_put.digest, *child_path.digest());

    let parent_manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "parent.bin".to_string(),
        contents: BTreeMap::new(),
        references: BTreeMap::from([("child.bin".to_string(), child_path.clone())]),
        metadata: metadata(0o755),
    };
    let response = client
        .post(format!("{base}/v1/objects"))
        .json(&parent_manifest)
        .send()
        .await
        .expect("POST parent manifest");
    assert_eq!(response.status(), StatusCode::CREATED);
    let parent_put: ManifestPutResult = response.json().await.expect("parent put JSON");
    let parent_path = parent_put.snow_path.clone();

    // POST /v1/objects auto-populates committed_objects in the sidecar. The
    // sidecar write runs on a detached background task, so poll briefly for it.
    let sidecar = env.sidecar.as_ref().expect("sidecar enabled");
    wait_for_sidecar_condition(|| {
        let Ok(committed_records) = sidecar.list_committed_objects() else {
            return false;
        };
        committed_records.iter().any(|record| {
            record.snow_path == child_path
                && record.name == "child.bin"
                && record.total_bytes == payload.len() as u64
        }) && committed_records.iter().any(|record| {
            record.snow_path == parent_path
                && record.name == "parent.bin"
                && record.total_bytes == 0
        })
    })
    .await;
    let committed_records = sidecar
        .list_committed_objects()
        .expect("list committed objects");
    assert!(
        committed_records.iter().any(|record| {
            record.snow_path == child_path
                && record.name == "child.bin"
                && record.total_bytes == payload.len() as u64
        }),
        "child manifest should be auto-recorded in sidecar: {committed_records:?}"
    );
    assert!(
        committed_records.iter().any(|record| {
            record.snow_path == parent_path
                && record.name == "parent.bin"
                && record.total_bytes == 0
        }),
        "parent manifest should be auto-recorded in sidecar: {committed_records:?}"
    );

    let response = client
        .get(format!("{base}/v1/objects/{}", child_path.as_str()))
        .send()
        .await
        .expect("GET child manifest");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched_child: Manifest = response.json().await.expect("child manifest JSON");
    assert_eq!(fetched_child, child_manifest);

    let response = client
        .get(format!("{base}/v1/objects/{}", parent_path.as_str()))
        .send()
        .await
        .expect("GET parent manifest");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched_parent: Manifest = response.json().await.expect("parent manifest JSON");
    assert_eq!(fetched_parent, parent_manifest);

    let response = client
        .get(format!(
            "{base}/v1/objects/{}/closure",
            parent_path.as_str()
        ))
        .send()
        .await
        .expect("GET closure");
    assert_eq!(response.status(), StatusCode::OK);
    let closure: ClosureResult = response.json().await.expect("closure JSON");
    assert!(closure.objects.contains(&parent_path));
    assert!(closure.objects.contains(&child_path));
    assert!(closure.blobs.contains(&blob_key));

    // --- Trees: none + zstd, query/path fetch, diff ------------------------
    let tree1_request = serde_json::json!({
        "tree_id": "main-tree",
        "name": "main",
        "parent_id": null,
        "compression": "none",
        "entries": { "/docs/parent.bin": parent_path.as_str() }
    });
    let response = client
        .post(format!("{base}/v1/trees"))
        .json(&tree1_request)
        .send()
        .await
        .expect("POST tree none");
    assert_eq!(response.status(), StatusCode::CREATED);
    let tree1_put: TreePutResult = response.json().await.expect("tree1 put JSON");
    let tree1_key = tree1_put.tree_key.clone();
    assert_eq!(tree1_key.compression(), TreeCompression::None);
    assert_eq!(tree1_put.entry_count, 1);
    assert!(!tree1_put.deduplicated);

    let tree2_request = serde_json::json!({
        "tree_id": "main-tree",
        "name": "main",
        "parent_id": "main-tree",
        "compression": "zstd",
        "entries": {
            "/docs/parent.bin": parent_path.as_str(),
            "/docs/child.bin": child_path.as_str()
        }
    });
    let response = client
        .post(format!("{base}/v1/trees"))
        .json(&tree2_request)
        .send()
        .await
        .expect("POST tree zstd");
    assert_eq!(response.status(), StatusCode::CREATED);
    let tree2_put: TreePutResult = response.json().await.expect("tree2 put JSON");
    let tree2_key = tree2_put.tree_key.clone();
    assert_eq!(tree2_key.compression(), TreeCompression::Zstd);
    assert_eq!(tree2_put.entry_count, 2);

    let response = client
        .get(format!("{base}/v1/trees"))
        .query(&[("key", tree1_key.as_str())])
        .send()
        .await
        .expect("GET tree by query");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched_tree: FsTree = response.json().await.expect("tree JSON");
    assert_eq!(fetched_tree.header.compression, TreeCompression::None);
    assert_eq!(fetched_tree.entries.len(), 1);
    assert_eq!(
        fetched_tree.entries.get("/docs/parent.bin"),
        Some(&parent_path)
    );

    let response = client
        .get(format!("{base}/v1/trees/{}", tree2_key.as_str()))
        .send()
        .await
        .expect("GET tree by wildcard path");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched_tree2: FsTree = response.json().await.expect("tree2 JSON");
    assert_eq!(fetched_tree2.header.compression, TreeCompression::Zstd);
    assert_eq!(fetched_tree2.entries.len(), 2);

    let response = client
        .get(format!("{base}/v1/trees/diff"))
        .query(&[("from", tree1_key.as_str()), ("to", tree2_key.as_str())])
        .send()
        .await
        .expect("GET tree diff");
    assert_eq!(response.status(), StatusCode::OK);
    let diff: TreeDiff = response.json().await.expect("diff JSON");
    assert_eq!(diff.added.len(), 1);
    assert_eq!(diff.added[0].virtual_path, "/docs/child.bin");
    assert!(diff.removed.is_empty());
    assert!(diff.modified.is_empty());

    // --- Snow Flake lifecycle ---------------------------------------------
    let response = client
        .get(format!("{base}/v1/flake"))
        .send()
        .await
        .expect("GET flake");
    assert_eq!(response.status(), StatusCode::OK);
    let flake_response: FlakeResponse = response.json().await.expect("flake JSON");
    assert_eq!(flake_response.flake.generation, 0);
    assert!(flake_response.flake.pinned_trees.is_empty());
    assert!(flake_response.flake.pinned_objects.is_empty());
    assert!(
        flake_response.etag.is_some(),
        "first archive admission initializes an explicit generation-0 meta/snow.flake"
    );

    let response = client
        .post(format!("{base}/v1/flake/trees/main"))
        .json(&serde_json::json!({
            "expected_generation": 0,
            "tree_key": tree1_key.as_str()
        }))
        .send()
        .await
        .expect("POST pin tree");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 1);
    assert_eq!(
        flake
            .pinned_trees
            .get("main")
            .expect("main pinned")
            .tree_key,
        tree1_key
    );

    let response = client
        .get(format!(
            "{base}/v1/objects/{}/referrers",
            child_path.as_str()
        ))
        .send()
        .await
        .expect("GET referrers");
    assert_eq!(response.status(), StatusCode::OK);
    let referrers: ReferrersResponse = response.json().await.expect("referrers JSON");
    assert_eq!(referrers.snow_path, child_path);
    assert_eq!(referrers.referrers, vec![parent_path.clone()]);

    let response = client
        .post(format!("{base}/v1/flake/pins"))
        .json(&serde_json::json!({
            "expected_generation": 1,
            "snow_path": child_path.as_str()
        }))
        .send()
        .await
        .expect("POST pin object");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 2);
    assert!(flake.pinned_objects.contains_key(&child_path));

    let response = client
        .delete(format!("{base}/v1/flake/pins/{}", child_path.as_str()))
        .query(&[("expected_generation", "2")])
        .send()
        .await
        .expect("DELETE unpin object");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 3);
    assert!(!flake.pinned_objects.contains_key(&child_path));

    let response = client
        .get(format!("{base}/v1/flake/history"))
        .send()
        .await
        .expect("GET flake history");
    assert_eq!(response.status(), StatusCode::OK);
    let history: FlakeHistoryResponse = response.json().await.expect("history JSON");
    assert_eq!(
        history
            .history
            .iter()
            .map(|entry| entry.generation)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let response = client
        .post(format!("{base}/v1/flake/rollback"))
        .json(&serde_json::json!({
            "expected_generation": 3,
            "target_generation": 1
        }))
        .send()
        .await
        .expect("POST rollback");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 4);
    assert_eq!(
        flake
            .pinned_trees
            .get("main")
            .expect("main pinned")
            .tree_key,
        tree1_key
    );
    assert!(flake.pinned_objects.is_empty());

    let response = client
        .post(format!("{base}/v1/flake/pins"))
        .json(&serde_json::json!({
            "expected_generation": 0,
            "snow_path": child_path.as_str()
        }))
        .send()
        .await
        .expect("POST conflicting pin");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let error: ErrorResponse = response.json().await.expect("conflict error JSON");
    assert_eq!(error.error.code, "generation_conflict");

    // Unpin tree via query parameter, then re-pin via JSON body.
    let response = client
        .delete(format!("{base}/v1/flake/trees/main"))
        .query(&[("expected_generation", "4")])
        .send()
        .await
        .expect("DELETE unpin tree");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 5);
    assert!(flake.pinned_trees.is_empty());

    let response = client
        .post(format!("{base}/v1/flake/trees/main"))
        .json(&serde_json::json!({
            "expected_generation": 5,
            "tree_key": tree1_key.as_str()
        }))
        .send()
        .await
        .expect("POST re-pin tree");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 6);

    // --- GC (dry run + real) and scrub ------------------------------------
    let orphan_tree_request = serde_json::json!({
        "tree_id": "orphan",
        "name": "orphan",
        "parent_id": null,
        "compression": "none",
        "entries": {}
    });
    let response = client
        .post(format!("{base}/v1/trees"))
        .json(&orphan_tree_request)
        .send()
        .await
        .expect("POST orphan tree");
    assert_eq!(response.status(), StatusCode::CREATED);
    let orphan_put: TreePutResult = response.json().await.expect("orphan tree JSON");
    let orphan_key = orphan_put.tree_key.as_str().to_string();

    let response = client
        .post(format!("{base}/v1/gc"))
        .json(&serde_json::json!({
            "dry_run": true,
            "grace_period_secs": 0
        }))
        .send()
        .await
        .expect("POST gc dry run");
    assert_eq!(response.status(), StatusCode::OK);
    let dry_report: GcReport = response.json().await.expect("gc dry report JSON");
    assert!(dry_report.dry_run);
    assert!(dry_report.would_delete_keys.contains(&orphan_key));
    assert!(dry_report.deleted_keys.is_empty());
    assert!(env.memory.contains(&orphan_key));

    let response = client
        .post(format!("{base}/v1/gc"))
        .json(&serde_json::json!({
            "dry_run": false,
            "grace_period_secs": 0
        }))
        .send()
        .await
        .expect("POST gc real");
    assert_eq!(response.status(), StatusCode::OK);
    let report: GcReport = response.json().await.expect("gc report JSON");
    assert!(!report.dry_run);
    assert!(report.deleted_keys.contains(&orphan_key));
    assert!(!env.memory.contains(&orphan_key));
    assert!(report.marked_blobs >= 1);
    assert!(report.marked_objects >= 2);
    assert!(report.marked_trees >= 1);

    let response = client
        .post(format!("{base}/v1/scrub"))
        .send()
        .await
        .expect("POST scrub");
    assert_eq!(response.status(), StatusCode::OK);
    let scrub: ScrubReport = response.json().await.expect("scrub report JSON");
    assert!(scrub.ok);
    assert!(scrub.corrupted.is_empty());
    assert!(scrub.checked_blobs >= 1);
    assert!(scrub.checked_objects >= 2);
    assert!(scrub.checked_trees >= 1);

    // --- Sidecar: cues, todo, semantic state, committed, tree lookup ------
    let cue_input = PassiveCueInput {
        snow_path: child_path.clone(),
        source_host: "host-a".to_string(),
        original_abs_path: "/data/child.bin".to_string(),
        mtime_min_ns: Some(1_000),
        mtime_max_ns: Some(2_000),
        uploaded_at: Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap(),
        total_bytes: payload.len() as u64,
    };
    let response = client
        .post(format!("{base}/v1/sidecar/cues"))
        .json(&cue_input)
        .send()
        .await
        .expect("POST sidecar cue");
    assert_eq!(response.status(), StatusCode::CREATED);
    let cue_id: CueIdResponse = response.json().await.expect("cue id JSON");
    assert!(cue_id.id > 0);

    let response = client
        .get(format!("{base}/v1/sidecar/cues/{}", child_path.as_str()))
        .send()
        .await
        .expect("GET sidecar cues");
    assert_eq!(response.status(), StatusCode::OK);
    let cues: Vec<PassiveCueRecord> = response.json().await.expect("cues JSON");
    assert_eq!(cues.len(), 1);
    assert_eq!(cues[0].id, cue_id.id);
    assert_eq!(cues[0].snow_path, child_path);
    assert_eq!(cues[0].source_host, "host-a");

    let response = client
        .get(format!("{base}/v1/sidecar/todo"))
        .send()
        .await
        .expect("GET sidecar todo");
    assert_eq!(response.status(), StatusCode::OK);
    let todo: TodoResponse = response.json().await.expect("todo JSON");
    assert!(todo.todo.contains(&child_path));
    assert!(todo.todo.contains(&parent_path));

    let semantic = SemanticStateRecord {
        snow_path: child_path.clone(),
        status: SemanticStatus::Confirmed,
        description: Some("done".to_string()),
        tags_json: Some(r#"["test"]"#.to_string()),
        confidence: Some(0.99),
        sample_cache_json: None,
        updated_at: Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 1).unwrap(),
    };
    let response = client
        .post(format!(
            "{base}/v1/sidecar/semantic/{}",
            child_path.as_str()
        ))
        .json(&semantic)
        .send()
        .await
        .expect("POST semantic state");
    assert_eq!(response.status(), StatusCode::OK);
    let stored: SemanticStateRecord = response.json().await.expect("semantic JSON");
    assert_eq!(stored, semantic);

    let response = client
        .get(format!(
            "{base}/v1/sidecar/semantic/{}",
            child_path.as_str()
        ))
        .send()
        .await
        .expect("GET semantic state");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched: SemanticStateRecord = response.json().await.expect("semantic JSON");
    assert_eq!(fetched, semantic);

    let response = client
        .get(format!("{base}/v1/sidecar/todo"))
        .send()
        .await
        .expect("GET sidecar todo after confirm");
    assert_eq!(response.status(), StatusCode::OK);
    let todo: TodoResponse = response.json().await.expect("todo JSON");
    assert!(!todo.todo.contains(&child_path));
    assert!(todo.todo.contains(&parent_path));

    let committed = CommittedObjectRecord {
        snow_path: child_path.clone(),
        name: "child.bin".to_string(),
        total_bytes: payload.len() as u64,
        committed_at: Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 2).unwrap(),
    };
    let response = client
        .post(format!("{base}/v1/sidecar/committed"))
        .json(&committed)
        .send()
        .await
        .expect("POST committed object");
    assert_eq!(response.status(), StatusCode::OK);
    let ack: AckResponse = response.json().await.expect("ack JSON");
    assert!(ack.ok);

    let response = client
        .get(format!(
            "{base}/v1/sidecar/trees/lookup/{}",
            child_path.as_str()
        ))
        .send()
        .await
        .expect("GET sidecar tree lookup");
    assert_eq!(response.status(), StatusCode::OK);
    let locations: Vec<CachedTreeLocation> = response.json().await.expect("locations JSON");
    assert!(
        locations.is_empty(),
        "lookup must only return active pinned trees (tree1 has no /docs/child.bin), got {locations:?}"
    );
    assert!(locations
        .iter()
        .all(|location| location.tree_key != tree2_key));

    // DELETE /v1/flake/trees/{tree_id} with a JSON body.
    let response = client
        .delete(format!("{base}/v1/flake/trees/main"))
        .json(&serde_json::json!({"expected_generation": 6}))
        .send()
        .await
        .expect("DELETE unpin tree via JSON body");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("flake JSON");
    assert_eq!(flake.generation, 7);
    assert!(flake.pinned_trees.is_empty());

    env.server.shutdown().await;
}

#[tokio::test]
async fn sidecar_endpoints_return_501_when_disabled() {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory),
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));
    let state = AppState::new(
        store,
        None,
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    );
    let server = RunningServer::start(state, ServerBindConfig::new("127.0.0.1:0"))
        .await
        .expect("start plaintext server");
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    let response = client
        .get(format!("{base}/v1/sidecar/todo"))
        .send()
        .await
        .expect("GET sidecar todo");
    assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
    let error: ErrorResponse = response.json().await.expect("error JSON");
    assert_eq!(error.error.code, "sidecar_disabled");

    let response = client
        .post(format!("{base}/v1/sidecar/trees/cache"))
        .send()
        .await
        .expect("POST sidecar trees cache");
    assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
    let error: ErrorResponse = response.json().await.expect("error JSON");
    assert_eq!(error.error.code, "sidecar_disabled");

    server.shutdown().await;
}

#[tokio::test]
async fn oversized_json_body_returns_413() {
    let env = start_env_with_limits(256, DEFAULT_MAX_BLOB_BYTES).await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    let response = client
        .post(format!("{base}/v1/objects"))
        .header("content-type", "application/json")
        .body(vec![b' '; 1024])
        .send()
        .await
        .expect("POST oversized JSON");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let error: ErrorResponse = response.json().await.expect("error JSON");
    assert_eq!(error.error.code, "payload_too_large");

    env.server.shutdown().await;
}

#[tokio::test]
async fn oversized_blob_upload_returns_413_over_http1_and_http3() {
    let env = start_env_with_limits(DEFAULT_MAX_JSON_BODY_BYTES, 1024).await;
    let oversized = vec![b'x'; 2048];
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    // HTTP/1.1 POST /v1/blobs.
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(oversized.clone())
        .send()
        .await
        .expect("HTTP/1.1 POST oversized blob");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let error: ErrorResponse = response.json().await.expect("error JSON");
    assert_eq!(error.error.code, "payload_too_large");

    // HTTP/1.1 PUT /v1/blobs/{key}.
    let oversized_key = BlobKey::from_bytes(&oversized);
    let response = client
        .put(format!("{base}/v1/blobs/{}", oversized_key.as_str()))
        .body(oversized.clone())
        .send()
        .await
        .expect("HTTP/1.1 PUT oversized blob");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let error: ErrorResponse = response.json().await.expect("error JSON");
    assert_eq!(error.error.code, "payload_too_large");

    // HTTP/3 POST and PUT.
    let (endpoint, driver_task, mut send_request, authority) = connect_h3(&env).await;
    let (status, _, body) = h3_request(
        &mut send_request,
        Method::POST,
        format!("{authority}/v1/blobs"),
        Bytes::from(oversized.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let error: ErrorResponse = serde_json::from_slice(&body).expect("HTTP/3 error JSON");
    assert_eq!(error.error.code, "payload_too_large");

    let (status, _, body) = h3_request(
        &mut send_request,
        Method::PUT,
        format!("{authority}/v1/blobs/{}", oversized_key.as_str()),
        Bytes::from(oversized),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let error: ErrorResponse = serde_json::from_slice(&body).expect("HTTP/3 error JSON");
    assert_eq!(error.error.code, "payload_too_large");

    drop(send_request);
    driver_task.abort();
    endpoint.close(quinn::VarInt::from_u32(0), b"done");
    env.server.shutdown().await;
}

#[tokio::test]
async fn multi_mib_blob_streams_independently_of_json_cap_over_http1_and_http3() {
    let env = start_env_with_limits(64 * 1024, DEFAULT_MAX_BLOB_BYTES).await;
    let payload: Vec<u8> = (0..2 * 1024 * 1024)
        .map(|index| (index % 251) as u8)
        .collect();
    let expected_key = BlobKey::from_bytes(&payload);
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    // HTTP/1.1 streaming upload (2 MiB > 64 KiB JSON cap).
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(payload.clone())
        .send()
        .await
        .expect("HTTP/1.1 POST 2 MiB blob");
    assert_eq!(response.status(), StatusCode::CREATED);
    let uploaded: BlobUploadResult = response.json().await.expect("upload JSON");
    assert_eq!(uploaded.blob_key, expected_key);
    assert_eq!(uploaded.size, payload.len() as u64);
    assert!(!uploaded.deduplicated);

    // HTTP/1.1 streaming download.
    let response = client
        .get(format!("{base}/v1/blobs/{}", expected_key.as_str()))
        .send()
        .await
        .expect("HTTP/1.1 GET 2 MiB blob");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-length")
            .expect("Content-Length")
            .to_str()
            .expect("Content-Length ASCII"),
        payload.len().to_string()
    );
    let downloaded = response.bytes().await.expect("blob bytes");
    assert_eq!(downloaded.as_ref(), payload.as_slice());

    // HTTP/3 streaming upload and download.
    let (endpoint, driver_task, mut send_request, authority) = connect_h3(&env).await;
    let (status, _, body) = h3_request(
        &mut send_request,
        Method::POST,
        format!("{authority}/v1/blobs"),
        Bytes::from(payload.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let uploaded: BlobUploadResult = serde_json::from_slice(&body).expect("upload JSON");
    assert_eq!(uploaded.blob_key, expected_key);
    assert_eq!(uploaded.size, payload.len() as u64);
    assert!(uploaded.deduplicated);

    let (status, headers, body) = h3_request(
        &mut send_request,
        Method::GET,
        format!("{authority}/v1/blobs/{}", expected_key.as_str()),
        Bytes::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), payload.as_slice());
    assert!(headers.contains_key("etag"));
    assert_eq!(
        headers
            .get("content-length")
            .expect("Content-Length")
            .to_str()
            .expect("Content-Length ASCII"),
        payload.len().to_string()
    );

    drop(send_request);
    driver_task.abort();
    endpoint.close(quinn::VarInt::from_u32(0), b"done");
    env.server.shutdown().await;
}

#[tokio::test]
async fn tree_query_accepts_tree_key_and_key_alias() {
    let env = start_env().await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    let response = client
        .post(format!("{base}/v1/trees"))
        .json(&serde_json::json!({
            "tree_id": "tree-query",
            "name": "tree-query",
            "parent_id": null,
            "compression": "none",
            "entries": {}
        }))
        .send()
        .await
        .expect("POST tree");
    assert_eq!(response.status(), StatusCode::CREATED);
    let put: TreePutResult = response.json().await.expect("tree put JSON");
    let tree_key = put.tree_key.as_str().to_string();

    let response = client
        .get(format!("{base}/v1/trees"))
        .query(&[("tree_key", tree_key.as_str())])
        .send()
        .await
        .expect("GET tree by tree_key query");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched: FsTree = response.json().await.expect("tree JSON");
    assert_eq!(fetched.header.id, "tree-query");

    let response = client
        .get(format!("{base}/v1/trees"))
        .query(&[("key", tree_key.as_str())])
        .send()
        .await
        .expect("GET tree by key alias query");
    assert_eq!(response.status(), StatusCode::OK);
    let fetched_alias: FsTree = response.json().await.expect("tree JSON");
    assert_eq!(fetched_alias, fetched);

    env.server.shutdown().await;
}

#[tokio::test]
async fn health_omits_h2_and_h3_when_tls_and_h3_disabled() {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory),
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));
    let state = AppState::new(
        store,
        None,
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    );
    let server = RunningServer::start(state, ServerBindConfig::new("127.0.0.1:0"))
        .await
        .expect("start plaintext server");
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    let response = client
        .get(format!("{base}/v1/health"))
        .send()
        .await
        .expect("GET /v1/health");
    assert_eq!(response.status(), StatusCode::OK);
    let health: HealthResponse = response.json().await.expect("health JSON");
    assert_eq!(
        health.protocols,
        vec!["http/1.1".to_string(), "h2c".to_string()]
    );
    assert!(health.tls_addr.is_none());
    assert!(health.h3_port.is_none());

    server.shutdown().await;
}

#[tokio::test]
async fn raw_http_get_never_delivers_complete_corrupted_blob() {
    let env = start_env().await;
    let payload: Vec<u8> = (0..128 * 1024).map(|index| (index % 251) as u8).collect();
    let key = BlobKey::from_bytes(&payload);
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    // Upload a 128 KiB multi-chunk blob through the streaming endpoint.
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(payload.clone())
        .send()
        .await
        .expect("upload blob");
    assert_eq!(response.status(), StatusCode::CREATED);
    let uploaded: BlobUploadResult = response.json().await.expect("upload JSON");
    assert_eq!(uploaded.blob_key, key);
    assert_eq!(uploaded.size, payload.len() as u64);

    // Corrupt the stored bytes in place, keeping the same length.
    let mut corrupted = payload.clone();
    corrupted[0] ^= 0xff;
    corrupted[payload.len() - 1] ^= 0xff;
    env.memory
        .corrupt_raw_bytes(key.s3_key(), &corrupted)
        .expect("corrupt stored blob bytes");
    assert_eq!(
        env.memory.raw_bytes(key.s3_key()).as_deref(),
        Some(corrupted.as_slice())
    );

    // Issue a raw HTTP/1.1 GET with no client-side hashing and read the body.
    let response = client
        .get(format!("{base}/v1/blobs/{}", key.as_str()))
        .send()
        .await;
    match response {
        Ok(response) => {
            let status = response.status();
            if status.is_success() {
                let body = response.bytes().await;
                assert!(
                    body.is_err(),
                    "raw HTTP/1.1 GET must not deliver a complete corrupted 200 OK body"
                );
            } else {
                assert!(
                    status.is_client_error() || status.is_server_error(),
                    "unexpected HTTP status {status}"
                );
            }
        }
        Err(err) => {
            // The connection was aborted before a complete response body was
            // delivered, so no corrupted 200 OK body reached the raw client.
            assert!(
                err.is_request() || err.is_body() || err.is_decode(),
                "unexpected raw HTTP/1.1 GET error: {err}"
            );
        }
    }

    env.server.shutdown().await;
}

#[tokio::test]
async fn derive_object_cascades_and_rejects_stale_generation() {
    let env = start_env().await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    let child_v1_payload = b"derive child version one payload".to_vec();
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(child_v1_payload.clone())
        .send()
        .await
        .expect("POST child v1 blob");
    assert_eq!(response.status(), StatusCode::CREATED);
    let child_v1_blob: BlobUploadResult = response.json().await.expect("blob JSON");
    let child_v1 = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "child.bin".to_string(),
        contents: BTreeMap::from([(
            "child.bin".to_string(),
            ContentEntry::File {
                blob: child_v1_blob.blob_key.clone(),
                size: child_v1_payload.len() as u64,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    };
    let response = client
        .post(format!("{base}/v1/objects"))
        .json(&child_v1)
        .send()
        .await
        .expect("POST child v1 manifest");
    assert_eq!(response.status(), StatusCode::CREATED);
    let child_v1_put: ManifestPutResult = response.json().await.expect("child v1 put JSON");
    let child_v1_path = child_v1_put.snow_path;

    let parent_payload = b"derive parent payload".to_vec();
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(parent_payload.clone())
        .send()
        .await
        .expect("POST parent blob");
    assert_eq!(response.status(), StatusCode::CREATED);
    let parent_blob: BlobUploadResult = response.json().await.expect("parent blob JSON");
    let parent_v1 = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "parent.bin".to_string(),
        contents: BTreeMap::from([(
            "parent.txt".to_string(),
            ContentEntry::File {
                blob: parent_blob.blob_key.clone(),
                size: parent_payload.len() as u64,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::from([("child.bin".to_string(), child_v1_path.clone())]),
        metadata: metadata(0o755),
    };
    let response = client
        .post(format!("{base}/v1/objects"))
        .json(&parent_v1)
        .send()
        .await
        .expect("POST parent v1 manifest");
    assert_eq!(response.status(), StatusCode::CREATED);
    let parent_v1_put: ManifestPutResult = response.json().await.expect("parent v1 put JSON");
    let parent_v1_path = parent_v1_put.snow_path;

    let response = client
        .post(format!("{base}/v1/trees"))
        .json(&serde_json::json!({
            "tree_id": "main",
            "name": "main",
            "parent_id": null,
            "compression": "none",
            "entries": { "/parent": parent_v1_path.as_str() }
        }))
        .send()
        .await
        .expect("POST tree");
    assert_eq!(response.status(), StatusCode::CREATED);
    let tree1_put: TreePutResult = response.json().await.expect("tree put JSON");
    let tree1_key = tree1_put.tree_key;

    let response = client
        .post(format!("{base}/v1/flake/trees/main"))
        .json(&serde_json::json!({
            "expected_generation": 0,
            "tree_key": tree1_key.as_str()
        }))
        .send()
        .await
        .expect("POST pin tree");
    assert_eq!(response.status(), StatusCode::OK);

    let child_v2_payload = b"derive child version two payload".to_vec();
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(child_v2_payload.clone())
        .send()
        .await
        .expect("POST child v2 blob");
    assert_eq!(response.status(), StatusCode::CREATED);
    let child_v2_blob: BlobUploadResult = response.json().await.expect("blob JSON");
    let child_v2 = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "child.bin".to_string(),
        contents: BTreeMap::from([(
            "child.bin".to_string(),
            ContentEntry::File {
                blob: child_v2_blob.blob_key.clone(),
                size: child_v2_payload.len() as u64,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    };
    let child_v2_path = child_v2.snow_path().expect("child v2 snow path");

    let response = client
        .post(format!(
            "{base}/v1/objects/{}/derive",
            child_v1_path.as_str()
        ))
        .json(&DeriveObjectRequest {
            manifest: child_v2.clone(),
            expected_generation: 1,
            tree_ids: None,
        })
        .send()
        .await
        .expect("POST derive");
    assert_eq!(response.status(), StatusCode::OK);
    let cascade: CascadeUpdateResult = response.json().await.expect("cascade JSON");
    assert_eq!(cascade.old_path, child_v1_path);
    assert_eq!(cascade.new_path, child_v2_path);
    let parent_v2_path = cascade
        .derived_objects
        .get(&parent_v1_path)
        .cloned()
        .expect("parent derived object");
    assert_eq!(cascade.derived_objects.len(), 1);
    assert_eq!(cascade.flake.generation, 2);
    let tree2_key = cascade
        .updated_trees
        .get("main")
        .cloned()
        .expect("updated main tree key");
    assert_eq!(
        cascade
            .flake
            .pinned_trees
            .get("main")
            .expect("main pinned")
            .tree_key,
        tree2_key
    );

    // New parent manifest references the new child.
    let response = client
        .get(format!("{base}/v1/objects/{}", parent_v2_path.as_str()))
        .send()
        .await
        .expect("GET new parent manifest");
    assert_eq!(response.status(), StatusCode::OK);
    let parent_v2: Manifest = response.json().await.expect("parent v2 JSON");
    assert_eq!(
        parent_v2.references.get("child.bin"),
        Some(&child_v2_path),
        "derived parent should reference new child"
    );

    // New FsTree points at the new parent manifest.
    let response = client
        .get(format!("{base}/v1/trees"))
        .query(&[("tree_key", tree2_key.as_str())])
        .send()
        .await
        .expect("GET new tree");
    assert_eq!(response.status(), StatusCode::OK);
    let tree2: FsTree = response.json().await.expect("tree2 JSON");
    assert_eq!(tree2.entries.get("/parent"), Some(&parent_v2_path));

    // Sidecar committed records include both new child and derived parent, and
    // the updated tree is cached in fs_tree_cache. These writes run on a
    // detached background task, so poll briefly for them to settle.
    let sidecar = env.sidecar.as_ref().expect("sidecar enabled");
    wait_for_sidecar_condition(|| {
        let Ok(committed) = sidecar.list_committed_objects() else {
            return false;
        };
        let has_child = committed.iter().any(|record| {
            record.snow_path == child_v2_path
                && record.name == "child.bin"
                && record.total_bytes == child_v2_payload.len() as u64
        });
        let has_parent = committed.iter().any(|record| {
            record.snow_path == parent_v2_path
                && record.name == "parent.bin"
                && record.total_bytes == parent_payload.len() as u64
        });
        let has_tree = sidecar
            .has_cached_tree(&tree2_key)
            .expect("has_cached_tree");
        has_child && has_parent && has_tree
    })
    .await;
    let committed = sidecar
        .list_committed_objects()
        .expect("list committed objects");
    assert!(committed.iter().any(|record| {
        record.snow_path == child_v2_path
            && record.name == "child.bin"
            && record.total_bytes == child_v2_payload.len() as u64
    }));
    assert!(committed.iter().any(|record| {
        record.snow_path == parent_v2_path
            && record.name == "parent.bin"
            && record.total_bytes == parent_payload.len() as u64
    }));
    assert!(sidecar
        .has_cached_tree(&tree2_key)
        .expect("has_cached_tree"));
    assert!(sidecar
        .list_cached_tree_keys()
        .expect("list_cached_tree_keys")
        .contains(&tree2_key));

    // Stale expected_generation is rejected with 409 Conflict.
    let response = client
        .post(format!(
            "{base}/v1/objects/{}/derive",
            child_v1_path.as_str()
        ))
        .json(&DeriveObjectRequest {
            manifest: child_v2,
            expected_generation: 1,
            tree_ids: None,
        })
        .send()
        .await
        .expect("POST stale derive");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let error: ErrorResponse = response.json().await.expect("conflict error JSON");
    assert_eq!(error.error.code, "generation_conflict");

    env.server.shutdown().await;
}

async fn setup_store_with_two_pinned_trees() -> (Arc<SnowStore>, SnowPath, TreeKey, TreeKey) {
    setup_store_with_two_pinned_trees_and_retention(FlakeConfig::default().history_retention).await
}

async fn setup_store_with_two_pinned_trees_and_retention(
    history_retention: usize,
) -> (Arc<SnowStore>, SnowPath, TreeKey, TreeKey) {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory),
        GcConfig::default(),
        FlakeConfig { history_retention },
        ConditionalWriteMode::Auto,
    ));
    let payload = b"on-demand tree cache lookup payload".to_vec();
    let blob_key = BlobKey::from_bytes(&payload);
    store
        .put_blob_with_key(&blob_key, Bytes::from(payload.clone()))
        .await
        .expect("put blob");
    let manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "lookup.bin".to_string(),
        contents: BTreeMap::from([(
            "lookup.bin".to_string(),
            ContentEntry::File {
                blob: blob_key,
                size: payload.len() as u64,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    };
    let put = store.put_manifest(&manifest).await.expect("put manifest");
    let snow_path = put.snow_path;
    let timestamp = Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap();
    let tree_a = FsTree {
        header: FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: "main".to_string(),
            name: "main".to_string(),
            parent_id: None,
            timestamp,
            compression: TreeCompression::None,
        },
        entries: BTreeMap::from([("/docs/obj".to_string(), snow_path.clone())]),
    };
    let tree_a_key = store.put_tree(&tree_a).await.expect("put tree a").tree_key;
    let tree_b = FsTree {
        header: FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: "archive".to_string(),
            name: "archive".to_string(),
            parent_id: None,
            timestamp,
            compression: TreeCompression::None,
        },
        entries: BTreeMap::from([("/other/obj".to_string(), snow_path.clone())]),
    };
    let tree_b_key = store.put_tree(&tree_b).await.expect("put tree b").tree_key;
    store
        .pin_tree("main", 0, tree_a_key.clone())
        .await
        .expect("pin main");
    store
        .pin_tree("archive", 1, tree_b_key.clone())
        .await
        .expect("pin archive");
    (store, snow_path, tree_a_key, tree_b_key)
}

async fn setup_store_with_unpinned_trees() -> (Arc<SnowStore>, SnowPath, TreeKey, TreeKey) {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory),
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));
    let payload = b"deterministic tree cache interleaving payload".to_vec();
    let blob_key = BlobKey::from_bytes(&payload);
    store
        .put_blob_with_key(&blob_key, Bytes::from(payload.clone()))
        .await
        .expect("put blob");
    let manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "interleave.bin".to_string(),
        contents: BTreeMap::from([(
            "interleave.bin".to_string(),
            ContentEntry::File {
                blob: blob_key,
                size: payload.len() as u64,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    };
    let put = store.put_manifest(&manifest).await.expect("put manifest");
    let snow_path = put.snow_path;
    let timestamp = Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap();
    let tree_a = FsTree {
        header: FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: "main".to_string(),
            name: "main".to_string(),
            parent_id: None,
            timestamp,
            compression: TreeCompression::None,
        },
        entries: BTreeMap::from([("/docs/obj".to_string(), snow_path.clone())]),
    };
    let tree_a_key = store.put_tree(&tree_a).await.expect("put tree a").tree_key;
    let tree_b = FsTree {
        header: FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: "main".to_string(),
            name: "main-v2".to_string(),
            parent_id: None,
            timestamp,
            compression: TreeCompression::None,
        },
        entries: BTreeMap::from([("/other/obj".to_string(), snow_path.clone())]),
    };
    let tree_b_key = store.put_tree(&tree_b).await.expect("put tree b").tree_key;
    (store, snow_path, tree_a_key, tree_b_key)
}

#[tokio::test]
async fn sidecar_tree_lookup_populates_cache_on_demand_from_store() {
    let (store, snow_path, tree_a_key, tree_b_key) = setup_store_with_two_pinned_trees().await;
    let sidecar = SidecarDb::open_in_memory().expect("open empty sidecar");
    assert!(sidecar
        .list_cached_tree_keys()
        .expect("list cached tree keys")
        .is_empty());
    let server = start_plain_server(Arc::clone(&store), Some(sidecar.clone())).await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    let response = client
        .get(format!(
            "{base}/v1/sidecar/trees/lookup/{}",
            snow_path.as_str()
        ))
        .send()
        .await
        .expect("GET tree lookup");
    assert_eq!(response.status(), StatusCode::OK);
    let locations: Vec<CachedTreeLocation> = response.json().await.expect("locations JSON");
    assert!(locations
        .iter()
        .any(|loc| loc.tree_key == tree_a_key && loc.virtual_path == "/docs/obj"));
    assert!(locations
        .iter()
        .any(|loc| loc.tree_key == tree_b_key && loc.virtual_path == "/other/obj"));

    assert!(sidecar.has_cached_tree(&tree_a_key).expect("has tree a"));
    assert!(sidecar.has_cached_tree(&tree_b_key).expect("has tree b"));
    let cached_keys = sidecar.list_cached_tree_keys().expect("list cached keys");
    assert!(cached_keys.contains(&tree_a_key));
    assert!(cached_keys.contains(&tree_b_key));

    server.shutdown().await;
}

#[tokio::test]
async fn sidecar_tree_cache_endpoint_caches_explicit_and_all_active_trees() {
    let (store, _snow_path, tree_a_key, tree_b_key) = setup_store_with_two_pinned_trees().await;
    let sidecar = SidecarDb::open_in_memory().expect("open empty sidecar");
    let server = start_plain_server(Arc::clone(&store), Some(sidecar.clone())).await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    // Explicit tree key caches only that tree.
    let response = client
        .post(format!("{base}/v1/sidecar/trees/cache"))
        .json(&CacheTreesRequest {
            tree_key: Some(tree_a_key.clone()),
        })
        .send()
        .await
        .expect("POST explicit cache");
    assert_eq!(response.status(), StatusCode::OK);
    let cached: CacheTreesResponse = response.json().await.expect("cache JSON");
    assert_eq!(cached.cached_tree_keys, vec![tree_a_key.clone()]);
    assert!(sidecar.has_cached_tree(&tree_a_key).expect("has tree a"));
    assert!(!sidecar.has_cached_tree(&tree_b_key).expect("has tree b"));

    // Empty body caches all active pinned trees.
    let response = client
        .post(format!("{base}/v1/sidecar/trees/cache"))
        .send()
        .await
        .expect("POST cache all");
    assert_eq!(response.status(), StatusCode::OK);
    let cached_all: CacheTreesResponse = response.json().await.expect("cache all JSON");
    assert!(cached_all.cached_tree_keys.contains(&tree_a_key));
    assert!(cached_all.cached_tree_keys.contains(&tree_b_key));
    assert_eq!(cached_all.cached_tree_keys.len(), 2);
    assert!(sidecar.has_cached_tree(&tree_b_key).expect("has tree b"));
    let cached_keys = sidecar.list_cached_tree_keys().expect("list cached keys");
    assert!(cached_keys.contains(&tree_a_key));
    assert!(cached_keys.contains(&tree_b_key));

    server.shutdown().await;
}

#[tokio::test]
async fn sidecar_tree_lookup_excludes_stale_trees_and_gc_prunes_cache() {
    let (store, snow_path, tree_a_key, tree_b_key) =
        setup_store_with_two_pinned_trees_and_retention(0).await;
    let sidecar = SidecarDb::open_in_memory().expect("open empty sidecar");
    let server = start_plain_server(Arc::clone(&store), Some(sidecar.clone())).await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    // Initial lookup caches both active pinned trees and returns both locations.
    let response = client
        .get(format!(
            "{base}/v1/sidecar/trees/lookup/{}",
            snow_path.as_str()
        ))
        .send()
        .await
        .expect("initial tree lookup");
    assert_eq!(response.status(), StatusCode::OK);
    let locations: Vec<CachedTreeLocation> = response.json().await.expect("locations JSON");
    assert!(locations.iter().any(|loc| loc.tree_key == tree_a_key));
    assert!(locations.iter().any(|loc| loc.tree_key == tree_b_key));
    assert!(sidecar.has_cached_tree(&tree_a_key).expect("has tree a"));
    assert!(sidecar.has_cached_tree(&tree_b_key).expect("has tree b"));

    // Replace `main` (tree_a) with tree_b so tree_a is no longer active.
    let response = client
        .post(format!("{base}/v1/flake/trees/main"))
        .json(&PinTreeRequest {
            expected_generation: 2,
            tree_key: tree_b_key.clone(),
        })
        .send()
        .await
        .expect("replace main tree");
    assert_eq!(response.status(), StatusCode::OK);

    // Give any detached mutation-triggered prune a moment to settle.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let response = client
        .get(format!(
            "{base}/v1/sidecar/trees/lookup/{}",
            snow_path.as_str()
        ))
        .send()
        .await
        .expect("lookup after replacement");
    assert_eq!(response.status(), StatusCode::OK);
    let locations: Vec<CachedTreeLocation> = response.json().await.expect("locations JSON");
    assert!(!locations.is_empty());
    assert!(
        locations.iter().all(|loc| loc.tree_key == tree_b_key),
        "lookup must return only active tree_b locations, got {locations:?}"
    );
    assert!(!sidecar.has_cached_tree(&tree_a_key).expect("has tree a"));
    let raw_locations = sidecar
        .lookup_trees_for_object(&snow_path)
        .expect("raw lookup");
    assert!(
        raw_locations.iter().all(|loc| loc.tree_key != tree_a_key),
        "stale tree_a rows must be pruned from fs_tree_cache: {raw_locations:?}"
    );

    // Re-cache tree_a explicitly, then let GC delete it and verify the GC
    // bookkeeping removes it from both SQLite cache tables.
    let response = client
        .post(format!("{base}/v1/sidecar/trees/cache"))
        .json(&CacheTreesRequest {
            tree_key: Some(tree_a_key.clone()),
        })
        .send()
        .await
        .expect("explicitly cache tree_a");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(sidecar.has_cached_tree(&tree_a_key).expect("has tree a"));

    let response = client
        .post(format!("{base}/v1/gc"))
        .json(&GcRequest {
            dry_run: false,
            grace_period_secs: Some(0),
            allow_empty_root: false,
        })
        .send()
        .await
        .expect("POST /v1/gc");
    assert_eq!(response.status(), StatusCode::OK);
    let report: GcReport = response.json().await.expect("GC report JSON");
    assert!(
        report
            .deleted_keys
            .iter()
            .any(|key| key == tree_a_key.as_str()),
        "GC must delete unreachable tree_a: {:?}",
        report.deleted_keys
    );

    wait_for_sidecar_condition(|| {
        !sidecar.has_cached_tree(&tree_a_key).unwrap_or(true)
            && sidecar
                .lookup_trees_for_object(&snow_path)
                .map(|locations| locations.iter().all(|loc| loc.tree_key != tree_a_key))
                .unwrap_or(false)
    })
    .await;
    let raw_locations = sidecar
        .lookup_trees_for_object(&snow_path)
        .expect("raw lookup after GC");
    assert!(raw_locations.iter().all(|loc| loc.tree_key != tree_a_key));
    assert!(raw_locations.iter().any(|loc| loc.tree_key == tree_b_key));
    assert!(!sidecar
        .list_cached_tree_keys()
        .expect("list cached keys")
        .contains(&tree_a_key));

    server.shutdown().await;
}

#[tokio::test]
async fn delayed_generation_one_tree_cache_task_cannot_prune_generation_two_pinned_tree() {
    let (store, snow_path, tree_a_key, tree_b_key) = setup_store_with_unpinned_trees().await;
    let sidecar = SidecarDb::open_in_memory().expect("open empty sidecar");
    let state = AppState::new(
        Arc::clone(&store),
        Some(sidecar.clone()),
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    );
    let tree_cache_lock = state.tree_cache_lock();
    let server = RunningServer::start(state, ServerBindConfig::new("127.0.0.1:0"))
        .await
        .expect("start plaintext server");
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    // Seed stale cache rows for tree A before holding the coordinator lock.
    let tree_a = store.get_tree(&tree_a_key).await.expect("fetch tree a");
    sidecar
        .cache_fs_tree(&tree_a_key, &tree_a)
        .expect("seed stale tree a cache");

    // Hold the coordinator lock so both mutation-triggered background tasks
    // queue behind it and cannot observe an intermediate generation.
    let cache_guard = tree_cache_lock.lock().await;

    // Generation 1: pin tree A under tree_id "main".
    let response = client
        .post(format!("{base}/v1/flake/trees/main"))
        .json(&PinTreeRequest {
            expected_generation: 0,
            tree_key: tree_a_key.clone(),
        })
        .send()
        .await
        .expect("POST gen1 pin tree A");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("gen1 flake JSON");
    assert_eq!(flake.generation, 1);

    // Generation 2: replace "main" with tree B. Tree A is now stale.
    let response = client
        .post(format!("{base}/v1/flake/trees/main"))
        .json(&PinTreeRequest {
            expected_generation: 1,
            tree_key: tree_b_key.clone(),
        })
        .send()
        .await
        .expect("POST gen2 pin tree B");
    assert_eq!(response.status(), StatusCode::OK);
    let flake: SnowFlake = response.json().await.expect("gen2 flake JSON");
    assert_eq!(flake.generation, 2);
    assert_eq!(
        flake
            .pinned_trees
            .get("main")
            .expect("main pinned")
            .tree_key,
        tree_b_key
    );

    // Both background tasks are still queued behind tree_cache_lock.
    assert!(sidecar
        .has_cached_tree(&tree_a_key)
        .expect("tree a still cached before release"));
    assert!(!sidecar
        .has_cached_tree(&tree_b_key)
        .expect("tree b not cached before release"));

    // Release the lock and immediately perform an authoritative lookup.
    drop(cache_guard);
    let response = client
        .get(format!(
            "{base}/v1/sidecar/trees/lookup/{}",
            snow_path.as_str()
        ))
        .send()
        .await
        .expect("GET tree lookup after interleaving");
    assert_eq!(response.status(), StatusCode::OK);
    let locations: Vec<CachedTreeLocation> = response.json().await.expect("locations JSON");
    assert!(
        locations
            .iter()
            .any(|loc| loc.tree_key == tree_b_key && loc.virtual_path == "/other/obj"),
        "lookup must include gen-2 tree B with zero false negatives, got {locations:?}"
    );
    assert!(
        locations.iter().all(|loc| loc.tree_key != tree_a_key),
        "lookup must not include stale tree A, got {locations:?}"
    );
    assert!(sidecar.has_cached_tree(&tree_b_key).expect("has tree b"));
    assert!(!sidecar.has_cached_tree(&tree_a_key).expect("has tree a"));
    let raw_locations = sidecar
        .lookup_trees_for_object(&snow_path)
        .expect("raw lookup");
    assert!(raw_locations.iter().all(|loc| loc.tree_key != tree_a_key));
    assert!(raw_locations.iter().any(|loc| loc.tree_key == tree_b_key));

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_best_effort_sidecar_task_does_not_write_after_wakeup() {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory),
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));
    let sidecar = SidecarDb::open_in_memory().expect("open in-memory sidecar");
    let shared_sidecar = Arc::new(tokio::sync::Mutex::new(sidecar.clone()));
    let state = AppState::new(
        Arc::clone(&store),
        None,
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    )
    .with_shared_sidecar(Arc::clone(&shared_sidecar))
    .with_sidecar_best_effort_timeout(Duration::from_millis(50));
    let server = RunningServer::start(state, ServerBindConfig::new("127.0.0.1:0"))
        .await
        .expect("start plaintext server");
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", server.http_addr);

    let guard = shared_sidecar.lock().await;
    let manifest = test_empty_manifest("timed-out-sidecar");
    let snow_path = manifest.snow_path().expect("snow path");
    let response = client
        .post(format!("{base}/v1/objects"))
        .json(&manifest)
        .send()
        .await
        .expect("POST /v1/objects");
    assert_eq!(response.status(), StatusCode::CREATED);

    tokio::time::sleep(Duration::from_millis(150)).await;
    drop(guard);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let committed = sidecar
        .list_committed_objects()
        .expect("list committed objects");
    assert!(
        committed.iter().all(|record| record.snow_path != snow_path),
        "timed-out best-effort task must not write stale record after lock release: {committed:?}"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn missing_active_flake_fails_closed_with_http_500_with_and_without_history() {
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let explicit_tree_key = TreeKey::new(
        sha256_bytes(b"missing-active-flake-tree"),
        TreeCompression::None,
    );

    for delete_history in [false, true] {
        let env = start_env().await;
        let base = format!("http://{}", env.server.http_addr);

        let payload = b"missing flake api payload".to_vec();
        let blob = post_test_blob(&client, &base, &payload).await;
        let manifest = test_file_manifest(
            "missing-flake",
            "file.bin",
            &blob.blob_key,
            payload.len() as u64,
        );
        let snow_path = manifest.snow_path().expect("snow path");
        let response = client
            .post(format!("{base}/v1/objects"))
            .json(&manifest)
            .send()
            .await
            .expect("POST object");
        assert_eq!(response.status(), StatusCode::CREATED);

        let response = client
            .post(format!("{base}/v1/flake/pins"))
            .json(&serde_json::json!({
                "expected_generation": 0,
                "snow_path": snow_path.as_str()
            }))
            .send()
            .await
            .expect("pin object");
        assert_eq!(response.status(), StatusCode::OK);

        let history: Vec<String> = env
            .memory
            .keys()
            .into_iter()
            .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
            .collect();
        assert!(!history.is_empty(), "pin must write flake history");
        env.memory
            .delete_object(ACTIVE_FLAKE_KEY)
            .await
            .expect("delete active flake");
        if delete_history {
            for key in &history {
                env.memory
                    .delete_object(key)
                    .await
                    .expect("delete flake history");
            }
            assert!(env
                .memory
                .keys()
                .iter()
                .all(|key| !key.starts_with(FLAKE_HISTORY_PREFIX)));
        }

        let get_paths = [
            format!("{base}/v1/flake"),
            format!("{base}/v1/flake/history"),
            format!("{base}/v1/objects/{}/referrers", snow_path.as_str()),
            format!("{base}/v1/sidecar/todo"),
            format!("{base}/v1/sidecar/trees/lookup/{}", snow_path.as_str()),
        ];
        for path in get_paths {
            let response = client
                .get(&path)
                .send()
                .await
                .expect("GET read path with missing flake");
            assert_missing_active_flake(
                response,
                &format!("GET {path} (delete_history={delete_history})"),
            )
            .await;
        }

        let response = client
            .post(format!("{base}/v1/sidecar/trees/cache"))
            .send()
            .await
            .expect("POST cache all with missing flake");
        assert_missing_active_flake(
            response,
            &format!("POST /v1/sidecar/trees/cache empty body (delete_history={delete_history})"),
        )
        .await;

        let response = client
            .post(format!("{base}/v1/sidecar/trees/cache"))
            .json(&CacheTreesRequest {
                tree_key: Some(explicit_tree_key.clone()),
            })
            .send()
            .await
            .expect("POST cache explicit with missing flake");
        assert_missing_active_flake(
            response,
            &format!("POST /v1/sidecar/trees/cache explicit (delete_history={delete_history})"),
        )
        .await;

        env.server.shutdown().await;
    }
}

async fn assert_missing_active_flake(response: reqwest::Response, context: &str) {
    assert_eq!(
        response.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "{context}"
    );
    let error: ErrorResponse = response
        .json()
        .await
        .expect("missing active flake error JSON");
    assert_eq!(
        error.error.code, "missing_active_flake",
        "{context}: {error:?}"
    );
}

async fn post_test_blob(client: &reqwest::Client, base: &str, payload: &[u8]) -> BlobUploadResult {
    let response = client
        .post(format!("{base}/v1/blobs"))
        .body(payload.to_vec())
        .send()
        .await
        .expect("POST /v1/blobs");
    assert_eq!(response.status(), StatusCode::CREATED);
    response.json().await.expect("blob upload JSON")
}

fn test_file_manifest(name: &str, file_name: &str, blob: &BlobKey, size: u64) -> Manifest {
    Manifest {
        schema_version: SCHEMA_VERSION,
        name: name.to_string(),
        contents: BTreeMap::from([(
            file_name.to_string(),
            ContentEntry::File {
                blob: blob.clone(),
                size,
                metadata: metadata(0o644),
            },
        )]),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    }
}

fn test_empty_manifest(name: &str) -> Manifest {
    Manifest {
        schema_version: SCHEMA_VERSION,
        name: name.to_string(),
        contents: BTreeMap::new(),
        references: BTreeMap::new(),
        metadata: metadata(0o755),
    }
}

#[tokio::test]
async fn tree_raw_format_returns_verified_persisted_bytes() {
    let env = start_env().await;
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    for compression in ["none", "zstd"] {
        let response = client
            .post(format!("{base}/v1/trees"))
            .json(&serde_json::json!({
                "tree_id": format!("raw-tree-{compression}"),
                "name": format!("raw-tree-{compression}"),
                "parent_id": null,
                "compression": compression,
                "entries": {}
            }))
            .send()
            .await
            .expect("POST tree");
        assert_eq!(response.status(), StatusCode::CREATED);
        let put: TreePutResult = response.json().await.expect("tree put JSON");
        let tree_key = put.tree_key.clone();
        assert_eq!(
            tree_key.compression().to_string(),
            compression,
            "tree compression mismatch"
        );

        // Raw export via path wildcard route.
        let response = client
            .get(format!("{base}/v1/trees/{}?format=raw", tree_key.as_str()))
            .send()
            .await
            .expect("GET tree raw by path");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .expect("content-type")
                .to_str()
                .expect("content-type ASCII"),
            "application/octet-stream"
        );
        assert_eq!(
            response
                .headers()
                .get("x-snowstor-digest")
                .expect("digest header")
                .to_str()
                .expect("digest header ASCII"),
            format!("sha256-{}", tree_key.digest())
        );
        let raw_bytes = response.bytes().await.expect("raw tree bytes");
        assert_eq!(
            sha256_bytes(&raw_bytes).as_str(),
            tree_key.digest().as_str()
        );
        let decoded =
            FsTree::from_verified_bytes(&raw_bytes, &tree_key).expect("verified tree bytes");
        assert_eq!(decoded.header.compression, tree_key.compression());
        assert!(decoded.entries.is_empty());
        let expected_bytes = raw_bytes.clone();

        // Raw export via query route.
        let response = client
            .get(format!("{base}/v1/trees"))
            .query(&[("tree_key", tree_key.as_str()), ("format", "raw")])
            .send()
            .await
            .expect("GET tree raw by query");
        assert_eq!(response.status(), StatusCode::OK);
        let query_bytes = response.bytes().await.expect("raw tree bytes via query");
        assert_eq!(query_bytes, expected_bytes);

        // Default and explicit json remain backwards compatible.
        let response = client
            .get(format!("{base}/v1/trees/{}", tree_key.as_str()))
            .send()
            .await
            .expect("GET tree default JSON");
        assert_eq!(response.status(), StatusCode::OK);
        let tree_json: FsTree = response.json().await.expect("tree JSON");
        assert_eq!(tree_json, decoded);

        let response = client
            .get(format!("{base}/v1/trees/{}?format=json", tree_key.as_str()))
            .send()
            .await
            .expect("GET tree explicit JSON");
        assert_eq!(response.status(), StatusCode::OK);

        // Unknown format is rejected with 400 Bad Request.
        let response = client
            .get(format!("{base}/v1/trees/{}?format=xml", tree_key.as_str()))
            .send()
            .await
            .expect("GET tree unknown format");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error: ErrorResponse = response.json().await.expect("error JSON");
        assert_eq!(error.error.code, "bad_request");
    }

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_sidecar_does_not_fail_committed_object_or_derive() {
    let memory = MemoryObjectStore::new();
    let store = Arc::new(SnowStore::new(
        Arc::new(memory.clone()),
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));
    let sidecar = SidecarDb::open_in_memory().expect("open in-memory sidecar");
    let shared_sidecar = Arc::new(tokio::sync::Mutex::new(sidecar));
    let state = AppState::new(
        Arc::clone(&store),
        None,
        "127.0.0.1:0".parse().expect("placeholder addr"),
        None,
        None,
    )
    .with_shared_sidecar(Arc::clone(&shared_sidecar))
    .with_limits(DEFAULT_MAX_JSON_BODY_BYTES, DEFAULT_MAX_BLOB_BYTES, 1)
    .with_sidecar_best_effort_timeout(Duration::from_secs(5));
    assert!(
        state.request_timeout_secs == 1
            && state.sidecar_best_effort_timeout > Duration::from_secs(state.request_timeout_secs),
        "test requires request timeout (1s) shorter than sidecar best-effort timeout (5s)"
    );
    let server = RunningServer::start(
        state,
        ServerBindConfig {
            http_bind: "127.0.0.1:0".to_string(),
            tls_bind: Some("127.0.0.1:0".to_string()),
            tls_cert_path: None,
            tls_key_path: None,
            enable_h3: true,
        },
    )
    .await
    .expect("start multi-protocol server");
    let env = TestEnv {
        memory,
        store: Arc::clone(&store),
        sidecar: None,
        server,
    };
    let client = reqwest::Client::builder()
        .http1_only()
        .build()
        .expect("HTTP/1.1 client");
    let base = format!("http://{}", env.server.http_addr);

    // Hold the sidecar lock for the entire test so all sidecar work stalls.
    let _sidecar_guard = shared_sidecar.lock().await;

    // --- HTTP/1.1: POST /v1/objects and derive finish before the 1s timeout --
    let v1_payload = b"stalled sidecar http1 v1 payload".to_vec();
    let v1_blob = post_test_blob(&client, &base, &v1_payload).await;
    let v1_manifest = test_file_manifest(
        "stalled-http1-v1",
        "stalled.txt",
        &v1_blob.blob_key,
        v1_payload.len() as u64,
    );
    let v1_path = v1_manifest.snow_path().expect("v1 snow path");
    let started = std::time::Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        client
            .post(format!("{base}/v1/objects"))
            .json(&v1_manifest)
            .send(),
    )
    .await
    .expect("HTTP/1.1 POST /v1/objects must not hang on a stalled sidecar")
    .expect("HTTP/1.1 POST /v1/objects transport");
    let elapsed = started.elapsed();
    assert_ne!(
        response.status(),
        StatusCode::REQUEST_TIMEOUT,
        "stalled sidecar must never turn HTTP/1.1 POST /v1/objects into HTTP 408"
    );
    assert_eq!(response.status(), StatusCode::CREATED);
    assert!(
        elapsed < Duration::from_secs(1),
        "HTTP/1.1 POST /v1/objects took {elapsed:?}, not well before the 1s request timeout"
    );
    let put: ManifestPutResult = response.json().await.expect("HTTP/1.1 put JSON");
    assert_eq!(put.snow_path, v1_path);
    assert_eq!(
        store
            .get_manifest(&v1_path)
            .await
            .expect("manifest committed to S3"),
        v1_manifest
    );

    // Pin the object so it is an active derive root.
    let response = client
        .post(format!("{base}/v1/flake/pins"))
        .json(&serde_json::json!({
            "expected_generation": 0,
            "snow_path": v1_path.as_str()
        }))
        .send()
        .await
        .expect("HTTP/1.1 POST pin object");
    assert_eq!(response.status(), StatusCode::OK);

    let v2_payload = b"stalled sidecar http1 v2 payload".to_vec();
    let v2_blob = post_test_blob(&client, &base, &v2_payload).await;
    let v2_manifest = test_file_manifest(
        "stalled-http1-v2",
        "stalled.txt",
        &v2_blob.blob_key,
        v2_payload.len() as u64,
    );
    let v2_path = v2_manifest.snow_path().expect("v2 snow path");
    let started = std::time::Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        client
            .post(format!("{base}/v1/objects/{}/derive", v1_path.as_str()))
            .json(&DeriveObjectRequest {
                manifest: v2_manifest.clone(),
                expected_generation: 1,
                tree_ids: None,
            })
            .send(),
    )
    .await
    .expect("HTTP/1.1 POST derive must not hang on a stalled sidecar")
    .expect("HTTP/1.1 POST derive transport");
    let elapsed = started.elapsed();
    assert_ne!(
        response.status(),
        StatusCode::REQUEST_TIMEOUT,
        "stalled sidecar must never turn HTTP/1.1 POST derive into HTTP 408"
    );
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        elapsed < Duration::from_secs(1),
        "HTTP/1.1 POST derive took {elapsed:?}, not well before the 1s request timeout"
    );
    let cascade: CascadeUpdateResult = response.json().await.expect("HTTP/1.1 cascade JSON");
    assert_eq!(cascade.old_path, v1_path);
    assert_eq!(cascade.new_path, v2_path);
    assert_eq!(cascade.flake.generation, 2);
    assert_eq!(
        store
            .get_manifest(&v2_path)
            .await
            .expect("derived manifest committed to S3"),
        v2_manifest
    );

    // --- HTTP/3: same stalled-sidecar flow over QUIC ------------------------
    let (endpoint, driver_task, mut send_request, authority) = connect_h3(&env).await;
    let v3_manifest = test_empty_manifest("stalled-http3-v1");
    let v3_path = v3_manifest.snow_path().expect("v3 snow path");
    let body = serde_json::to_vec(&v3_manifest).expect("serialize v3 manifest");
    let started = std::time::Instant::now();
    let (status, _, response_body) = h3_request(
        &mut send_request,
        Method::POST,
        format!("{authority}/v1/objects"),
        Bytes::from(body),
    )
    .await;
    let elapsed = started.elapsed();
    assert_ne!(
        status,
        StatusCode::REQUEST_TIMEOUT,
        "stalled sidecar must never turn HTTP/3 POST /v1/objects into HTTP 408"
    );
    assert_eq!(status, StatusCode::CREATED);
    assert!(
        elapsed < Duration::from_secs(1),
        "HTTP/3 POST /v1/objects took {elapsed:?}, not well before the 1s request timeout"
    );
    let put: ManifestPutResult = serde_json::from_slice(&response_body).expect("HTTP/3 put JSON");
    assert_eq!(put.snow_path, v3_path);
    assert_eq!(
        store
            .get_manifest(&v3_path)
            .await
            .expect("manifest committed to S3"),
        v3_manifest
    );

    let pin_body = serde_json::to_vec(&serde_json::json!({
        "expected_generation": 2,
        "snow_path": v3_path.as_str()
    }))
    .expect("serialize pin request");
    let (status, _, _) = h3_request(
        &mut send_request,
        Method::POST,
        format!("{authority}/v1/flake/pins"),
        Bytes::from(pin_body),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let v4_manifest = test_empty_manifest("stalled-http3-v2");
    let v4_path = v4_manifest.snow_path().expect("v4 snow path");
    let derive_body = serde_json::to_vec(&DeriveObjectRequest {
        manifest: v4_manifest.clone(),
        expected_generation: 3,
        tree_ids: None,
    })
    .expect("serialize derive request");
    let started = std::time::Instant::now();
    let (status, _, response_body) = h3_request(
        &mut send_request,
        Method::POST,
        format!("{authority}/v1/objects/{}/derive", v3_path.as_str()),
        Bytes::from(derive_body),
    )
    .await;
    let elapsed = started.elapsed();
    assert_ne!(
        status,
        StatusCode::REQUEST_TIMEOUT,
        "stalled sidecar must never turn HTTP/3 POST derive into HTTP 408"
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        elapsed < Duration::from_secs(1),
        "HTTP/3 POST derive took {elapsed:?}, not well before the 1s request timeout"
    );
    let cascade: CascadeUpdateResult =
        serde_json::from_slice(&response_body).expect("HTTP/3 cascade JSON");
    assert_eq!(cascade.old_path, v3_path);
    assert_eq!(cascade.new_path, v4_path);
    assert_eq!(cascade.flake.generation, 4);
    assert_eq!(
        store
            .get_manifest(&v4_path)
            .await
            .expect("derived manifest committed to S3"),
        v4_manifest
    );
    let (flake, _etag) = store.get_flake().await.expect("committed flake");
    assert_eq!(flake.generation, 4);

    drop(send_request);
    driver_task.abort();
    endpoint.close(quinn::VarInt::from_u32(0), b"done");
    env.server.shutdown().await;
}

#[tokio::test]
async fn put_blob_corrupted_existing_object_returns_500_not_400() {
    let env = start_env().await;
    let client = reqwest::Client::new();
    let base = format!("http://{}", env.server.http_addr);

    let payload = b"valid payload for dedup integrity test".to_vec();
    let blob_key = BlobKey::from_bytes(&payload);

    let first = client
        .put(format!("{base}/v1/blobs/{}", blob_key.as_str()))
        .body(payload.clone())
        .send()
        .await
        .expect("initial PUT blob");
    assert_eq!(first.status(), StatusCode::CREATED);

    // Corrupt persisted blob bytes on the backend.
    env.memory
        .corrupt_raw_bytes(blob_key.s3_key(), b"corrupted persisted bytes")
        .expect("corrupt stored blob");

    // Valid incoming upload against corrupted backend object must return 500 integrity_mismatch.
    let dedup = client
        .put(format!("{base}/v1/blobs/{}", blob_key.as_str()))
        .body(payload)
        .send()
        .await
        .expect("dedup PUT against corrupted stored blob");
    assert_eq!(dedup.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let err: ErrorResponse = dedup.json().await.expect("error JSON");
    assert_eq!(err.error.code, "integrity_mismatch");

    env.server.shutdown().await;
}
