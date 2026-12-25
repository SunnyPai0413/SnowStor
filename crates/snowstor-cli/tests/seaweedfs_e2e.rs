//! Real SeaweedFS end-to-end tests for the SnowStor CLI/client stack.
//!
//! Each test starts an isolated temporary `weed server` process from the Nix
//! devShell, allocates fresh loopback ports, uses a unique S3 bucket, and
//! cleans up the process and temporary data directory through RAII.

use std::collections::BTreeMap;
use std::ffi::CString;
use std::fs;
use std::net::TcpListener;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use serde::de::DeserializeOwned;
use snowstor_api::dto::*;
use snowstor_api::{AppState, RunningServer, ServerBindConfig};
use snowstor_cli::client::{ClientConfig, ClientError, ProtocolMode, ResponseMeta, SnowClient};
use snowstor_cli::fs_ops::{
    derive_path, export_object, export_tree, import_path, DeriveOptions, ExportReport, FsError,
    ImportOptions, ImportResult, TreeExportReport,
};
use snowstor_core::{
    BlobKey, ConditionalWriteMode, ContentEntry, CoreError, FlakeConfig, GcConfig, Manifest,
    NodeMetadata, S3Config, SnowFlake, SnowPath, TreeCompression, SCHEMA_VERSION,
};
use snowstor_sidecar::SidecarDb;
use snowstor_storage::{ObjectStore, PutCondition, PutObjectRequest, S3ObjectStore, SnowStore};
use tempfile::TempDir;
use tokio::process::Command as TokioCommand;

const WEED_PORTS: usize = 8;

/// Serializes SeaweedFS startup so concurrent E2E tests never race ephemeral
/// port selection between dropping probe listeners and `weed server` binding.
static SEAWEED_START_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// RAII harness managing a real temporary SeaweedFS `weed server` process.
struct SeaweedFsHarness {
    child: Child,
    _dir: TempDir,
    endpoint: String,
    version: String,
}

impl SeaweedFsHarness {
    async fn start() -> Self {
        Self::start_with_auth(None).await
    }

    async fn start_authenticated(access_key: &str, secret_key: &str) -> Self {
        Self::start_with_auth(Some((access_key, secret_key))).await
    }

    async fn start_with_auth(auth: Option<(&str, &str)>) -> Self {
        let _start_guard = SEAWEED_START_LOCK.lock().await;
        let version = weed_version();
        println!("weed version:\n{version}");

        let listeners: Vec<TcpListener> = (0..WEED_PORTS)
            .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback port"))
            .collect();
        let port_vec: Vec<u16> = listeners
            .iter()
            .map(|listener| listener.local_addr().expect("listener local addr").port())
            .collect();
        drop(listeners);
        let ports: [u16; WEED_PORTS] = port_vec.try_into().expect("expected eight ephemeral ports");

        let dir = tempfile::tempdir().expect("create SeaweedFS temp dir");
        let log_path = dir.path().join("weed.log");
        let log_file = fs::File::create(&log_path).expect("create weed log file");

        let mut command = StdCommand::new("weed");
        command
            .arg("server")
            .arg("-ip=127.0.0.1")
            .arg("-ip.bind=127.0.0.1")
            .arg(format!("-dir={}", dir.path().display()))
            .arg(format!("-master.port={}", ports[0]))
            .arg(format!("-master.port.grpc={}", ports[1]))
            .arg(format!("-volume.port={}", ports[2]))
            .arg(format!("-volume.port.grpc={}", ports[3]))
            .arg("-volume.max=5")
            .arg("-filer=true")
            .arg(format!("-filer.port={}", ports[4]))
            .arg(format!("-filer.port.grpc={}", ports[5]))
            .arg("-s3=true")
            .arg(format!("-s3.port={}", ports[6]))
            .arg(format!("-s3.port.grpc={}", ports[7]))
            .arg("-s3.port.iceberg=0")
            .arg("-s3.port.lance=0");
        match auth {
            Some((access_key, secret_key)) => {
                let config_path = dir.path().join("s3_auth.json");
                let config = serde_json::json!({
                    "identities": [
                        {
                            "name": "snowstor-e2e-admin",
                            "credentials": [
                                {
                                    "accessKey": access_key,
                                    "secretKey": secret_key
                                }
                            ],
                            "actions": ["Admin", "Read", "List", "Tagging", "Write"]
                        }
                    ]
                });
                fs::write(
                    &config_path,
                    serde_json::to_vec_pretty(&config).expect("serialize S3 auth config"),
                )
                .expect("write S3 auth config");
                command
                    .arg(format!("-s3.config={}", config_path.display()))
                    .arg("-s3.iam=true");
            }
            None => {
                command.arg("-s3.iam=false");
            }
        }
        let child = command
            .stdout(Stdio::from(
                log_file.try_clone().expect("clone weed log handle"),
            ))
            .stderr(Stdio::from(log_file))
            .spawn()
            .expect("spawn weed server (is SeaweedFS in PATH?)");

        let endpoint = format!("http://127.0.0.1:{}", ports[6]);
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .expect("build SeaweedFS readiness client");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut child = child;
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                panic!(
                    "weed server exited early with {status}:\n{}",
                    read_log(&log_path)
                );
            }
            if client.get(&endpoint).send().await.is_ok() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "timed out waiting for SeaweedFS S3 endpoint {endpoint}:\n{}",
                    read_log(&log_path)
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        // Give the filer/volume components a brief moment to finish wiring up
        // after the S3 listener accepts its first connection.
        tokio::time::sleep(Duration::from_millis(250)).await;

        Self {
            child,
            _dir: dir,
            endpoint,
            version,
        }
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn version(&self) -> &str {
        &self.version
    }
}

impl Drop for SeaweedFsHarness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_log(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn weed_version() -> String {
    let output = StdCommand::new("weed")
        .arg("version")
        .output()
        .expect("run `weed version` (SeaweedFS must be available in PATH)");
    assert!(
        output.status.success(),
        "`weed version` failed with status {:?}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if stderr.is_empty() {
        stdout
    } else if stdout.is_empty() {
        stderr
    } else {
        format!("{stdout}\n{stderr}")
    }
}

fn unique_bucket(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let counter = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time after Unix epoch")
        .as_nanos();
    format!("snowstor-{prefix}-{}-{nanos}-{counter}", std::process::id())
}

async fn setup_store(
    harness: &SeaweedFsHarness,
    bucket: &str,
    history_retention: usize,
) -> (S3ObjectStore, Arc<SnowStore>) {
    let s3_config = S3Config {
        endpoint: harness.endpoint().to_string(),
        bucket: bucket.to_string(),
        conditional_writes: ConditionalWriteMode::Auto,
        ..S3Config::default()
    };
    let s3 = S3ObjectStore::from_config(&s3_config).expect("build S3 object store");
    s3.ensure_bucket().await.expect("ensure S3 bucket");
    let backend: Arc<dyn ObjectStore> = Arc::new(s3.clone());
    let store = Arc::new(SnowStore::new(
        backend,
        GcConfig::default(),
        FlakeConfig { history_retention },
        ConditionalWriteMode::Auto,
    ));
    (s3, store)
}

struct ServerEnv {
    server: RunningServer,
    cert_pem: Option<String>,
}

async fn start_server(
    store: Arc<SnowStore>,
    sidecar: Option<SidecarDb>,
    enable_tls_h3: bool,
) -> ServerEnv {
    let state = AppState::new(
        store,
        sidecar,
        "127.0.0.1:0".parse().expect("placeholder socket address"),
        None,
        None,
    );
    let config = if enable_tls_h3 {
        ServerBindConfig {
            http_bind: "127.0.0.1:0".to_string(),
            tls_bind: Some("127.0.0.1:0".to_string()),
            tls_cert_path: None,
            tls_key_path: None,
            enable_h3: true,
        }
    } else {
        ServerBindConfig::new("127.0.0.1:0")
    };
    let server = RunningServer::start(state, config)
        .await
        .expect("start SnowStor multi-protocol server");
    let cert_pem = server.tls_cert_pem.clone();
    ServerEnv { server, cert_pem }
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_string()).collect()
}

async fn run_snow(args: &[String]) -> Output {
    TokioCommand::new(env!("CARGO_BIN_EXE_snow"))
        .args(args)
        .output()
        .await
        .expect("execute compiled snow binary")
}

async fn snow_json<T: DeserializeOwned>(args: &[String], context: &str) -> T {
    let output = run_snow(args).await;
    assert!(
        output.status.success(),
        "{context} failed with status {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap_or_else(|err| {
        panic!(
            "{context} returned invalid JSON: {err}\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

async fn exercise_protocol(
    client: &SnowClient,
    expected_version: &str,
    payload: &[u8],
) -> ResponseMeta {
    let (health, meta) = client
        .health_with_meta()
        .await
        .unwrap_or_else(|err| panic!("health request failed: {err}"));
    assert_eq!(meta.status, 200);
    assert_eq!(
        meta.version,
        expected_version,
        "unexpected negotiated protocol for payload {:?}",
        String::from_utf8_lossy(payload)
    );
    assert_eq!(health.status, "ok");

    let blob_key = BlobKey::from_bytes(payload);
    let put = client
        .put_blob(&blob_key, Bytes::copy_from_slice(payload))
        .await
        .unwrap_or_else(|err| panic!("PUT blob failed: {err}"));
    assert_eq!(put.blob_key, blob_key);
    assert_eq!(put.size, payload.len() as u64);
    let downloaded = client
        .get_blob(&blob_key)
        .await
        .unwrap_or_else(|err| panic!("GET blob failed: {err}"));
    assert_eq!(downloaded.as_ref(), payload);
    meta
}

fn set_times(path: &Path, mtime_ns: i64, atime_ns: i64) -> std::io::Result<()> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in path"))?;
    let times = [ns_to_timespec(atime_ns), ns_to_timespec(mtime_ns)];
    let rc = unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0) };
    if rc != 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn ns_to_timespec(nanoseconds: i64) -> libc::timespec {
    let seconds = nanoseconds.div_euclid(1_000_000_000);
    let remainder = nanoseconds.rem_euclid(1_000_000_000);
    libc::timespec {
        tv_sec: seconds as libc::time_t,
        tv_nsec: remainder as libc::c_long,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_protocols_and_seaweedfs_capabilities() {
    let harness = SeaweedFsHarness::start().await;
    println!("weed version output:\n{}", harness.version());

    let bucket = unique_bucket("protocols");
    let s3_config = S3Config {
        endpoint: harness.endpoint().to_string(),
        bucket,
        conditional_writes: ConditionalWriteMode::Auto,
        ..S3Config::default()
    };
    let s3 = S3ObjectStore::from_config(&s3_config).expect("build S3 store");
    s3.ensure_bucket()
        .await
        .expect("ensure bucket on SeaweedFS");
    let capabilities = s3
        .capabilities()
        .await
        .expect("probe SeaweedFS S3 capabilities");
    println!("probed S3Capabilities:\n{capabilities:#?}");
    assert!(
        capabilities.probed_at.timestamp() != 0,
        "capabilities probed_at should be populated"
    );

    let backend: Arc<dyn ObjectStore> = Arc::new(s3.clone());
    let store = Arc::new(SnowStore::new(
        backend,
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));

    // `.uploads/` staging write and cleanup.
    let staging_key = store
        .stage_upload(b"temporary staging payload")
        .await
        .expect("stage upload");
    assert!(
        staging_key.starts_with(".uploads/"),
        "unexpected staging key {staging_key}"
    );
    assert!(
        store
            .store
            .head_object(&staging_key)
            .await
            .expect("head staging object")
            .is_some(),
        "staging object should exist after stage_upload"
    );
    store
        .cleanup_staging(&staging_key)
        .await
        .expect("cleanup staging object");
    assert!(
        store
            .store
            .head_object(&staging_key)
            .await
            .expect("head staging object after cleanup")
            .is_none(),
        "staging object should be removed after cleanup_staging"
    );

    let sidecar = SidecarDb::open_in_memory().expect("open in-memory sidecar");
    let env = start_server(Arc::clone(&store), Some(sidecar), true).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let tls_addr = env.server.tls_addr.expect("TLS listener address");
    let h3_addr = env.server.h3_addr.expect("HTTP/3 UDP address");
    let tls_endpoint = format!("https://127.0.0.1:{}", tls_addr.port());
    let cert_pem = env.cert_pem.clone().expect("ephemeral TLS certificate PEM");

    // HTTP/1.1 plaintext.
    let http1 = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");
    exercise_protocol(&http1, "HTTP/1.1", b"http1 blob payload").await;

    // HTTP/2 h2c plaintext.
    let h2c =
        SnowClient::new(ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::H2c))
            .expect("build h2c client");
    exercise_protocol(&h2c, "HTTP/2", b"h2c blob payload").await;

    // HTTP/2 over TLS ALPN with custom CA and Alt-Svc advertisement.
    let h2 = SnowClient::new(
        ClientConfig::new(tls_endpoint.clone())
            .with_protocol(ProtocolMode::H2)
            .with_ca_cert_pem(cert_pem.as_bytes().to_vec()),
    )
    .expect("build TLS HTTP/2 client");
    let h2_meta = exercise_protocol(&h2, "HTTP/2", b"h2 tls blob payload").await;
    let alt_svc = h2_meta
        .alt_svc
        .clone()
        .expect("Alt-Svc header on TLS HTTP/2 response");
    let expected_alt_svc = format!("h3=\":{}\"", h3_addr.port());
    assert!(
        alt_svc.contains(&expected_alt_svc),
        "Alt-Svc header {alt_svc:?} should advertise {expected_alt_svc:?}"
    );
    assert!(
        alt_svc.contains("ma=86400"),
        "Alt-Svc header {alt_svc:?} should contain ma=86400"
    );

    // Real HTTP/3 over QUIC UDP with custom CA verification.
    let h3 = SnowClient::new(
        ClientConfig::new(tls_endpoint.clone())
            .with_protocol(ProtocolMode::H3)
            .with_ca_cert_pem(cert_pem.as_bytes().to_vec()),
    )
    .expect("build HTTP/3 client");
    let h3_meta = exercise_protocol(&h3, "HTTP/3", b"http3 quic blob payload").await;
    if let Some(alt_svc) = h3_meta.alt_svc {
        assert!(
            alt_svc.contains(&expected_alt_svc),
            "HTTP/3 Alt-Svc header {alt_svc:?} should advertise {expected_alt_svc:?}"
        );
    }

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_cli_import_export_dedup_metadata_and_sqlite() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("cli");
    let (_s3, store) = setup_store(&harness, &bucket, 20).await;

    let server_sidecar_dir = tempfile::tempdir().expect("server sidecar temp dir");
    let server_sidecar = SidecarDb::open(server_sidecar_dir.path().join("server.sqlite"))
        .expect("open server sidecar");
    let env = start_server(Arc::clone(&store), Some(server_sidecar), true).await;
    let cert_pem = env.cert_pem.clone().expect("ephemeral TLS certificate PEM");
    let tls_endpoint = format!(
        "https://127.0.0.1:{}",
        env.server.tls_addr.expect("TLS address").port()
    );

    let artifacts = tempfile::tempdir().expect("test artifacts temp dir");
    let ca_path = artifacts.path().join("ca.pem");
    fs::write(&ca_path, cert_pem.as_bytes()).expect("write CA certificate PEM");
    let ca_arg = ca_path.to_string_lossy().into_owned();
    let endpoint_arg = tls_endpoint.clone();

    // Build the rich source directory.
    let source = artifacts.path().join("source");
    fs::create_dir_all(source.join("empty_dir")).expect("create empty_dir");
    let alpha_path = source.join("alpha.txt");
    let alpha_content = b"alpha content shared with dup.txt and hardlink.txt\n".to_vec();
    fs::write(&alpha_path, &alpha_content).expect("write alpha.txt");
    fs::set_permissions(&alpha_path, fs::Permissions::from_mode(0o750))
        .expect("set alpha.txt mode 0o750");
    let alpha_mtime_ns: i64 = 1_700_000_000_123_456_789;
    let alpha_atime_ns: i64 = 1_699_999_999_123_456_789;
    set_times(&alpha_path, alpha_mtime_ns, alpha_atime_ns).expect("set alpha.txt times");
    let xattr_supported = match xattr::set(&alpha_path, "user.snowstor_test", b"xattr-value") {
        Ok(()) => true,
        Err(err)
            if matches!(
                err.raw_os_error(),
                Some(code) if code == libc::EOPNOTSUPP || code == libc::ENOTSUP
            ) =>
        {
            false
        }
        Err(err) => panic!("unexpected error setting user xattr on test source: {err}"),
    };

    let dup_path = source.join("dup.txt");
    fs::write(&dup_path, &alpha_content).expect("write dup.txt");
    let hardlink_path = source.join("hardlink.txt");
    fs::hard_link(&alpha_path, &hardlink_path).expect("create hardlink.txt");
    std::os::unix::fs::symlink("alpha.txt", source.join("link_to_alpha"))
        .expect("create symlink link_to_alpha");

    let local_sqlite = artifacts.path().join("sidecar.sqlite");
    let export_dir = artifacts.path().join("export");

    // Import over HTTP/3 using the compiled `snow` CLI and custom CA cert.
    let import_args = vec![
        "--endpoint".to_string(),
        endpoint_arg.clone(),
        "--protocol".to_string(),
        "h3".to_string(),
        "--ca-cert".to_string(),
        ca_arg.clone(),
        "--json".to_string(),
        "import".to_string(),
        source.to_string_lossy().into_owned(),
        "--name".to_string(),
        "rich-source".to_string(),
        "--tree".to_string(),
        "main".to_string(),
        "--virtual-path".to_string(),
        "/docs/import".to_string(),
        "--compression".to_string(),
        "zstd".to_string(),
        "--sqlite-path".to_string(),
        local_sqlite.to_string_lossy().into_owned(),
    ];
    let import_result: ImportResult = snow_json(&import_args, "snow import over H3").await;
    assert_eq!(import_result.tree_id.as_deref(), Some("main"));
    assert!(import_result.tree_key.is_some());
    assert_eq!(import_result.file_count, 2, "alpha.txt and dup.txt");
    assert_eq!(import_result.hardlink_count, 1);
    assert_eq!(import_result.symlink_count, 1);
    assert_eq!(import_result.directory_count, 1);
    assert_eq!(import_result.total_bytes, (alpha_content.len() * 2) as u64);
    assert_eq!(import_result.uploaded_blobs, 1);
    assert_eq!(import_result.deduplicated_blobs, 1);
    let expected_blob = BlobKey::from_bytes(&alpha_content);
    assert_eq!(
        import_result.manifest.referenced_blobs().len(),
        1,
        "alpha.txt and dup.txt must reference one deduplicated blob"
    );

    // Verify blob deduplication directly in SeaweedFS: exactly one blob object.
    let stored_blobs = store
        .store
        .list_objects("blobs/")
        .await
        .expect("list blobs in SeaweedFS");
    assert_eq!(
        stored_blobs.len(),
        1,
        "expected one deduplicated blob object, found {:?}",
        stored_blobs
            .iter()
            .map(|object| object.key.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(stored_blobs[0].key, expected_blob.s3_key());

    // Verify real local SQLite sidecar pragmas and captured passive cue.
    let local_db = SidecarDb::open(&local_sqlite).expect("reopen local sidecar");
    let pragma = local_db.pragma_status().expect("read SQLite pragmas");
    assert_eq!(pragma.journal_mode, "wal");
    assert_eq!(pragma.synchronous, 2, "synchronous must be FULL (2)");
    let cues = local_db
        .list_passive_cues(&import_result.snow_path)
        .expect("list local passive cues");
    assert_eq!(
        cues.len(),
        1,
        "expected one passive cue for imported object"
    );
    let cue = &cues[0];
    assert!(!cue.source_host.is_empty());
    assert_eq!(
        cue.original_abs_path,
        fs::canonicalize(&source)
            .expect("canonicalize source")
            .to_string_lossy()
    );
    let cue_min = cue.mtime_min_ns.expect("cue mtime_min_ns");
    let cue_max = cue.mtime_max_ns.expect("cue mtime_max_ns");
    assert!(
        cue_min <= alpha_mtime_ns && alpha_mtime_ns <= cue_max,
        "alpha mtime {alpha_mtime_ns} should be within cue range {cue_min}..={cue_max}"
    );
    assert_eq!(cue.total_bytes, import_result.total_bytes);
    let committed = local_db
        .list_committed_objects()
        .expect("list local committed objects");
    assert!(
        committed.iter().any(|record| {
            record.snow_path == import_result.snow_path
                && record.total_bytes == import_result.total_bytes
        }),
        "committed object record should be present in local sidecar"
    );

    // Remote sidecar todo should include the live imported object.
    let todo_args = strings(&[
        "--endpoint",
        &endpoint_arg,
        "--protocol",
        "h2",
        "--ca-cert",
        &ca_arg,
        "--json",
        "sidecar",
        "todo",
    ]);
    let todo: TodoResponse = snow_json(&todo_args, "snow sidecar todo over H2").await;
    assert!(
        todo.todo.contains(&import_result.snow_path),
        "imported snow path should be in sidecar todo: {:?}",
        todo.todo
    );

    // Export over HTTP/2 TLS using the compiled CLI and custom CA cert.
    let export_args = strings(&[
        "--endpoint",
        &endpoint_arg,
        "--protocol",
        "h2",
        "--ca-cert",
        &ca_arg,
        "--json",
        "export",
        import_result.snow_path.as_str(),
        "--output",
        export_dir.to_str().expect("export dir UTF-8"),
    ]);
    let export_report: ExportReport = snow_json(&export_args, "snow export over H2").await;
    assert_eq!(export_report.files_written, 2);
    assert_eq!(export_report.hardlinks_created, 1);
    assert_eq!(export_report.symlinks_created, 1);
    assert!(export_report.directories_created >= 1);
    if xattr_supported {
        assert_eq!(export_report.xattrs_restored, 1);
        assert_eq!(
            xattr::get(export_dir.join("alpha.txt"), "user.snowstor_test")
                .expect("read exported xattr"),
            Some(b"xattr-value".to_vec())
        );
    }
    if unsafe { libc::geteuid() } != 0 {
        assert!(
            !export_report.unprivileged_metadata_skipped.is_empty(),
            "non-root export should report skipped chown metadata"
        );
    }

    let exported_alpha = export_dir.join("alpha.txt");
    assert_eq!(
        fs::read(&exported_alpha).expect("read exported alpha.txt"),
        alpha_content
    );
    let alpha_meta = fs::symlink_metadata(&exported_alpha).expect("stat exported alpha.txt");
    assert_eq!(alpha_meta.mode() & 0o7777, 0o750);
    assert_eq!(alpha_meta.mtime(), alpha_mtime_ns.div_euclid(1_000_000_000));
    assert_eq!(
        alpha_meta.mtime_nsec(),
        alpha_mtime_ns.rem_euclid(1_000_000_000)
    );

    let exported_dup = export_dir.join("dup.txt");
    assert_eq!(
        fs::read(&exported_dup).expect("read exported dup.txt"),
        alpha_content
    );
    let dup_meta = fs::symlink_metadata(&exported_dup).expect("stat exported dup.txt");
    assert_ne!(
        dup_meta.ino(),
        alpha_meta.ino(),
        "dup.txt must be an independent inode, not a hardlink"
    );

    let exported_hardlink = export_dir.join("hardlink.txt");
    assert_eq!(
        fs::read(&exported_hardlink).expect("read exported hardlink.txt"),
        alpha_content
    );
    let hardlink_meta =
        fs::symlink_metadata(&exported_hardlink).expect("stat exported hardlink.txt");
    assert_eq!(
        hardlink_meta.ino(),
        alpha_meta.ino(),
        "hardlink.txt must share an inode with alpha.txt"
    );

    let exported_symlink = export_dir.join("link_to_alpha");
    let symlink_meta = fs::symlink_metadata(&exported_symlink).expect("lstat exported symlink");
    assert!(symlink_meta.file_type().is_symlink());
    assert_eq!(
        fs::read_link(&exported_symlink).expect("read exported symlink target"),
        PathBuf::from("alpha.txt")
    );

    let exported_empty_dir = export_dir.join("empty_dir");
    let empty_meta = fs::symlink_metadata(&exported_empty_dir).expect("stat exported empty_dir");
    assert!(empty_meta.is_dir());
    assert_eq!(
        fs::read_dir(&exported_empty_dir)
            .expect("read exported empty_dir")
            .count(),
        0
    );

    // Export again over HTTP/3 to exercise streaming QUIC blob downloads.
    let export_dir_h3 = artifacts.path().join("export_h3");
    let export_args_h3 = strings(&[
        "--endpoint",
        &endpoint_arg,
        "--protocol",
        "h3",
        "--ca-cert",
        &ca_arg,
        "--json",
        "export",
        import_result.snow_path.as_str(),
        "--output",
        export_dir_h3.to_str().expect("export dir UTF-8"),
    ]);
    let export_report_h3: ExportReport = snow_json(&export_args_h3, "snow export over H3").await;
    assert_eq!(export_report_h3.files_written, 2);
    assert_eq!(
        fs::read(export_dir_h3.join("alpha.txt")).expect("read H3 exported alpha.txt"),
        alpha_content
    );

    // Verify `/v1/scrub` passes via `snow verify`.
    let verify_args = strings(&[
        "--endpoint",
        &endpoint_arg,
        "--protocol",
        "h3",
        "--ca-cert",
        &ca_arg,
        "--json",
        "verify",
    ]);
    let scrub: ScrubReport = snow_json(&verify_args, "snow verify over H3").await;
    assert!(scrub.ok, "scrub should pass: {scrub:?}");
    assert!(scrub.corrupted.is_empty());
    assert!(scrub.checked_blobs >= 1);

    // Negative security test: export_object rejects a crafted manifest with a
    // `../escape` path traversal served by a minimal fake HTTP/1.1 endpoint.
    let mut crafted_contents = BTreeMap::new();
    crafted_contents.insert(
        "../escape".to_string(),
        ContentEntry::Dir {
            metadata: NodeMetadata {
                mode: 0o755,
                ..NodeMetadata::default()
            },
        },
    );
    let crafted_manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "escape-test".to_string(),
        contents: crafted_contents,
        references: BTreeMap::new(),
        metadata: NodeMetadata {
            mode: 0o755,
            ..NodeMetadata::default()
        },
    };
    let crafted_digest = crafted_manifest.digest().expect("crafted manifest digest");
    let crafted_snow_path =
        SnowPath::new(crafted_digest, &crafted_manifest.name).expect("crafted snow path");
    let crafted_body = serde_json::to_vec(&crafted_manifest).expect("serialize crafted manifest");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake manifest server");
    let fake_addr = listener.local_addr().expect("fake server local addr");
    let fake_task = tokio::spawn(async move {
        if let Ok((mut stream, _peer)) = listener.accept().await {
            let mut request_buffer = [0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request_buffer).await;
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                crafted_body.len()
            );
            let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, header.as_bytes()).await;
            let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, &crafted_body).await;
            let _ = tokio::io::AsyncWriteExt::flush(&mut stream).await;
        }
    });
    let fake_client = SnowClient::new(
        ClientConfig::new(format!("http://{fake_addr}")).with_protocol(ProtocolMode::Http1),
    )
    .expect("build fake-server HTTP/1.1 client");
    let escape_dir = artifacts.path().join("escape_out");
    let escape_err = export_object(&fake_client, &crafted_snow_path, &escape_dir)
        .await
        .expect_err("crafted traversal manifest must be rejected");
    assert!(
        matches!(
            escape_err,
            FsError::Core(CoreError::InvalidRelativePath) | FsError::UnsafePath(_)
        ),
        "unexpected traversal rejection error: {escape_err:?}"
    );
    assert!(
        !artifacts.path().join("escape").exists(),
        "path traversal must not create files outside the export directory"
    );
    let _ = fake_task.await;

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_flake_history_rollback_gc_and_bitrot_detection() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("flake");
    let (s3, store) = setup_store(&harness, &bucket, 2).await;

    let server_sidecar_dir = tempfile::tempdir().expect("server sidecar temp dir");
    let server_sidecar = SidecarDb::open(server_sidecar_dir.path().join("server.sqlite"))
        .expect("open server sidecar");
    let env = start_server(Arc::clone(&store), Some(server_sidecar), false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    let artifacts = tempfile::tempdir().expect("test artifacts temp dir");
    let content_a = b"object A content: unique alpha bytes for rollback\n".to_vec();
    let content_b = b"object B content: unique beta bytes for generation two\n".to_vec();
    let content_c = b"object C content: unique gamma bytes for active flake\n".to_vec();
    let file_a = artifacts.path().join("a.bin");
    let file_b = artifacts.path().join("b.bin");
    let file_c = artifacts.path().join("c.bin");
    fs::write(&file_a, &content_a).expect("write a.bin");
    fs::write(&file_b, &content_b).expect("write b.bin");
    fs::write(&file_c, &content_c).expect("write c.bin");

    // Gen 1: import object A into tree `main`.
    let import_a_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        file_a.to_str().expect("a.bin path UTF-8"),
        "--name",
        "object-a",
        "--tree",
        "main",
        "--virtual-path",
        "/a",
    ]);
    let import_a: ImportResult = snow_json(&import_a_args, "snow import A into tree main").await;
    let a_snow_path = import_a.snow_path.clone();
    let tree1_key = import_a.tree_key.clone().expect("gen 1 tree key");
    let flake1 = client.get_flake().await.expect("get flake gen 1").flake;
    assert_eq!(flake1.generation, 1);
    assert_eq!(
        flake1
            .pinned_trees
            .get("main")
            .expect("main pinned in gen 1")
            .tree_key,
        tree1_key
    );

    // Gen 2: advance tree `main` to object B at `/b` (A leaves active tree).
    let import_b_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        file_b.to_str().expect("b.bin path UTF-8"),
        "--name",
        "object-b",
    ]);
    let import_b: ImportResult = snow_json(&import_b_args, "snow import B object").await;
    let b_snow_path = import_b.snow_path.clone();
    let tree2_result = client
        .create_tree(&CreateTreeRequest {
            tree_id: "main".to_string(),
            name: "main".to_string(),
            parent_id: Some(tree1_key.as_str().to_string()),
            compression: TreeCompression::None,
            timestamp: None,
            entries: BTreeMap::from([("/b".to_string(), b_snow_path.clone())]),
        })
        .await
        .expect("create gen 2 tree");
    let tree2_key = tree2_result.tree_key.clone();
    let flake2 = client
        .pin_tree("main", 1, &tree2_key)
        .await
        .expect("pin gen 2 tree");
    assert_eq!(flake2.generation, 2);

    // Tree diff between gen 1 and gen 2: A removed, B added.
    let diff = client
        .diff_trees(&tree1_key, &tree2_key)
        .await
        .expect("diff gen 1 and gen 2 trees");
    assert!(
        diff.removed.iter().any(|entry| {
            entry.virtual_path == "/a" && entry.from.as_ref() == Some(&a_snow_path)
        }),
        "expected object A removed at /a, diff={diff:?}"
    );
    assert!(
        diff.added
            .iter()
            .any(|entry| { entry.virtual_path == "/b" && entry.to.as_ref() == Some(&b_snow_path) }),
        "expected object B added at /b, diff={diff:?}"
    );

    let a_manifest_key = a_snow_path.s3_key();
    let a_blob_key = BlobKey::from_bytes(&content_a);
    let a_blob_s3_key = a_blob_key.s3_key();

    // GC with grace=0 while generation 1 is inside N=2 retention: A protected.
    let protected_gc = client
        .gc(false, Some(0))
        .await
        .expect("GC while gen 1 retained");
    assert!(protected_gc.root_flake_generations.contains(&1));
    assert!(protected_gc.root_flake_generations.contains(&2));
    assert!(
        !protected_gc.deleted_keys.contains(&a_manifest_key),
        "A manifest must be protected by retained gen 1: {:?}",
        protected_gc.deleted_keys
    );
    assert!(
        !protected_gc.deleted_keys.contains(&a_blob_s3_key),
        "A blob must be protected by retained gen 1: {:?}",
        protected_gc.deleted_keys
    );
    assert!(s3
        .head_object(&a_manifest_key)
        .await
        .expect("head A manifest")
        .is_some());
    assert!(s3
        .head_object(&a_blob_s3_key)
        .await
        .expect("head A blob")
        .is_some());

    // Rollback via CLI `snow flake rollback 1` creates gen 3 restoring A.
    let rollback_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "flake",
        "rollback",
        "1",
    ]);
    let rolled_back: SnowFlake = snow_json(&rollback_args, "snow flake rollback 1").await;
    assert_eq!(rolled_back.generation, 3);
    assert_eq!(
        rolled_back
            .pinned_trees
            .get("main")
            .expect("main pinned after rollback")
            .tree_key,
        tree1_key
    );

    // Export A after rollback must succeed with zero 404.
    let rollback_export_dir = artifacts.path().join("export_a_after_rollback");
    let rollback_export_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "export",
        a_snow_path.as_str(),
        "--output",
        rollback_export_dir.to_str().expect("export path UTF-8"),
    ]);
    let rollback_report: ExportReport =
        snow_json(&rollback_export_args, "snow export A after rollback").await;
    assert_eq!(rollback_report.files_written, 1);
    assert_eq!(
        fs::read(rollback_export_dir.join("a.bin")).expect("read exported A after rollback"),
        content_a
    );

    // Prepare object C and advance flake twice more so gen 1 and gen 3 roll
    // out of the N=2 retention window, leaving only gen 4 and gen 5.
    let import_c_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        file_c.to_str().expect("c.bin path UTF-8"),
        "--name",
        "object-c",
    ]);
    let import_c: ImportResult = snow_json(&import_c_args, "snow import C object").await;
    let c_snow_path = import_c.snow_path.clone();
    let c_blob_key = BlobKey::from_bytes(&content_c);
    let tree_c_result = client
        .create_tree(&CreateTreeRequest {
            tree_id: "main".to_string(),
            name: "main".to_string(),
            parent_id: Some(tree1_key.as_str().to_string()),
            compression: TreeCompression::None,
            timestamp: None,
            entries: BTreeMap::from([("/c".to_string(), c_snow_path.clone())]),
        })
        .await
        .expect("create C tree");
    let tree_c_key = tree_c_result.tree_key.clone();

    // Gen 4: unpin `main` so old tree history (containing A) leaves the
    // active flake's pinned tree state.
    let flake4 = client
        .unpin_tree("main", 3)
        .await
        .expect("unpin main at gen 4");
    assert_eq!(flake4.generation, 4);
    assert!(flake4.pinned_trees.is_empty());
    // Gen 5: pin `main` to tree C.
    let flake5 = client
        .pin_tree("main", 4, &tree_c_key)
        .await
        .expect("pin C tree at gen 5");
    assert_eq!(flake5.generation, 5);
    let history = client
        .flake_history()
        .await
        .expect("get flake history")
        .history;
    let generations: Vec<u64> = history.iter().map(|entry| entry.generation).collect();
    assert_eq!(
        generations,
        vec![4, 5],
        "gen 1 and gen 3 must roll out of the N=2 retention window"
    );

    // Grace-period protection: orphaned A is protected, not deleted.
    let grace_gc = client
        .gc(false, Some(3600))
        .await
        .expect("GC with grace period 3600");
    assert!(
        grace_gc.skipped_grace_period.contains(&a_manifest_key),
        "A manifest should be grace-protected: {:?}",
        grace_gc.skipped_grace_period
    );
    assert!(
        grace_gc.skipped_grace_period.contains(&a_blob_s3_key),
        "A blob should be grace-protected: {:?}",
        grace_gc.skipped_grace_period
    );
    assert!(!grace_gc.deleted_keys.contains(&a_manifest_key));
    assert!(!grace_gc.deleted_keys.contains(&a_blob_s3_key));
    assert!(s3
        .head_object(&a_manifest_key)
        .await
        .expect("head A manifest after grace GC")
        .is_some());

    // Dry-run GC with grace=0 reports A but deletes nothing.
    let dry_gc = client.gc(true, Some(0)).await.expect("dry-run GC");
    assert!(dry_gc.dry_run);
    assert!(
        dry_gc.would_delete_keys.contains(&a_manifest_key),
        "dry-run should list A manifest: {:?}",
        dry_gc.would_delete_keys
    );
    assert!(
        dry_gc.would_delete_keys.contains(&a_blob_s3_key),
        "dry-run should list A blob: {:?}",
        dry_gc.would_delete_keys
    );
    assert!(dry_gc.deleted_keys.is_empty());
    assert!(s3
        .head_object(&a_manifest_key)
        .await
        .expect("head A manifest after dry-run GC")
        .is_some());

    // Real GC sweep deletes orphaned A while active C remains readable.
    let real_gc = client.gc(false, Some(0)).await.expect("real GC sweep");
    assert!(!real_gc.dry_run);
    assert!(
        real_gc.deleted_keys.contains(&a_manifest_key),
        "real GC should delete A manifest: {:?}",
        real_gc.deleted_keys
    );
    assert!(
        real_gc.deleted_keys.contains(&a_blob_s3_key),
        "real GC should delete A blob: {:?}",
        real_gc.deleted_keys
    );
    assert!(s3
        .head_object(&a_manifest_key)
        .await
        .expect("head A manifest after real GC")
        .is_none());
    assert!(s3
        .head_object(&a_blob_s3_key)
        .await
        .expect("head A blob after real GC")
        .is_none());

    let c_manifest = client
        .get_object(&c_snow_path)
        .await
        .expect("fetch active C manifest");
    assert_eq!(c_manifest.name, "object-c");
    let c_bytes = client
        .get_blob(&c_blob_key)
        .await
        .expect("fetch active C blob");
    assert_eq!(c_bytes.as_ref(), content_c.as_slice());
    let scrub_ok = client.scrub().await.expect("scrub before tampering");
    assert!(
        scrub_ok.ok,
        "scrub should pass before tampering: {scrub_ok:?}"
    );

    // `sidecar todo` excludes GC'd object A but still includes live C.
    let todo = client.sidecar_todo().await.expect("fetch sidecar todo");
    assert!(
        !todo.todo.contains(&a_snow_path),
        "GC'd object A must not appear in todo: {:?}",
        todo.todo
    );
    assert!(
        todo.todo.contains(&c_snow_path),
        "live object C should appear in todo: {:?}",
        todo.todo
    );

    // Bit-rot / tampering detection: overwrite C's blob directly in SeaweedFS.
    s3.put_object(PutObjectRequest {
        key: c_blob_key.s3_key(),
        body: Bytes::from_static(b"corrupted bit-rot bytes"),
        content_type: Some("application/octet-stream".to_string()),
        checksum_sha256_b64: None,
        condition: PutCondition::Unconditional,
    })
    .await
    .expect("overwrite C blob directly in SeaweedFS");

    let blob_error = client
        .get_blob(&c_blob_key)
        .await
        .expect_err("corrupted blob GET must fail integrity verification");
    match &blob_error {
        ClientError::Api { status, code, .. } => {
            assert_eq!(*status, 500);
            assert_eq!(code, "integrity_mismatch");
        }
        ClientError::Integrity(message) => {
            assert!(
                message.contains("digest mismatch"),
                "unexpected client integrity error: {message}"
            );
        }
        ClientError::Transport(message) => {
            assert!(
                !message.is_empty(),
                "corrupted blob GET transport failure should describe the aborted stream"
            );
        }
        other => panic!("unexpected corrupted blob GET error: {other:?}"),
    }

    let verify_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "verify",
    ]);
    let verify_output = run_snow(&verify_args).await;
    assert!(
        !verify_output.status.success(),
        "snow verify must exit nonzero when corruption is detected\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&verify_output.stdout),
        String::from_utf8_lossy(&verify_output.stderr)
    );
    let corrupted_scrub: ScrubReport = serde_json::from_slice(&verify_output.stdout)
        .unwrap_or_else(|err| {
            panic!(
                "snow verify after bit-rot tampering returned invalid JSON: {err}\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&verify_output.stdout),
                String::from_utf8_lossy(&verify_output.stderr)
            )
        });
    assert!(!corrupted_scrub.ok, "scrub must detect corrupted blob");
    assert!(
        corrupted_scrub
            .corrupted
            .iter()
            .any(|item| item.kind == "blob" && item.key == c_blob_key.s3_key()),
        "scrub report should contain corrupted blob key {}: {:?}",
        c_blob_key.s3_key(),
        corrupted_scrub.corrupted
    );

    // Server-side bit-rot detection: a raw HTTP GET (no SnowClient digest
    // verification) must not deliver the corrupted bytes as a complete body.
    let raw_client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build raw HTTP client for corrupted blob GET");
    let corrupted_blob_url = format!(
        "http://{}/v1/blobs/{}",
        env.server.http_addr,
        c_blob_key.as_str()
    );
    let raw_response = raw_client.get(&corrupted_blob_url).send().await;
    let rejected_or_aborted = match raw_response {
        Ok(raw_response) => {
            let raw_status = raw_response.status();
            if raw_status.is_success() {
                raw_response.bytes().await.is_err()
            } else {
                true
            }
        }
        Err(err) => {
            assert!(
                !err.is_connect() && !err.is_timeout(),
                "raw GET to the running server must fail by stream abort, not connect/timeout: {err}"
            );
            true
        }
    };
    assert!(
        rejected_or_aborted,
        "server must either return non-2xx or abort the corrupted blob stream before delivering Content-Length"
    );

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_zero_length_blob_corruption_raw_http_returns_500() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("zero-length");
    let (s3, store) = setup_store(&harness, &bucket, 2).await;
    let env = start_server(Arc::clone(&store), None, false).await;

    let content = b"nonempty blob overwritten with zero bytes must be rejected\n".to_vec();
    let blob_key = BlobKey::from_bytes(&content);
    s3.put_object(PutObjectRequest {
        key: blob_key.s3_key(),
        body: Bytes::from(content.clone()),
        content_type: Some("application/octet-stream".to_string()),
        checksum_sha256_b64: None,
        condition: PutCondition::Unconditional,
    })
    .await
    .expect("put initial nonempty blob into SeaweedFS");

    let raw_client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build raw HTTP client for blob GET");
    let blob_url = format!(
        "http://{}/v1/blobs/{}",
        env.server.http_addr,
        blob_key.as_str()
    );
    let healthy = raw_client
        .get(&blob_url)
        .send()
        .await
        .expect("raw HTTP GET of healthy blob");
    assert_eq!(healthy.status(), 200, "healthy blob GET must be 200 OK");
    assert_eq!(
        healthy
            .bytes()
            .await
            .expect("read healthy blob body")
            .as_ref(),
        content.as_slice()
    );

    // Overwrite the nonempty blob with zero bytes directly in SeaweedFS.
    s3.put_object(PutObjectRequest {
        key: blob_key.s3_key(),
        body: Bytes::new(),
        content_type: Some("application/octet-stream".to_string()),
        checksum_sha256_b64: None,
        condition: PutCondition::Unconditional,
    })
    .await
    .expect("overwrite blob with zero bytes in SeaweedFS");

    let response = raw_client
        .get(&blob_url)
        .send()
        .await
        .expect("raw HTTP GET of zero-length corrupted blob must return an HTTP response");
    assert_eq!(
        response.status().as_u16(),
        500,
        "zero-length corrupted blob must immediately return HTTP 500, not 200 OK with empty body"
    );
    let body = response
        .bytes()
        .await
        .expect("read zero-length corruption error body");
    let error_json: serde_json::Value =
        serde_json::from_slice(&body).expect("zero-length corruption error response JSON");
    assert_eq!(
        error_json["error"]["code"], "integrity_mismatch",
        "unexpected zero-length corruption error body: {error_json}"
    );

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_authenticated_sigv4_seaweedfs() {
    let access_key = "snowstor-e2e-access";
    let secret_key = "snowstor-e2e-secret";
    let harness = SeaweedFsHarness::start_authenticated(access_key, secret_key).await;
    let bucket = unique_bucket("sigv4");

    // Unsigned client must be rejected by SeaweedFS when IAM auth is enabled.
    let unsigned_config = S3Config {
        endpoint: harness.endpoint().to_string(),
        bucket: bucket.clone(),
        access_key_id: String::new(),
        secret_access_key: String::new(),
        conditional_writes: ConditionalWriteMode::Auto,
        ..S3Config::default()
    };
    let unsigned = S3ObjectStore::from_config(&unsigned_config).expect("build unsigned S3 store");
    let unsigned_err = unsigned
        .ensure_bucket()
        .await
        .expect_err("unsigned S3 client must be rejected by authenticated SeaweedFS");
    println!("unsigned client rejection: {unsigned_err}");

    // Client with the right access key but wrong secret must also be rejected.
    let wrong_secret_config = S3Config {
        endpoint: harness.endpoint().to_string(),
        bucket: bucket.clone(),
        access_key_id: access_key.to_string(),
        secret_access_key: "definitely-the-wrong-secret".to_string(),
        conditional_writes: ConditionalWriteMode::Auto,
        ..S3Config::default()
    };
    let wrong_secret =
        S3ObjectStore::from_config(&wrong_secret_config).expect("build wrong-secret S3 store");
    let wrong_secret_err = wrong_secret
        .ensure_bucket()
        .await
        .expect_err("wrong-secret S3 client must be rejected by authenticated SeaweedFS");
    println!("wrong-secret client rejection: {wrong_secret_err}");

    // Correct SigV4-signed client succeeds across the full storage surface.
    let s3_config = S3Config {
        endpoint: harness.endpoint().to_string(),
        bucket: bucket.clone(),
        access_key_id: access_key.to_string(),
        secret_access_key: secret_key.to_string(),
        conditional_writes: ConditionalWriteMode::Auto,
        ..S3Config::default()
    };
    let s3 = S3ObjectStore::from_config(&s3_config).expect("build authenticated S3 store");
    s3.ensure_bucket()
        .await
        .expect("ensure bucket with SigV4 credentials");
    let capabilities = s3
        .capabilities()
        .await
        .expect("probe capabilities with SigV4 credentials");
    assert_ne!(
        capabilities.probed_at.timestamp(),
        0,
        "capabilities probed_at should be populated"
    );

    let backend: Arc<dyn ObjectStore> = Arc::new(s3.clone());
    let store = Arc::new(SnowStore::new(
        backend,
        GcConfig::default(),
        FlakeConfig::default(),
        ConditionalWriteMode::Auto,
    ));

    let payload = b"authenticated sigv4 blob payload".to_vec();
    let blob_key = BlobKey::from_bytes(&payload);
    let upload = store
        .put_blob_with_key(&blob_key, Bytes::copy_from_slice(&payload))
        .await
        .expect("PUT blob with SigV4 credentials");
    assert_eq!(upload.blob_key, blob_key);
    let downloaded = store
        .get_blob(&blob_key)
        .await
        .expect("GET blob with SigV4 credentials");
    assert_eq!(downloaded.as_ref(), payload.as_slice());

    let env = start_server(Arc::clone(&store), None, false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client against authenticated server");

    let artifacts = tempfile::tempdir().expect("test artifacts temp dir");
    let source_file = artifacts.path().join("auth.bin");
    fs::write(&source_file, &payload).expect("write auth.bin");

    let import_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        source_file.to_str().expect("auth.bin path UTF-8"),
        "--name",
        "auth-object",
        "--tree",
        "main",
    ]);
    let import_result: ImportResult =
        snow_json(&import_args, "snow import via SigV4 SeaweedFS").await;
    assert!(
        import_result
            .manifest
            .referenced_blobs()
            .contains(&blob_key),
        "imported manifest should reference the SigV4-uploaded blob"
    );
    let tree_key = import_result.tree_key.clone().expect("tree key");

    // Manifest fetch, tree fetch (query endpoint), flake inspection.
    let manifest = client
        .get_object(&import_result.snow_path)
        .await
        .expect("get manifest via authenticated SeaweedFS");
    assert_eq!(manifest.name, "auth-object");
    let tree = client
        .get_tree(&tree_key)
        .await
        .expect("get tree via authenticated SeaweedFS");
    assert_eq!(
        tree.entries.get("/auth-object"),
        Some(&import_result.snow_path)
    );
    let flake = client
        .get_flake()
        .await
        .expect("get flake via authenticated SeaweedFS");
    assert!(flake.flake.pinned_trees.contains_key("main"));
    assert!(flake.flake.generation >= 1);

    // Scrub and GC both operate through the SigV4-signed store.
    let scrub = client
        .scrub()
        .await
        .expect("scrub via authenticated SeaweedFS");
    assert!(scrub.ok, "scrub should pass: {scrub:?}");
    assert!(scrub.checked_blobs >= 1);
    let gc = client
        .gc_with_options(false, Some(0), false)
        .await
        .expect("GC via authenticated SeaweedFS");
    assert!(
        !gc.deleted_keys.contains(&import_result.snow_path.s3_key()),
        "live manifest must not be deleted by GC: {:?}",
        gc.deleted_keys
    );
    assert!(
        !gc.deleted_keys.contains(&blob_key.s3_key()),
        "live blob must not be deleted by GC: {:?}",
        gc.deleted_keys
    );
    assert_eq!(
        store
            .get_blob(&blob_key)
            .await
            .expect("GET live blob after GC")
            .as_ref(),
        payload.as_slice()
    );

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_composite_references_special_names_and_hardlink_safety() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("composite");
    let (_s3, store) = setup_store(&harness, &bucket, 20).await;

    let server_sidecar_dir = tempfile::tempdir().expect("server sidecar temp dir");
    let server_sidecar = SidecarDb::open(server_sidecar_dir.path().join("server.sqlite"))
        .expect("open server sidecar");
    let env = start_server(Arc::clone(&store), Some(server_sidecar), false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    let artifacts = tempfile::tempdir().expect("test artifacts temp dir");

    // 1. Special-character SnowPath display names survive CLI/API -> SeaweedFS -> GC.
    let special_name = "测试/文件: name % %2F";
    let special_file = artifacts.path().join("special.bin");
    let special_content = b"special-character snow path payload\n".to_vec();
    fs::write(&special_file, &special_content).expect("write special.bin");
    let special_import_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        special_file.to_str().expect("special.bin path UTF-8"),
        "--name",
        special_name,
        "--tree",
        "special-tree",
        "--virtual-path",
        "/special",
        "--pin",
    ]);
    let special_import: ImportResult = snow_json(
        &special_import_args,
        "snow import with special SnowPath name",
    )
    .await;
    assert_eq!(special_import.name, special_name);
    assert_eq!(
        special_import
            .snow_path
            .decoded_name()
            .expect("decode special snow path name"),
        special_name
    );
    assert!(!special_import.snow_path.as_str().contains('/'));
    assert!(!special_import.snow_path.as_str().contains(':'));
    assert!(!special_import.snow_path.as_str().contains(' '));
    assert_eq!(
        special_import.snow_path.s3_key(),
        format!(
            "meta/objects/{}.manifest.json",
            special_import.snow_path.as_str()
        )
    );

    let fetched_special = client
        .get_object(&special_import.snow_path)
        .await
        .expect("fetch special-name manifest via API");
    assert_eq!(fetched_special.name, special_name);
    let closure = client
        .closure(&special_import.snow_path)
        .await
        .expect("compute closure for special-name object");
    assert!(closure.objects.contains(&special_import.snow_path));
    let special_tree_key = special_import.tree_key.clone().expect("special tree key");
    let special_tree = client
        .get_tree(&special_tree_key)
        .await
        .expect("fetch special tree via query endpoint");
    assert_eq!(
        special_tree.entries.get("/special"),
        Some(&special_import.snow_path)
    );

    let special_gc = client
        .gc_with_options(false, Some(0), false)
        .await
        .expect("GC with special-name live object");
    assert!(
        !special_gc
            .deleted_keys
            .contains(&special_import.snow_path.s3_key()),
        "pinned special-name manifest must be protected from GC: {:?}",
        special_gc.deleted_keys
    );
    assert!(
        !special_gc
            .deleted_keys
            .contains(&BlobKey::from_bytes(&special_content).s3_key()),
        "live special-name blob must be protected from GC: {:?}",
        special_gc.deleted_keys
    );

    let special_export_dir = artifacts.path().join("special_export");
    let special_export_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "export",
        special_import.snow_path.as_str(),
        "--output",
        special_export_dir
            .to_str()
            .expect("special export path UTF-8"),
    ]);
    let special_export: ExportReport =
        snow_json(&special_export_args, "snow export of special-name object").await;
    assert_eq!(special_export.files_written, 1);
    assert_eq!(
        fs::read(special_export_dir.join("special.bin")).expect("read exported special.bin"),
        special_content
    );

    // 2. Composite manifest with `references` via repeatable --reference.
    let child_source = artifacts.path().join("child_src");
    fs::create_dir_all(child_source.join("nested")).expect("create child_src/nested");
    let child_content = b"referenced child payload\n".to_vec();
    fs::write(child_source.join("nested/child.txt"), &child_content).expect("write child.txt");
    let child_import_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        child_source.to_str().expect("child_src path UTF-8"),
        "--name",
        "child-object",
    ]);
    let child_import: ImportResult = snow_json(&child_import_args, "import child object").await;

    let parent_source = artifacts.path().join("parent_src");
    fs::create_dir_all(&parent_source).expect("create parent_src");
    let parent_content = b"parent root payload\n".to_vec();
    fs::write(parent_source.join("parent.txt"), &parent_content).expect("write parent.txt");
    let reference_arg = format!("sub/dep={}", child_import.snow_path.as_str());
    let parent_import_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        parent_source.to_str().expect("parent_src path UTF-8"),
        "--name",
        "parent-object",
        "--reference",
        &reference_arg,
    ]);
    let parent_import: ImportResult =
        snow_json(&parent_import_args, "import parent object with --reference").await;
    assert_eq!(
        parent_import.manifest.references.get("sub/dep"),
        Some(&child_import.snow_path)
    );
    assert_eq!(
        parent_import.manifest.referenced_objects(),
        std::collections::BTreeSet::from([child_import.snow_path.clone()])
    );

    let parent_export_dir = artifacts.path().join("parent_export");
    let parent_export_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "export",
        parent_import.snow_path.as_str(),
        "--output",
        parent_export_dir
            .to_str()
            .expect("parent export path UTF-8"),
    ]);
    let parent_export: ExportReport = snow_json(
        &parent_export_args,
        "snow export composite parent with referenced child",
    )
    .await;
    assert_eq!(parent_export.files_written, 2);
    assert!(parent_export.directories_created >= 2);
    let exported_parent = fs::read(parent_export_dir.join("parent.txt")).expect("read parent.txt");
    let exported_child =
        fs::read(parent_export_dir.join("sub/dep/nested/child.txt")).expect("read child.txt");
    assert_eq!(exported_parent, parent_content);
    assert_eq!(exported_child, child_content);
    assert_eq!(
        BlobKey::from_bytes(&exported_parent),
        BlobKey::from_bytes(&parent_content)
    );
    assert_eq!(
        BlobKey::from_bytes(&exported_child),
        BlobKey::from_bytes(&child_content)
    );

    // 3. Pre-existing external hardlink inside output_dir must never be overwritten.
    let sentinel_content = b"external sentinel file contents must remain untouched\n".to_vec();
    let sentinel_path = artifacts.path().join("sentinel.txt");
    fs::write(&sentinel_path, &sentinel_content).expect("write external sentinel");
    let collide_source = artifacts.path().join("collide_src");
    fs::create_dir_all(&collide_source).expect("create collide_src");
    let collide_content = b"manifest payload that collides with the hardlink\n".to_vec();
    fs::write(collide_source.join("collide.txt"), &collide_content).expect("write collide.txt");
    let collide_import_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        collide_source.to_str().expect("collide_src path UTF-8"),
        "--name",
        "collide-object",
    ]);
    let collide_import: ImportResult =
        snow_json(&collide_import_args, "import collide object").await;

    let collide_output = artifacts.path().join("collide_export");
    fs::create_dir_all(&collide_output).expect("create collide_export");
    fs::hard_link(&sentinel_path, collide_output.join("collide.txt"))
        .expect("create external hardlink at colliding export filename");
    let collide_err = export_object(&client, &collide_import.snow_path, &collide_output)
        .await
        .expect_err("export must refuse to overwrite a pre-existing external hardlink");
    assert!(
        matches!(collide_err, FsError::UnsafePath(_) | FsError::Validation(_)),
        "unexpected hardlink-overwrite rejection error: {collide_err:?}"
    );
    assert_eq!(
        fs::read(&sentinel_path).expect("read external sentinel after rejected export"),
        sentinel_content,
        "external sentinel contents must remain 100% untouched"
    );
    assert_eq!(
        fs::read(collide_output.join("collide.txt")).expect("read colliding hardlink"),
        sentinel_content
    );
    assert_eq!(
        fs::symlink_metadata(&sentinel_path)
            .expect("stat external sentinel")
            .nlink(),
        2,
        "pre-existing hardlink must remain linked to the sentinel"
    );

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_chunked_streaming_uploads_stage_through_uploads_prefix() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("chunked");
    let s3_config = S3Config {
        endpoint: harness.endpoint().to_string(),
        bucket,
        conditional_writes: ConditionalWriteMode::Auto,
        ..S3Config::default()
    };
    let s3 = S3ObjectStore::from_config(&s3_config).expect("build S3 object store");
    s3.ensure_bucket().await.expect("ensure S3 bucket");
    let backend: Arc<dyn ObjectStore> = Arc::new(s3.clone());
    let store = Arc::new(
        SnowStore::new(
            backend,
            GcConfig::default(),
            FlakeConfig::default(),
            ConditionalWriteMode::Auto,
        )
        .with_stage_chunk_bytes(4096),
    );
    let env = start_server(Arc::clone(&store), None, false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    // POST /v1/blobs with > 16 KiB forces .uploads/<uuid>/part-* S3 staging.
    let post_payload: Vec<u8> = (0..40 * 1024).map(|index| (index % 251) as u8).collect();
    let post_result = client
        .post_blob(Bytes::from(post_payload.clone()))
        .await
        .expect("POST chunked blob");
    assert_eq!(post_result.blob_key, BlobKey::from_bytes(&post_payload));
    assert_eq!(post_result.size, post_payload.len() as u64);
    assert!(!post_result.deduplicated);
    assert_eq!(
        client
            .get_blob(&post_result.blob_key)
            .await
            .expect("GET POSTed chunked blob")
            .as_ref(),
        post_payload.as_slice()
    );
    let post_dedup = client
        .post_blob(Bytes::from(post_payload.clone()))
        .await
        .expect("POST dedup chunked blob");
    assert_eq!(post_dedup.blob_key, post_result.blob_key);
    assert!(post_dedup.deduplicated);

    // PUT /v1/blobs/{key} with > 16 KiB also stages through .uploads/.
    let put_payload: Vec<u8> = (0..36 * 1024)
        .map(|index| ((index * 7 + 3) % 253) as u8)
        .collect();
    let put_key = BlobKey::from_bytes(&put_payload);
    let put_result = client
        .put_blob(&put_key, Bytes::from(put_payload.clone()))
        .await
        .expect("PUT chunked blob");
    assert_eq!(put_result.blob_key, put_key);
    assert_eq!(put_result.size, put_payload.len() as u64);
    assert!(!put_result.deduplicated);
    assert_eq!(
        client
            .get_blob(&put_key)
            .await
            .expect("GET PUT chunked blob")
            .as_ref(),
        put_payload.as_slice()
    );

    // Zero leftover .uploads/ objects after both commits.
    let leftovers = s3
        .list_objects(".uploads/")
        .await
        .expect("list .uploads/ objects");
    assert!(
        leftovers.is_empty(),
        "expected zero leftover .uploads/ objects, found {:?}",
        leftovers
            .iter()
            .map(|object| object.key.clone())
            .collect::<Vec<_>>()
    );
    let blobs = s3
        .list_objects("blobs/")
        .await
        .expect("list blobs/ objects");
    assert!(blobs
        .iter()
        .any(|object| object.key == post_result.blob_key.s3_key()));
    assert!(blobs.iter().any(|object| object.key == put_key.s3_key()));

    // Sidecar-disabled warnings are explicit when no local --sqlite-path is given.
    let artifacts = tempfile::tempdir().expect("artifacts temp dir");
    let warn_v1 = artifacts.path().join("warn_v1");
    fs::create_dir_all(&warn_v1).expect("create warn_v1");
    fs::write(warn_v1.join("warn.txt"), b"warn version one").expect("write warn v1");
    let import = import_path(
        &client,
        &ImportOptions {
            path: warn_v1,
            name: Some("warn-object".to_string()),
            pin: false,
            tree_id: Some("warn".to_string()),
            virtual_path: Some("/warn".to_string()),
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::new(),
        },
    )
    .await
    .expect("import with disabled sidecar");
    assert!(
        import.warnings.iter().any(|warning| {
            warning
                == "passive cue not recorded: server sidecar is disabled and no --sqlite-path was provided"
        }),
        "missing passive cue disabled warning: {:?}",
        import.warnings
    );
    assert!(
        import.warnings.iter().any(|warning| {
            warning
                == "committed record not recorded: server sidecar is disabled and no --sqlite-path was provided"
        }),
        "missing committed record disabled warning: {:?}",
        import.warnings
    );
    let warn_v2 = artifacts.path().join("warn_v2");
    fs::create_dir_all(&warn_v2).expect("create warn_v2");
    fs::write(warn_v2.join("warn.txt"), b"warn version two").expect("write warn v2");
    let derived = derive_path(
        &client,
        &import.snow_path,
        &warn_v2,
        &DeriveOptions {
            name: Some("warn-object".to_string()),
            tree_ids: None,
            references: BTreeMap::new(),
            sqlite_path: None,
        },
    )
    .await
    .expect("derive with disabled sidecar");
    assert!(
        derived.warnings.iter().any(|warning| {
            warning
                == "passive cue not recorded: server sidecar is disabled and no --sqlite-path was provided"
        }),
        "missing derive passive cue disabled warning: {:?}",
        derived.warnings
    );
    assert!(
        derived.warnings.iter().any(|warning| {
            warning
                == "committed record not recorded: server sidecar is disabled and no --sqlite-path was provided"
        }),
        "missing derive committed record disabled warning: {:?}",
        derived.warnings
    );

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_derive_path_cascades_and_rolls_back_losslessly() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("derive");
    let (_s3, store) = setup_store(&harness, &bucket, 20).await;
    let sidecar = SidecarDb::open_in_memory().expect("open in-memory sidecar");
    let env = start_server(Arc::clone(&store), Some(sidecar.clone()), false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    let artifacts = tempfile::tempdir().expect("artifacts temp dir");
    let child_v1_dir = artifacts.path().join("v1");
    let child_v2_dir = artifacts.path().join("v2");
    fs::create_dir_all(&child_v1_dir).expect("create v1 dir");
    fs::create_dir_all(&child_v2_dir).expect("create v2 dir");
    let child_v1_content = b"child version one payload\n".to_vec();
    let child_v2_content = b"child version two replacement payload\n".to_vec();
    fs::write(child_v1_dir.join("child.bin"), &child_v1_content).expect("write child v1");
    fs::write(child_v2_dir.join("child.bin"), &child_v2_content).expect("write child v2");

    let child_import = import_path(
        &client,
        &ImportOptions {
            path: child_v1_dir.join("child.bin"),
            name: Some("child-object".to_string()),
            pin: false,
            tree_id: None,
            virtual_path: None,
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::new(),
        },
    )
    .await
    .expect("import child v1");
    let old_child_path = child_import.snow_path.clone();

    let parent_dir = artifacts.path().join("parent_src");
    fs::create_dir_all(&parent_dir).expect("create parent_src");
    let parent_content = b"parent payload stays stable\n".to_vec();
    fs::write(parent_dir.join("parent.txt"), &parent_content).expect("write parent.txt");
    let parent_import = import_path(
        &client,
        &ImportOptions {
            path: parent_dir,
            name: Some("parent-object".to_string()),
            pin: false,
            tree_id: Some("main".to_string()),
            virtual_path: Some("/parent".to_string()),
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::from([("sub/child".to_string(), old_child_path.clone())]),
        },
    )
    .await
    .expect("import parent into tree main");
    let old_parent_path = parent_import.snow_path.clone();
    let old_tree_key = parent_import.tree_key.clone().expect("old tree key");
    let flake_before = client.get_flake().await.expect("get flake").flake;
    assert_eq!(flake_before.generation, 1);

    let local_sqlite = artifacts.path().join("derive-sidecar.sqlite");
    let derive_result = derive_path(
        &client,
        &old_child_path,
        &child_v2_dir.join("child.bin"),
        &DeriveOptions {
            name: Some("child-object".to_string()),
            tree_ids: None,
            references: BTreeMap::new(),
            sqlite_path: Some(local_sqlite.clone()),
        },
    )
    .await
    .expect("derive child v2");
    assert_eq!(derive_result.old_path, old_child_path);
    assert_ne!(derive_result.new_path, old_child_path);
    assert_eq!(derive_result.flake_generation, 2);
    assert_eq!(derive_result.flake.generation, 2);
    let new_parent_path = derive_result
        .derived_objects
        .get(&old_parent_path)
        .cloned()
        .expect("derived parent manifest");
    let new_tree_key = derive_result
        .updated_trees
        .get("main")
        .cloned()
        .expect("updated main tree");
    assert_eq!(
        derive_result
            .flake
            .pinned_trees
            .get("main")
            .expect("main pinned")
            .tree_key,
        new_tree_key
    );

    let new_parent = client
        .get_object(&new_parent_path)
        .await
        .expect("fetch new parent manifest");
    assert_eq!(
        new_parent.references.get("sub/child"),
        Some(&derive_result.new_path)
    );
    let new_tree = client
        .get_tree(&new_tree_key)
        .await
        .expect("fetch new tree");
    assert_eq!(new_tree.entries.get("/parent"), Some(&new_parent_path));
    assert_eq!(
        new_tree.header.parent_id.as_deref(),
        Some(old_tree_key.as_str()),
        "derived FsTree snapshot must point parent_id at the previous immutable tree key"
    );

    // Server sidecar asynchronously records the new child, derived parent, and cached tree.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let committed = sidecar
            .list_committed_objects()
            .expect("list committed objects");
        let has_child = committed
            .iter()
            .any(|record| record.snow_path == derive_result.new_path);
        let has_parent = committed
            .iter()
            .any(|record| record.snow_path == new_parent_path);
        let has_tree = sidecar
            .has_cached_tree(&new_tree_key)
            .expect("has cached new tree");
        if has_child && has_parent && has_tree {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for async sidecar derive bookkeeping (child={has_child}, parent={has_parent}, tree={has_tree})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // Local --sqlite-path recorded the cue and committed record for the new child.
    let local_db = SidecarDb::open(&local_sqlite).expect("reopen local derive sidecar");
    let cues = local_db
        .list_passive_cues(&derive_result.new_path)
        .expect("list local derive cues");
    assert_eq!(cues.len(), 1);
    assert_eq!(cues[0].total_bytes, child_v2_content.len() as u64);
    assert!(local_db
        .list_committed_objects()
        .expect("list local committed")
        .iter()
        .any(|record| record.snow_path == derive_result.new_path));

    // Export new parent before rollback: nested child has new content.
    let new_export_dir = artifacts.path().join("export_new");
    let new_export = export_object(&client, &new_parent_path, &new_export_dir)
        .await
        .expect("export new parent");
    assert_eq!(new_export.files_written, 2);
    assert_eq!(
        fs::read(new_export_dir.join("parent.txt")).expect("read new parent.txt"),
        parent_content
    );
    assert_eq!(
        fs::read(new_export_dir.join("sub/child/child.bin")).expect("read new child"),
        child_v2_content
    );

    // Roll back to generation 1: old tree and old child are restored losslessly.
    let rolled_back = client
        .rollback_flake(2, 1)
        .await
        .expect("rollback to generation 1");
    assert_eq!(rolled_back.generation, 3);
    assert_eq!(
        rolled_back
            .pinned_trees
            .get("main")
            .expect("main pinned after rollback")
            .tree_key,
        old_tree_key
    );
    let old_export_dir = artifacts.path().join("export_old_after_rollback");
    let old_export = export_object(&client, &old_parent_path, &old_export_dir)
        .await
        .expect("export old parent after rollback");
    assert_eq!(old_export.files_written, 2);
    assert_eq!(
        fs::read(old_export_dir.join("parent.txt")).expect("read old parent.txt"),
        parent_content
    );
    assert_eq!(
        fs::read(old_export_dir.join("sub/child/child.bin"))
            .expect("read old child after rollback"),
        child_v1_content
    );

    let scrub = client.scrub().await.expect("scrub after cascade/rollback");
    assert!(scrub.ok, "scrub should be clean: {scrub:?}");
    assert!(scrub.corrupted.is_empty());
    let gc = client
        .gc_with_options(false, Some(0), false)
        .await
        .expect("GC after cascade/rollback");
    assert!(
        gc.deleted_keys.is_empty(),
        "GC should not delete any reachable live object: {:?}",
        gc.deleted_keys
    );
    assert!(!gc.deleted_keys.contains(&derive_result.new_path.s3_key()));

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_parent_id_chain_and_stale_sidecar_cache_cleanup() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("parent-chain");
    let (_s3, store) = setup_store(&harness, &bucket, 0).await;
    let sidecar = SidecarDb::open_in_memory().expect("open in-memory sidecar");
    let env = start_server(Arc::clone(&store), Some(sidecar.clone()), false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    let artifacts = tempfile::tempdir().expect("artifacts temp dir");
    let file_v1 = artifacts.path().join("v1.bin");
    let file_v2 = artifacts.path().join("v2.bin");
    let file_v3 = artifacts.path().join("v3.bin");
    fs::write(&file_v1, b"parent chain v1 payload\n").expect("write v1");
    fs::write(&file_v2, b"parent chain v2 payload\n").expect("write v2");
    fs::write(&file_v3, b"parent chain v3 payload\n").expect("write v3");

    let import_v1_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        file_v1.to_str().expect("v1 path UTF-8"),
        "--name",
        "obj-v1",
        "--tree",
        "main",
        "--virtual-path",
        "/v1",
    ]);
    let import_v1: ImportResult = snow_json(&import_v1_args, "snow import v1 into tree main").await;
    let tree_v1_key = import_v1.tree_key.clone().expect("v1 tree key");
    let tree_v1 = client.get_tree(&tree_v1_key).await.expect("fetch tree v1");
    assert_eq!(tree_v1.header.parent_id, None);

    let import_v2_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "import",
        file_v2.to_str().expect("v2 path UTF-8"),
        "--name",
        "obj-v2",
        "--tree",
        "main",
        "--virtual-path",
        "/v2",
    ]);
    let import_v2: ImportResult = snow_json(&import_v2_args, "snow import v2 into tree main").await;
    let tree_v2_key = import_v2.tree_key.clone().expect("v2 tree key");
    assert_ne!(tree_v2_key, tree_v1_key);
    let tree_v2 = client.get_tree(&tree_v2_key).await.expect("fetch tree v2");
    assert_eq!(
        tree_v2.header.parent_id.as_deref(),
        Some(tree_v1_key.as_str()),
        "advancing an existing tree via `snow import --tree main` must point parent_id at the previous tree key"
    );
    assert_eq!(tree_v2.entries.get("/v1"), Some(&import_v1.snow_path));
    assert_eq!(tree_v2.entries.get("/v2"), Some(&import_v2.snow_path));

    let derive_result = derive_path(
        &client,
        &import_v1.snow_path,
        &file_v3,
        &DeriveOptions {
            name: Some("obj-v1".to_string()),
            tree_ids: None,
            references: BTreeMap::new(),
            sqlite_path: None,
        },
    )
    .await
    .expect("derive v1 -> v3");
    let tree_v3_key = derive_result
        .updated_trees
        .get("main")
        .cloned()
        .expect("updated main tree");
    assert_ne!(tree_v3_key, tree_v2_key);
    let tree_v3 = client.get_tree(&tree_v3_key).await.expect("fetch tree v3");
    assert_eq!(
        tree_v3.header.parent_id.as_deref(),
        Some(tree_v2_key.as_str()),
        "derive_path snapshot must point parent_id at the previous tree key"
    );
    assert_eq!(tree_v3.entries.get("/v1"), Some(&derive_result.new_path));

    // Let any detached sidecar pruning from the derive settle, then cache the
    // now-unpinned old tree snapshot explicitly so GC bookkeeping is tested.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let cached = client
        .cache_trees(Some(&tree_v2_key))
        .await
        .expect("cache old tree v2");
    assert_eq!(cached.cached_tree_keys, vec![tree_v2_key.clone()]);
    assert!(sidecar.has_cached_tree(&tree_v2_key).expect("has tree v2"));

    let gc = client
        .gc_with_options(false, Some(0), false)
        .await
        .expect("GC deletes unpinned old trees");
    assert!(
        gc.deleted_keys
            .iter()
            .any(|key| key == tree_v2_key.as_str()),
        "GC must delete the old unpinned tree: {:?}",
        gc.deleted_keys
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let removed_from_marker = !sidecar
            .has_cached_tree(&tree_v2_key)
            .expect("has cached tree v2");
        let removed_from_rows = sidecar
            .lookup_trees_for_object(&import_v1.snow_path)
            .expect("raw sidecar lookup")
            .iter()
            .all(|loc| loc.tree_key != tree_v2_key);
        if removed_from_marker && removed_from_rows {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for GC sidecar cache cleanup"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let lookup = client
        .lookup_trees(&import_v1.snow_path)
        .await
        .expect("lookup old object after GC");
    assert!(
        lookup.iter().all(|loc| loc.tree_key != tree_v2_key),
        "lookup must not report the GC-deleted tree: {lookup:?}"
    );
    assert!(!sidecar
        .list_cached_tree_keys()
        .expect("list cached tree keys")
        .contains(&tree_v2_key));

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_export_tree_full_subtree_and_exact_entry() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("tree-export");
    let (_s3, store) = setup_store(&harness, &bucket, 20).await;
    let env = start_server(Arc::clone(&store), None, false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    let artifacts = tempfile::tempdir().expect("artifacts temp dir");
    let child_src = artifacts.path().join("child_src");
    fs::create_dir_all(child_src.join("nested")).expect("create child_src/nested");
    let child_content = b"nested child payload for tree export\n".to_vec();
    let child_file = child_src.join("nested/child.txt");
    fs::write(&child_file, &child_content).expect("write child.txt");
    fs::set_permissions(&child_file, fs::Permissions::from_mode(0o600)).expect("set child mode");
    let child_mtime_ns: i64 = 1_710_000_000_222_333_444;
    set_times(&child_file, child_mtime_ns, child_mtime_ns).expect("set child times");
    let child_import = import_path(
        &client,
        &ImportOptions {
            path: child_src,
            name: Some("child-object".to_string()),
            pin: false,
            tree_id: None,
            virtual_path: None,
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::new(),
        },
    )
    .await
    .expect("import child tree");

    let parent_src = artifacts.path().join("parent_src");
    fs::create_dir_all(&parent_src).expect("create parent_src");
    let parent_content = b"parent payload for tree export\n".to_vec();
    let parent_file = parent_src.join("parent.txt");
    fs::write(&parent_file, &parent_content).expect("write parent.txt");
    fs::set_permissions(&parent_file, fs::Permissions::from_mode(0o640)).expect("set parent mode");
    let parent_mtime_ns: i64 = 1_720_000_000_111_222_333;
    set_times(&parent_file, parent_mtime_ns, parent_mtime_ns).expect("set parent times");
    let parent_import = import_path(
        &client,
        &ImportOptions {
            path: parent_src,
            name: Some("parent-object".to_string()),
            pin: false,
            tree_id: None,
            virtual_path: None,
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::from([("sub/dep".to_string(), child_import.snow_path.clone())]),
        },
    )
    .await
    .expect("import parent with reference");

    let other_src = artifacts.path().join("other_src");
    fs::create_dir_all(&other_src).expect("create other_src");
    let other_content = b"other object payload for tree export\n".to_vec();
    fs::write(other_src.join("other.bin"), &other_content).expect("write other.bin");
    let other_import = import_path(
        &client,
        &ImportOptions {
            path: other_src,
            name: Some("other-object".to_string()),
            pin: false,
            tree_id: None,
            virtual_path: None,
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::new(),
        },
    )
    .await
    .expect("import other object");

    let tree_result = client
        .create_tree(&CreateTreeRequest {
            tree_id: "main".to_string(),
            name: "main".to_string(),
            parent_id: None,
            compression: TreeCompression::None,
            timestamp: None,
            entries: BTreeMap::from([
                ("/docs/import".to_string(), parent_import.snow_path.clone()),
                ("/docs/other".to_string(), other_import.snow_path.clone()),
                ("/single".to_string(), other_import.snow_path.clone()),
            ]),
        })
        .await
        .expect("create tree main");
    let tree_key = tree_result.tree_key.clone();
    client
        .pin_tree("main", 0, &tree_key)
        .await
        .expect("pin tree main");

    // Full tree export resolved by active tree id.
    let full_dir = artifacts.path().join("full_export");
    let full_report = export_tree(&client, "main", None, &full_dir)
        .await
        .expect("export full tree");
    assert_eq!(full_report.tree_key, tree_key);
    assert_eq!(full_report.entries_exported, 3);
    assert_eq!(full_report.files_written, 4);
    assert_eq!(
        fs::read(full_dir.join("docs/import/parent.txt")).expect("read parent.txt"),
        parent_content
    );
    assert_eq!(
        fs::read(full_dir.join("docs/import/sub/dep/nested/child.txt")).expect("read child.txt"),
        child_content
    );
    assert_eq!(
        fs::read(full_dir.join("docs/other/other.bin")).expect("read docs other.bin"),
        other_content
    );
    assert_eq!(
        fs::read(full_dir.join("single/other.bin")).expect("read single other.bin"),
        other_content
    );
    let exported_parent = full_dir.join("docs/import/parent.txt");
    let parent_meta = fs::symlink_metadata(&exported_parent).expect("stat exported parent.txt");
    assert_eq!(parent_meta.mode() & 0o7777, 0o640);
    assert_eq!(
        parent_meta.mtime(),
        parent_mtime_ns.div_euclid(1_000_000_000)
    );
    assert_eq!(
        parent_meta.mtime_nsec(),
        parent_mtime_ns.rem_euclid(1_000_000_000)
    );
    let exported_child = full_dir.join("docs/import/sub/dep/nested/child.txt");
    let child_meta = fs::symlink_metadata(&exported_child).expect("stat exported child.txt");
    assert_eq!(child_meta.mode() & 0o7777, 0o600);
    assert_eq!(child_meta.mtime(), child_mtime_ns.div_euclid(1_000_000_000));
    assert_eq!(
        BlobKey::from_bytes(&fs::read(&exported_parent).expect("read parent bytes")),
        BlobKey::from_bytes(&parent_content)
    );
    assert_eq!(
        BlobKey::from_bytes(&fs::read(&exported_child).expect("read child bytes")),
        BlobKey::from_bytes(&child_content)
    );

    // Subtree export with --virtual-path filter, resolved by persisted tree key.
    let subtree_dir = artifacts.path().join("subtree_export");
    let subtree_report = export_tree(&client, tree_key.as_str(), Some("/docs"), &subtree_dir)
        .await
        .expect("export subtree /docs");
    assert_eq!(subtree_report.virtual_path_prefix.as_deref(), Some("/docs"));
    assert_eq!(subtree_report.entries_exported, 2);
    assert_eq!(
        fs::read(subtree_dir.join("import/parent.txt")).expect("read subtree parent.txt"),
        parent_content
    );
    assert_eq!(
        fs::read(subtree_dir.join("import/sub/dep/nested/child.txt"))
            .expect("read subtree child.txt"),
        child_content
    );
    assert_eq!(
        fs::read(subtree_dir.join("other/other.bin")).expect("read subtree other.bin"),
        other_content
    );
    assert!(!subtree_dir.join("docs").exists());
    assert!(!subtree_dir.join("single").exists());

    // Exact single-entry match exports the object directly into output_dir.
    let exact_dir = artifacts.path().join("exact_export");
    let exact_report = export_tree(&client, "main", Some("/docs/import"), &exact_dir)
        .await
        .expect("export exact entry /docs/import");
    assert_eq!(exact_report.entries_exported, 1);
    assert_eq!(exact_report.files_written, 2);
    assert_eq!(
        fs::read(exact_dir.join("parent.txt")).expect("read exact parent.txt"),
        parent_content
    );
    assert_eq!(
        fs::read(exact_dir.join("sub/dep/nested/child.txt")).expect("read exact child.txt"),
        child_content
    );
    assert!(!exact_dir.join("docs").exists());

    // CLI `snow export --tree ... --virtual-path ...` exercises the same path.
    let cli_dir = artifacts.path().join("cli_tree_export");
    let cli_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "export",
        "--tree",
        "main",
        "--virtual-path",
        "/docs",
        "--output",
        cli_dir.to_str().expect("cli output dir UTF-8"),
    ]);
    let cli_report: TreeExportReport =
        snow_json(&cli_args, "snow export --tree main --virtual-path /docs").await;
    assert_eq!(cli_report.tree_key, tree_key);
    assert_eq!(cli_report.entries_exported, 2);
    assert_eq!(
        fs::read(cli_dir.join("import/sub/dep/nested/child.txt")).expect("read CLI tree child.txt"),
        child_content
    );

    // Overlapping tree entries (/a and /a/b) are rejected cleanly.
    let overlap_tree = client
        .create_tree(&CreateTreeRequest {
            tree_id: "overlap".to_string(),
            name: "overlap".to_string(),
            parent_id: None,
            compression: TreeCompression::None,
            timestamp: None,
            entries: BTreeMap::from([
                ("/a".to_string(), parent_import.snow_path.clone()),
                ("/a/b".to_string(), other_import.snow_path.clone()),
            ]),
        })
        .await
        .expect("create overlap tree");
    let overlap_dir = artifacts.path().join("overlap_export");
    let overlap_err = export_tree(&client, overlap_tree.tree_key.as_str(), None, &overlap_dir)
        .await
        .expect_err("overlapping tree entries must be rejected");
    assert!(
        matches!(overlap_err, FsError::Validation(_)),
        "unexpected overlap error: {overlap_err:?}"
    );

    // Missing virtual path prefix is a clear error.
    let missing_dir = artifacts.path().join("missing_export");
    let missing_err = export_tree(&client, "main", Some("/does-not-exist"), &missing_dir)
        .await
        .expect_err("missing prefix must be rejected");
    assert!(
        matches!(missing_err, FsError::Validation(_)),
        "unexpected missing-prefix error: {missing_err:?}"
    );

    env.server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_on_demand_fs_tree_cache_lookup_with_fresh_sidecar() {
    let harness = SeaweedFsHarness::start().await;
    let bucket = unique_bucket("tree-cache");
    let (_s3, store) = setup_store(&harness, &bucket, 20).await;
    let payload = b"on-demand fs_tree_cache SeaweedFS payload\n".to_vec();
    let blob_key = BlobKey::from_bytes(&payload);
    store
        .put_blob_with_key(&blob_key, Bytes::from(payload.clone()))
        .await
        .expect("put blob");
    let manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: "cached-object".to_string(),
        contents: BTreeMap::from([(
            "cached-object.bin".to_string(),
            ContentEntry::File {
                blob: blob_key,
                size: payload.len() as u64,
                metadata: NodeMetadata {
                    mode: 0o644,
                    ..NodeMetadata::default()
                },
            },
        )]),
        references: BTreeMap::new(),
        metadata: NodeMetadata {
            mode: 0o755,
            ..NodeMetadata::default()
        },
    };
    let put = store
        .put_manifest(&manifest)
        .await
        .expect("put manifest directly in store");
    let snow_path = put.snow_path;
    let tree = FsTree {
        header: FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: "main".to_string(),
            name: "main".to_string(),
            parent_id: None,
            timestamp: Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap(),
            compression: TreeCompression::None,
        },
        entries: BTreeMap::from([("/docs/cached".to_string(), snow_path.clone())]),
    };
    let tree_key = store.put_tree(&tree).await.expect("put tree").tree_key;
    store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .expect("pin main tree");

    let artifacts = tempfile::tempdir().expect("artifacts temp dir");
    let sidecar_path = artifacts.path().join("fresh-sidecar.sqlite");
    let sidecar = SidecarDb::open(&sidecar_path).expect("open fresh sidecar");
    assert!(
        sidecar
            .list_cached_tree_keys()
            .expect("list cached keys")
            .is_empty(),
        "fresh sidecar must start with no cached trees"
    );
    let env = start_server(Arc::clone(&store), Some(sidecar.clone()), false).await;
    let http_endpoint = format!("http://{}", env.server.http_addr);
    let client = SnowClient::new(
        ClientConfig::new(http_endpoint.clone()).with_protocol(ProtocolMode::Http1),
    )
    .expect("build HTTP/1.1 client");

    // Lookup on an empty sidecar loads the active pinned tree from SeaweedFS on demand.
    let locations = client
        .lookup_trees(&snow_path)
        .await
        .expect("lookup trees on demand");
    assert!(
        locations
            .iter()
            .any(|location| location.tree_key == tree_key
                && location.virtual_path == "/docs/cached"
                && location.snow_path == snow_path),
        "expected on-demand cached location, got {locations:?}"
    );
    assert!(sidecar
        .has_cached_tree(&tree_key)
        .expect("has_cached_tree after lookup"));
    assert!(sidecar
        .list_cached_tree_keys()
        .expect("list cached keys")
        .contains(&tree_key));

    // CLI tree list / tree cache / sidecar lookup exercise the new commands.
    let list_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "tree",
        "list",
    ]);
    let flake: SnowFlake = snow_json(&list_args, "snow tree list").await;
    assert!(flake.pinned_trees.contains_key("main"));

    let cache_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "tree",
        "cache",
        tree_key.as_str(),
    ]);
    let cache_response: CacheTreesResponse = snow_json(&cache_args, "snow tree cache").await;
    assert_eq!(cache_response.cached_tree_keys, vec![tree_key.clone()]);

    let lookup_args = strings(&[
        "--endpoint",
        &http_endpoint,
        "--protocol",
        "http1",
        "--json",
        "sidecar",
        "lookup",
        snow_path.as_str(),
    ]);
    let cli_locations: Vec<CachedTreeLocation> =
        snow_json(&lookup_args, "snow sidecar lookup").await;
    assert!(cli_locations.iter().any(|location| {
        location.tree_key == tree_key && location.virtual_path == "/docs/cached"
    }));

    env.server.shutdown().await;
}
