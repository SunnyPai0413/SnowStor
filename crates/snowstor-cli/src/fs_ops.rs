//! Local filesystem import/export with POSIX metadata, hardlinks, symlinks,
//! extended attributes, and passive sidecar cue capture.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::CString;
use std::fs::{self, File};
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use base64::Engine as _;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use snowstor_api::dto::{
    CommittedObjectRecord, CreateTreeRequest, DeriveObjectRequest, PassiveCueInput,
};
use snowstor_core::{
    validate_relative_path, validate_virtual_path, BlobKey, ContentEntry, Manifest, NodeMetadata,
    Sha256Hex, SnowFlake, SnowPath, TreeCompression, TreeKey, SCHEMA_VERSION,
};
use snowstor_sidecar::SidecarDb;
use thiserror::Error;

use crate::client::{ClientError, SnowClient};

/// Errors produced by filesystem import/export operations.
#[derive(Debug, Error)]
pub enum FsError {
    /// REST client failure.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// Local SQLite sidecar failure.
    #[error(transparent)]
    Sidecar(#[from] snowstor_sidecar::SidecarError),
    /// Filesystem I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Core model validation failure.
    #[error("core error: {0}")]
    Core(#[from] snowstor_core::CoreError),
    /// Semantic validation failure.
    #[error("validation error: {0}")]
    Validation(String),
    /// Unsafe path traversal or symlink escape attempt.
    #[error("unsafe path rejected: {0}")]
    UnsafePath(String),
    /// Integrity mismatch detected during import/export.
    #[error("integrity error: {0}")]
    Integrity(String),
    /// Serialization failure.
    #[error("serialization error: {0}")]
    Serialization(String),
}

/// Convenience result alias for filesystem operations.
pub type FsResult<T> = Result<T, FsError>;

/// Options controlling [`import_path`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportOptions {
    /// Local file or directory to import.
    pub path: PathBuf,
    /// Optional manifest display name; defaults to the source basename.
    pub name: Option<String>,
    /// Whether to directly pin the imported object in the active flake.
    pub pin: bool,
    /// Optional tree identifier to create/advance with the imported object.
    pub tree_id: Option<String>,
    /// Virtual path inside `tree_id`; defaults to `/<name>`.
    pub virtual_path: Option<String>,
    /// Compression mode for the created tree snapshot.
    pub compression: TreeCompression,
    /// Optional local SQLite sidecar path for passive cues/committed records.
    pub sqlite_path: Option<PathBuf>,
    /// Relative path -> child snow path references to attach to the manifest.
    #[serde(default)]
    pub references: BTreeMap<String, SnowPath>,
}

impl ImportOptions {
    /// Create import options with defaults for `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            name: None,
            pin: false,
            tree_id: None,
            virtual_path: None,
            compression: TreeCompression::None,
            sqlite_path: None,
            references: BTreeMap::new(),
        }
    }
}

/// Result of an [`import_path`] operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportResult {
    /// Content-addressed snow path of the imported object.
    pub snow_path: SnowPath,
    /// Manifest display name.
    pub name: String,
    /// Persisted S3 key of the manifest.
    pub manifest_key: String,
    /// Canonical manifest digest.
    pub digest: Sha256Hex,
    /// The submitted manifest.
    pub manifest: Manifest,
    /// Total logical bytes across regular file entries.
    pub total_bytes: u64,
    /// Number of regular file entries.
    pub file_count: usize,
    /// Number of directory entries.
    pub directory_count: usize,
    /// Number of symlink entries.
    pub symlink_count: usize,
    /// Number of hardlink entries.
    pub hardlink_count: usize,
    /// Number of blobs that already existed (deduplicated).
    pub deduplicated_blobs: usize,
    /// Number of blobs uploaded.
    pub uploaded_blobs: usize,
    /// Created/updated tree identifier, when attached to a tree.
    pub tree_id: Option<String>,
    /// Created tree snapshot key, when attached to a tree.
    pub tree_key: Option<TreeKey>,
    /// Resulting flake generation after pin/tree operations, when any.
    pub flake_generation: Option<u64>,
    /// Whether the object was directly pinned.
    pub pinned_object: bool,
    /// Captured passive cue.
    pub cue: PassiveCueInput,
    /// Non-fatal warnings collected during import.
    pub warnings: Vec<String>,
}

/// Options controlling [`derive_path`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeriveOptions {
    /// Optional manifest display name; defaults to the source basename.
    #[serde(default)]
    pub name: Option<String>,
    /// Optional subset of pinned tree identifiers to update during cascade.
    #[serde(default)]
    pub tree_ids: Option<Vec<String>>,
    /// Relative path -> child snow path references to attach to the manifest.
    #[serde(default)]
    pub references: BTreeMap<String, SnowPath>,
    /// Optional local SQLite sidecar path for passive cues/committed records.
    #[serde(default)]
    pub sqlite_path: Option<PathBuf>,
}

impl DeriveOptions {
    /// Create derive options with defaults.
    pub fn new() -> Self {
        Self::default()
    }
}

/// Result of a [`derive_path`] operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeriveResult {
    /// Previous snow path that was updated.
    pub old_path: SnowPath,
    /// Newly derived snow path for the updated manifest.
    pub new_path: SnowPath,
    /// Manifest display name.
    pub name: String,
    /// Persisted S3 key of the new manifest.
    pub manifest_key: String,
    /// Canonical manifest digest.
    pub digest: Sha256Hex,
    /// The submitted replacement manifest.
    pub manifest: Manifest,
    /// Total logical bytes across regular file entries.
    pub total_bytes: u64,
    /// Number of regular file entries.
    pub file_count: usize,
    /// Number of directory entries.
    pub directory_count: usize,
    /// Number of symlink entries.
    pub symlink_count: usize,
    /// Number of hardlink entries.
    pub hardlink_count: usize,
    /// Number of blobs that already existed (deduplicated).
    pub deduplicated_blobs: usize,
    /// Number of blobs uploaded.
    pub uploaded_blobs: usize,
    /// Newly derived ancestor manifests (`old_ancestor -> new_ancestor`).
    pub derived_objects: BTreeMap<SnowPath, SnowPath>,
    /// Newly persisted tree keys for trees whose entries were rewritten.
    pub updated_trees: BTreeMap<String, TreeKey>,
    /// Committed active flake after the cascade.
    pub flake: SnowFlake,
    /// Generation of the committed active flake.
    pub flake_generation: u64,
    /// Captured passive cue for the derived object.
    pub cue: PassiveCueInput,
    /// Non-fatal warnings collected during derive.
    pub warnings: Vec<String>,
}

/// Result of an [`export_tree`] operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TreeExportReport {
    /// Exported tree key.
    pub tree_key: TreeKey,
    /// Optional virtual path prefix filter used for the export.
    pub virtual_path_prefix: Option<String>,
    /// Output root directory.
    pub output_dir: PathBuf,
    /// Number of tree entries exported.
    pub entries_exported: usize,
    /// Number of regular files written.
    pub files_written: usize,
    /// Number of directories created.
    pub directories_created: usize,
    /// Number of symlinks created.
    pub symlinks_created: usize,
    /// Number of hardlinks created.
    pub hardlinks_created: usize,
    /// Number of `user.*` extended attributes restored.
    pub xattrs_restored: usize,
    /// Metadata fields skipped due to insufficient privileges or unsupported features.
    pub unprivileged_metadata_skipped: Vec<String>,
    /// Non-fatal warnings.
    pub warnings: Vec<String>,
}

/// Result of an export operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportReport {
    /// Exported snow path.
    pub snow_path: SnowPath,
    /// Output root directory.
    pub output_dir: PathBuf,
    /// Number of regular files written.
    pub files_written: usize,
    /// Number of directories created.
    pub directories_created: usize,
    /// Number of symlinks created.
    pub symlinks_created: usize,
    /// Number of hardlinks created.
    pub hardlinks_created: usize,
    /// Number of `user.*` extended attributes restored.
    pub xattrs_restored: usize,
    /// Metadata fields skipped due to insufficient privileges or unsupported features.
    pub unprivileged_metadata_skipped: Vec<String>,
    /// Non-fatal warnings.
    pub warnings: Vec<String>,
}

/// Maximum number of entries produced while expanding a composite export.
pub const MAX_EXPORT_ENTRIES: usize = 100_000;
/// Maximum total bytes across all expanded relative paths during an export.
pub const MAX_EXPORT_PATH_BYTES: usize = 64 * 1024 * 1024;

/// Import a local file or directory into SnowStor and optionally pin/attach it.
pub async fn import_path(client: &SnowClient, options: &ImportOptions) -> FsResult<ImportResult> {
    let built = build_and_upload_manifest(
        client,
        &options.path,
        options.name.as_deref(),
        &options.references,
    )
    .await?;
    let BuiltManifest {
        snow_path,
        manifest_key,
        digest,
        manifest,
        name,
        total_bytes,
        file_count,
        directory_count,
        symlink_count,
        hardlink_count,
        deduplicated_blobs,
        uploaded_blobs,
    } = built;

    let cue = build_passive_cue(&manifest, &snow_path, &options.path, total_bytes);

    let mut warnings = Vec::new();
    let mut tree_key = None;
    let mut tree_id_out = None;
    let mut flake_generation = None;
    let mut pinned_object = false;

    if let Some(tree_id) = &options.tree_id {
        let flake_response = client.get_flake().await?;
        let mut entries = BTreeMap::new();
        let mut parent_id = None;
        let mut tree_name = tree_id.clone();
        if let Some(pinned) = flake_response.flake.pinned_trees.get(tree_id) {
            let existing_tree = client.get_tree(&pinned.tree_key).await?;
            entries = existing_tree.entries;
            parent_id = Some(pinned.tree_key.as_str().to_string());
            tree_name = existing_tree.header.name;
        }
        let virtual_path = match &options.virtual_path {
            Some(path) => {
                validate_virtual_path(path)?;
                path.clone()
            }
            None => format!("/{name}"),
        };
        validate_virtual_path(&virtual_path)?;
        entries.insert(virtual_path, snow_path.clone());

        let request = CreateTreeRequest {
            tree_id: tree_id.clone(),
            name: tree_name,
            parent_id,
            compression: options.compression,
            timestamp: None,
            entries,
        };
        let tree_result = client.create_tree(&request).await?;
        let flake = client
            .pin_tree(
                tree_id,
                flake_response.flake.generation,
                &tree_result.tree_key,
            )
            .await?;
        tree_key = Some(tree_result.tree_key);
        tree_id_out = Some(tree_id.clone());
        flake_generation = Some(flake.generation);

        if options.pin {
            let pinned = client.pin_object(&snow_path, flake.generation).await?;
            flake_generation = Some(pinned.generation);
            pinned_object = true;
        }
    } else if options.pin {
        let flake_response = client.get_flake().await?;
        let flake = client
            .pin_object(&snow_path, flake_response.flake.generation)
            .await?;
        flake_generation = Some(flake.generation);
        pinned_object = true;
    }

    let committed = CommittedObjectRecord {
        snow_path: snow_path.clone(),
        name: name.clone(),
        total_bytes,
        committed_at: cue.uploaded_at,
    };
    record_sidecar_records(
        client,
        options.sqlite_path.as_deref(),
        &cue,
        &committed,
        &mut warnings,
    )
    .await;

    Ok(ImportResult {
        snow_path,
        name,
        manifest_key,
        digest,
        manifest,
        total_bytes,
        file_count,
        directory_count,
        symlink_count,
        hardlink_count,
        deduplicated_blobs,
        uploaded_blobs,
        tree_id: tree_id_out,
        tree_key,
        flake_generation,
        pinned_object,
        cue,
        warnings,
    })
}

/// Derive an updated object from a local file or directory and cascade the
/// replacement through referencing ancestors, `FsTree` snapshots, and the
/// active `SnowFlake`.
pub async fn derive_path(
    client: &SnowClient,
    old_snow_path: &SnowPath,
    source_path: &Path,
    options: &DeriveOptions,
) -> FsResult<DeriveResult> {
    let built = build_and_upload_manifest(
        client,
        source_path,
        options.name.as_deref(),
        &options.references,
    )
    .await?;
    let flake_response = client.get_flake().await?;
    let request = DeriveObjectRequest {
        manifest: built.manifest.clone(),
        expected_generation: flake_response.flake.generation,
        tree_ids: options.tree_ids.clone(),
    };
    let cascade = client.derive_object(old_snow_path, &request).await?;
    if cascade.new_path != built.snow_path {
        return Err(FsError::Integrity(format!(
            "server returned derived snow_path {} for manifest {}",
            cascade.new_path.as_str(),
            built.snow_path.as_str()
        )));
    }
    if cascade.old_path != *old_snow_path {
        return Err(FsError::Integrity(format!(
            "server returned old_path {} for requested object {}",
            cascade.old_path.as_str(),
            old_snow_path.as_str()
        )));
    }

    let cue = build_passive_cue(
        &built.manifest,
        &cascade.new_path,
        source_path,
        built.total_bytes,
    );
    let committed = CommittedObjectRecord {
        snow_path: cascade.new_path.clone(),
        name: built.name.clone(),
        total_bytes: built.total_bytes,
        committed_at: cue.uploaded_at,
    };
    let mut warnings = Vec::new();
    record_sidecar_records(
        client,
        options.sqlite_path.as_deref(),
        &cue,
        &committed,
        &mut warnings,
    )
    .await;

    let flake_generation = cascade.flake.generation;
    Ok(DeriveResult {
        old_path: cascade.old_path,
        new_path: cascade.new_path,
        name: built.name,
        manifest_key: built.manifest_key,
        digest: built.digest,
        manifest: built.manifest,
        total_bytes: built.total_bytes,
        file_count: built.file_count,
        directory_count: built.directory_count,
        symlink_count: built.symlink_count,
        hardlink_count: built.hardlink_count,
        deduplicated_blobs: built.deduplicated_blobs,
        uploaded_blobs: built.uploaded_blobs,
        derived_objects: cascade.derived_objects,
        updated_trees: cascade.updated_trees,
        flake: cascade.flake,
        flake_generation,
        cue,
        warnings,
    })
}

struct BuiltManifest {
    snow_path: SnowPath,
    manifest_key: String,
    digest: Sha256Hex,
    manifest: Manifest,
    name: String,
    total_bytes: u64,
    file_count: usize,
    directory_count: usize,
    symlink_count: usize,
    hardlink_count: usize,
    deduplicated_blobs: usize,
    uploaded_blobs: usize,
}

/// Scan a local file/directory, upload its blobs, construct the manifest, and
/// submit it via `POST /v1/objects`.
async fn build_and_upload_manifest(
    client: &SnowClient,
    source: &Path,
    name_override: Option<&str>,
    references: &BTreeMap<String, SnowPath>,
) -> FsResult<BuiltManifest> {
    for relative in references.keys() {
        validate_relative_path(relative).map_err(|err| {
            FsError::Validation(format!("invalid reference path {relative:?}: {err}"))
        })?;
    }
    let root_meta = fs::symlink_metadata(source)?;
    let default_name = source
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("import")
        .to_string();
    let name = name_override.map(str::to_string).unwrap_or(default_name);
    let node_metadata = metadata_to_node(&root_meta, source)?;
    let manifest_metadata = if root_meta.is_dir() {
        node_metadata.clone()
    } else {
        // A file/symlink import is mounted inside a synthetic root directory.
        NodeMetadata {
            uid: node_metadata.uid,
            gid: node_metadata.gid,
            mode: 0o755,
            mtime_ns: node_metadata.mtime_ns,
            atime_ns: node_metadata.atime_ns,
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        }
    };

    let mut contents: BTreeMap<String, ContentEntry> = BTreeMap::new();
    let mut total_bytes = 0u64;
    let mut file_count = 0usize;
    let mut directory_count = 0usize;
    let mut symlink_count = 0usize;
    let mut hardlink_count = 0usize;
    let mut deduplicated_blobs = 0usize;
    let mut uploaded_blobs = 0usize;
    let mut hardlink_seen: HashMap<(u64, u64), String> = HashMap::new();

    if root_meta.is_dir() {
        let mut relative_paths = Vec::new();
        collect_relative_paths(source, Path::new(""), &mut relative_paths)?;
        relative_paths.sort();

        for relative in relative_paths {
            let absolute = source.join(&relative);
            let relative_str = relative_path_string(&relative)?;
            validate_relative_path(&relative_str)?;
            let metadata = fs::symlink_metadata(&absolute)?;

            if metadata.is_dir() {
                contents.insert(
                    relative_str,
                    ContentEntry::Dir {
                        metadata: metadata_to_node(&metadata, &absolute)?,
                    },
                );
                directory_count += 1;
            } else if metadata.is_file() {
                let inode_key = (metadata.dev(), metadata.ino());
                if let Some(target) = hardlink_seen.get(&inode_key) {
                    let mut hardlink_metadata = metadata_to_node(&metadata, &absolute)?;
                    // Extended attributes and ACLs belong to the shared inode and
                    // are restored through the primary File entry.
                    hardlink_metadata.xattr.clear();
                    hardlink_metadata.acl.clear();
                    contents.insert(
                        relative_str,
                        ContentEntry::Hardlink {
                            hardlink_target: target.clone(),
                            metadata: hardlink_metadata,
                        },
                    );
                    hardlink_count += 1;
                } else {
                    let node_metadata = metadata_to_node(&metadata, &absolute)?;
                    let (blob, size, deduplicated, uploaded) =
                        import_file_blob(client, &absolute).await?;
                    if deduplicated {
                        deduplicated_blobs += 1;
                    }
                    if uploaded {
                        uploaded_blobs += 1;
                    }
                    hardlink_seen.insert(inode_key, relative_str.clone());
                    contents.insert(
                        relative_str,
                        ContentEntry::File {
                            blob,
                            size,
                            metadata: node_metadata,
                        },
                    );
                    total_bytes += size;
                    file_count += 1;
                }
            } else if metadata.file_type().is_symlink() {
                let target = fs::read_link(&absolute)?;
                let target_str = target
                    .to_str()
                    .ok_or_else(|| {
                        FsError::Validation(format!(
                            "symlink target is not valid UTF-8: {}",
                            absolute.display()
                        ))
                    })?
                    .to_string();
                contents.insert(
                    relative_str,
                    ContentEntry::Symlink {
                        symlink_target: target_str,
                        metadata: metadata_to_node(&metadata, &absolute)?,
                    },
                );
                symlink_count += 1;
            } else {
                return Err(FsError::Validation(format!(
                    "unsupported file type at {}",
                    absolute.display()
                )));
            }
        }
    } else if root_meta.is_file() {
        let relative_str = source
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                FsError::Validation(format!(
                    "source file has no valid UTF-8 file name: {}",
                    source.display()
                ))
            })?;
        validate_relative_path(&relative_str)?;
        let (blob, size, deduplicated, uploaded) = import_file_blob(client, source).await?;
        if deduplicated {
            deduplicated_blobs += 1;
        }
        if uploaded {
            uploaded_blobs += 1;
        }
        contents.insert(
            relative_str,
            ContentEntry::File {
                blob,
                size,
                metadata: node_metadata.clone(),
            },
        );
        total_bytes += size;
        file_count += 1;
    } else if root_meta.file_type().is_symlink() {
        let relative_str = source
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                FsError::Validation(format!(
                    "source symlink has no valid UTF-8 file name: {}",
                    source.display()
                ))
            })?;
        validate_relative_path(&relative_str)?;
        let target = fs::read_link(source)?;
        let target_str = target
            .to_str()
            .ok_or_else(|| {
                FsError::Validation(format!(
                    "symlink target is not valid UTF-8: {}",
                    source.display()
                ))
            })?
            .to_string();
        contents.insert(
            relative_str,
            ContentEntry::Symlink {
                symlink_target: target_str,
                metadata: node_metadata.clone(),
            },
        );
        symlink_count += 1;
    } else {
        return Err(FsError::Validation(format!(
            "unsupported source file type: {}",
            source.display()
        )));
    }

    let manifest = Manifest {
        schema_version: SCHEMA_VERSION,
        name: name.clone(),
        contents,
        references: references.clone(),
        metadata: manifest_metadata,
    };
    manifest.validate()?;
    let expected_snow_path = manifest.snow_path()?;
    let put_result = client.put_object(&manifest).await?;
    if put_result.snow_path != expected_snow_path {
        return Err(FsError::Integrity(format!(
            "server returned snow_path {} for manifest {}",
            put_result.snow_path.as_str(),
            expected_snow_path.as_str()
        )));
    }
    Ok(BuiltManifest {
        snow_path: put_result.snow_path,
        manifest_key: put_result.manifest_key,
        digest: put_result.digest,
        manifest,
        name,
        total_bytes,
        file_count,
        directory_count,
        symlink_count,
        hardlink_count,
        deduplicated_blobs,
        uploaded_blobs,
    })
}

fn build_passive_cue(
    manifest: &Manifest,
    snow_path: &SnowPath,
    source: &Path,
    total_bytes: u64,
) -> PassiveCueInput {
    let mtime_values: Vec<i64> = manifest
        .contents
        .values()
        .map(|entry| entry.metadata().mtime_ns)
        .collect();
    let (mtime_min_ns, mtime_max_ns) = if mtime_values.is_empty() {
        (
            Some(manifest.metadata.mtime_ns),
            Some(manifest.metadata.mtime_ns),
        )
    } else {
        (
            mtime_values.iter().min().copied(),
            mtime_values.iter().max().copied(),
        )
    };
    let original_abs_path = fs::canonicalize(source)
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|_| source.to_string_lossy().into_owned());
    PassiveCueInput {
        snow_path: snow_path.clone(),
        source_host: current_hostname(),
        original_abs_path,
        mtime_min_ns,
        mtime_max_ns,
        uploaded_at: Utc::now(),
        total_bytes,
    }
}

async fn record_sidecar_records(
    client: &SnowClient,
    sqlite_path: Option<&Path>,
    cue: &PassiveCueInput,
    committed: &CommittedObjectRecord,
    warnings: &mut Vec<String>,
) {
    if let Some(sqlite_path) = sqlite_path {
        match SidecarDb::open(sqlite_path) {
            Ok(db) => {
                if let Err(err) = db.record_passive_cue(cue) {
                    warnings.push(format!(
                        "local sidecar passive cue not recorded in {}: {err}",
                        sqlite_path.display()
                    ));
                }
                if let Err(err) = db.record_committed_object(committed) {
                    warnings.push(format!(
                        "local sidecar committed record not recorded in {}: {err}",
                        sqlite_path.display()
                    ));
                }
            }
            Err(err) => warnings.push(format!(
                "local sidecar database could not be opened at {}: {err}",
                sqlite_path.display()
            )),
        }
    }

    if let Err(err) = client.record_passive_cue(cue).await {
        if err.is_sidecar_disabled() {
            if sqlite_path.is_none() {
                warnings.push(
                    "passive cue not recorded: server sidecar is disabled and no --sqlite-path was provided"
                        .to_string(),
                );
            }
        } else {
            warnings.push(format!("remote sidecar cue not recorded: {err}"));
        }
    }
    if let Err(err) = client.record_committed_object(committed).await {
        if err.is_sidecar_disabled() {
            if sqlite_path.is_none() {
                warnings.push(
                    "committed record not recorded: server sidecar is disabled and no --sqlite-path was provided"
                        .to_string(),
                );
            }
        } else {
            warnings.push(format!(
                "remote sidecar committed record not recorded: {err}"
            ));
        }
    }
}

// -------------------------------------------------------------------------
// Import helpers
// -------------------------------------------------------------------------

fn collect_relative_paths(
    directory: &Path,
    relative_prefix: &Path,
    output: &mut Vec<PathBuf>,
) -> FsResult<()> {
    let mut entries: Vec<fs::DirEntry> = fs::read_dir(directory)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let relative = relative_prefix.join(entry.file_name());
        let absolute = entry.path();
        let metadata = fs::symlink_metadata(&absolute)?;
        output.push(relative.clone());
        if metadata.is_dir() {
            collect_relative_paths(&absolute, &relative, output)?;
        }
    }
    Ok(())
}

fn relative_path_string(relative: &Path) -> FsResult<String> {
    let text = relative.to_str().ok_or_else(|| {
        FsError::Validation(format!(
            "relative path is not valid UTF-8: {}",
            relative.display()
        ))
    })?;
    Ok(text.to_string())
}

async fn import_file_blob(
    client: &SnowClient,
    path: &Path,
) -> FsResult<(BlobKey, u64, bool, bool)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
    drop(file);
    let digest_hex = hex::encode(hasher.finalize());
    let blob_key = BlobKey::parse(&format!("sha256-{digest_hex}"))?;

    // Always upload through the verified conditional path. The server enforces
    // `If-None-Match: *` and, on 412, re-verifies the existing blob's digest,
    // so a same-size corrupted blob is detected rather than silently reused.
    let result = client.put_blob_file(&blob_key, path).await?;
    if result.blob_key != blob_key {
        return Err(FsError::Integrity(format!(
            "server returned blob key {} for {}",
            result.blob_key.as_str(),
            blob_key.as_str()
        )));
    }
    if result.size != size {
        return Err(FsError::Integrity(format!(
            "blob {} size mismatch: local file size {size}, server reported {}",
            blob_key.as_str(),
            result.size
        )));
    }
    Ok((blob_key, size, result.deduplicated, !result.deduplicated))
}

fn metadata_to_node(metadata: &fs::Metadata, path: &Path) -> FsResult<NodeMetadata> {
    let mtime_ns = timespec_to_ns(metadata.mtime(), metadata.mtime_nsec());
    let atime_ns = Some(timespec_to_ns(metadata.atime(), metadata.atime_nsec()));
    Ok(NodeMetadata {
        uid: metadata.uid(),
        gid: metadata.gid(),
        mode: metadata.mode() & 0o7777,
        mtime_ns,
        atime_ns,
        xattr: list_user_xattrs(path)?,
        acl: list_posix_acls(path)?,
    })
}

fn timespec_to_ns(seconds: i64, nanoseconds: i64) -> i64 {
    seconds
        .saturating_mul(1_000_000_000)
        .saturating_add(nanoseconds)
}

fn list_user_xattrs(path: &Path) -> FsResult<BTreeMap<String, String>> {
    let mut result = BTreeMap::new();
    let names = match xattr::list(path) {
        Ok(names) => names,
        Err(err) if is_xattr_unsupported(&err) => return Ok(result),
        Err(err) => return Err(FsError::Io(err)),
    };
    for name in names {
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with("user.") {
            continue;
        }
        match xattr::get(path, &name) {
            Ok(Some(value)) => {
                result.insert(
                    name_str.to_string(),
                    base64::engine::general_purpose::STANDARD.encode(value),
                );
            }
            Ok(None) => {}
            Err(err) if err.raw_os_error() == Some(libc::ENODATA) || is_xattr_unsupported(&err) => {
            }
            Err(err) => return Err(FsError::Io(err)),
        }
    }
    Ok(result)
}

fn list_posix_acls(path: &Path) -> FsResult<Vec<String>> {
    let mut result = Vec::new();
    for (xattr_name, label) in [
        ("system.posix_acl_access", "posix_acl_access"),
        ("system.posix_acl_default", "posix_acl_default"),
    ] {
        match xattr::get(path, xattr_name) {
            Ok(Some(value)) => {
                result.push(format!(
                    "{label}:{}",
                    base64::engine::general_purpose::STANDARD.encode(value)
                ));
            }
            Ok(None) => {}
            Err(err) if err.raw_os_error() == Some(libc::ENODATA) || is_xattr_unsupported(&err) => {
            }
            Err(err) => return Err(FsError::Io(err)),
        }
    }
    Ok(result)
}

fn current_hostname() -> String {
    let mut buffer = [0u8; 256];
    let rc = unsafe { libc::gethostname(buffer.as_mut_ptr().cast::<libc::c_char>(), buffer.len()) };
    if rc == 0 {
        let end = buffer
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(buffer.len());
        if let Ok(name) = std::str::from_utf8(&buffer[..end]) {
            if !name.is_empty() {
                return name.to_string();
            }
        }
    }
    std::env::var("HOSTNAME")
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

/// Verify that a manifest is structurally valid and derives exactly
/// `snow_path` (both digest and decoded name suffix).
fn verify_manifest_for_snow_path(manifest: &Manifest, snow_path: &SnowPath) -> FsResult<()> {
    manifest.validate()?;
    let actual = manifest.snow_path()?;
    if actual != *snow_path {
        return Err(FsError::Integrity(format!(
            "manifest {} does not match expected snow path {} (digest or name mismatch)",
            actual.as_str(),
            snow_path.as_str()
        )));
    }
    Ok(())
}

/// Fetch a manifest from the client, verify its digest and decoded name
/// against `snow_path`, and surface core validation failures as [`FsError::Core`].
async fn fetch_verified_manifest(client: &SnowClient, snow_path: &SnowPath) -> FsResult<Manifest> {
    let manifest = match client.get_object(snow_path).await {
        Ok(manifest) => manifest,
        Err(ClientError::Core(core)) => return Err(FsError::Core(core)),
        Err(err) => return Err(FsError::Client(err)),
    };
    verify_manifest_for_snow_path(&manifest, snow_path)?;
    Ok(manifest)
}

/// Fetch, verify, and export a snow object (including referenced children)
/// into `output_dir`.
pub async fn export_object(
    client: &SnowClient,
    snow_path: &SnowPath,
    output_dir: &Path,
) -> FsResult<ExportReport> {
    let manifest = fetch_verified_manifest(client, snow_path).await?;
    let root_fd = open_output_root(output_dir)?;
    export_manifest_to_root_fd(client, &manifest, &root_fd, output_dir).await
}

/// Fetch an `FsTree` snapshot (by persisted tree key or active flake tree id)
/// and export all matching entries into `output_dir`.
///
/// When `virtual_path_prefix` matches a single exact tree entry, that entry's
/// snow object is exported directly into `output_dir`. Otherwise each matching
/// entry is exported into `output_dir.join(relative_destination)` after
/// stripping the prefix (or the leading `/`) and rejecting any path traversal,
/// symlink escape, or overlapping ancestor/descendant destinations.
pub async fn export_tree(
    client: &SnowClient,
    tree_spec: &str,
    virtual_path_prefix: Option<&str>,
    output_dir: &Path,
) -> FsResult<TreeExportReport> {
    let tree_key = if tree_spec.starts_with("meta/trees/") {
        TreeKey::parse(tree_spec)
            .map_err(|err| FsError::Validation(format!("invalid tree key `{tree_spec}`: {err}")))?
    } else {
        let flake = client.get_flake().await?.flake;
        flake
            .pinned_trees
            .get(tree_spec)
            .map(|pinned| pinned.tree_key.clone())
            .ok_or_else(|| {
                FsError::Validation(format!(
                    "tree `{tree_spec}` is not pinned in the active SnowFlake"
                ))
            })?
    };
    let tree = client.get_tree(&tree_key).await?;

    let prefix = match virtual_path_prefix {
        Some(prefix) => {
            validate_virtual_path(prefix)?;
            Some(prefix)
        }
        None => None,
    };

    let mut selected: Vec<(String, SnowPath)> = Vec::new();
    match prefix {
        None => {
            for (virtual_path, snow_path) in &tree.entries {
                selected.push((virtual_path.clone(), snow_path.clone()));
            }
        }
        Some("/") => {
            for (virtual_path, snow_path) in &tree.entries {
                selected.push((virtual_path.clone(), snow_path.clone()));
            }
        }
        Some(prefix) => {
            let child_prefix = format!("{prefix}/");
            for (virtual_path, snow_path) in &tree.entries {
                if virtual_path == prefix || virtual_path.starts_with(&child_prefix) {
                    selected.push((virtual_path.clone(), snow_path.clone()));
                }
            }
            if selected.is_empty() {
                return Err(FsError::Validation(format!(
                    "no entries in tree {} match virtual path `{prefix}`",
                    tree_key.as_str()
                )));
            }
        }
    }
    if selected.is_empty() {
        if prefix.is_none() {
            // An empty tree with no virtual-path filter is a valid no-op that
            // still creates/verifies the output root.
            let _root_fd = open_output_root(output_dir)?;
            return Ok(TreeExportReport {
                tree_key,
                virtual_path_prefix: None,
                output_dir: output_dir.to_path_buf(),
                entries_exported: 0,
                files_written: 0,
                directories_created: 0,
                symlinks_created: 0,
                hardlinks_created: 0,
                xattrs_restored: 0,
                unprivileged_metadata_skipped: Vec::new(),
                warnings: Vec::new(),
            });
        }
        return Err(FsError::Validation(format!(
            "tree {} has no entries to export",
            tree_key.as_str()
        )));
    }

    // A root-mounted `/` entry cannot coexist with any other entry: both would
    // claim the same export root.
    if tree.entries.contains_key("/") && tree.entries.len() > 1 {
        return Err(FsError::Validation(format!(
            "overlapping virtual paths in tree {}: root mount `/` cannot coexist with other entries",
            tree_key.as_str()
        )));
    }

    validate_export_root_path(output_dir)?;
    // Open the output root exactly once; every destination is created and
    // opened strictly relative to this verified directory FD.
    let root_fd = open_output_root(output_dir)?;

    // Exact single-entry match exports the object's contents directly into
    // `output_dir` rather than nesting it under a synthetic directory.
    if let Some(prefix) = prefix {
        if prefix != "/" {
            if let Some(exact_snow_path) = tree.entries.get(prefix) {
                if selected.len() != 1 {
                    return Err(FsError::Validation(format!(
                        "overlapping virtual paths: exact entry `{prefix}` and descendant entries both match"
                    )));
                }
                let manifest = fetch_verified_manifest(client, exact_snow_path).await?;
                let export_report =
                    export_manifest_to_root_fd(client, &manifest, &root_fd, output_dir).await?;
                return Ok(tree_export_report_from(
                    tree_key,
                    Some(prefix.to_string()),
                    output_dir,
                    1,
                    export_report,
                ));
            }
        }
    }

    // A sole `/` root-mounted entry exports directly into the output root.
    if let Some(root_snow_path) = tree.entries.get("/") {
        let manifest = fetch_verified_manifest(client, root_snow_path).await?;
        let export_report =
            export_manifest_to_root_fd(client, &manifest, &root_fd, output_dir).await?;
        return Ok(tree_export_report_from(
            tree_key,
            prefix.map(str::to_string),
            output_dir,
            1,
            export_report,
        ));
    }

    let mut destinations: BTreeMap<String, SnowPath> = BTreeMap::new();
    for (virtual_path, snow_path) in selected {
        validate_virtual_path(&virtual_path).map_err(|err| {
            FsError::UnsafePath(format!("invalid tree virtual path {virtual_path:?}: {err}"))
        })?;
        let relative = match prefix {
            Some(prefix) if prefix != "/" => virtual_path
                .strip_prefix(prefix)
                .and_then(|rest| rest.strip_prefix('/'))
                .ok_or_else(|| {
                    FsError::UnsafePath(format!(
                        "virtual path {virtual_path:?} escapes prefix {prefix:?}"
                    ))
                })?,
            _ => virtual_path.strip_prefix('/').ok_or_else(|| {
                FsError::UnsafePath(format!("virtual path {virtual_path:?} is not absolute"))
            })?,
        };
        if relative.is_empty() {
            return Err(FsError::UnsafePath(format!(
                "empty relative destination for virtual path {virtual_path:?}"
            )));
        }
        validate_relative_path(relative).map_err(|err| {
            FsError::UnsafePath(format!(
                "unsafe relative destination {relative:?} for {virtual_path:?}: {err}"
            ))
        })?;
        if destinations
            .insert(relative.to_string(), snow_path)
            .is_some()
        {
            return Err(FsError::Validation(format!(
                "duplicate export destination `{relative}`"
            )));
        }
    }

    for relative in destinations.keys() {
        let descendant_prefix = format!("{relative}/");
        if let Some((other, _)) = destinations.range(descendant_prefix.clone()..).next() {
            if other.starts_with(&descendant_prefix) {
                return Err(FsError::Validation(format!(
                    "overlapping virtual paths: `{relative}` is an ancestor of `{other}`"
                )));
            }
        }
    }

    let mut report = TreeExportReport {
        tree_key,
        virtual_path_prefix: prefix.map(str::to_string),
        output_dir: output_dir.to_path_buf(),
        entries_exported: 0,
        files_written: 0,
        directories_created: 0,
        symlinks_created: 0,
        hardlinks_created: 0,
        xattrs_restored: 0,
        unprivileged_metadata_skipped: Vec::new(),
        warnings: Vec::new(),
    };
    for (relative, snow_path) in &destinations {
        let manifest = fetch_verified_manifest(client, snow_path).await?;
        let destination_fd =
            open_tree_destination_dir(root_fd.as_raw_fd(), output_dir, relative, &mut report)?;
        let destination_display = output_dir.join(relative);
        let export_report =
            export_manifest_to_root_fd(client, &manifest, &destination_fd, &destination_display)
                .await?;
        report.entries_exported += 1;
        report.files_written += export_report.files_written;
        report.directories_created += export_report.directories_created;
        report.symlinks_created += export_report.symlinks_created;
        report.hardlinks_created += export_report.hardlinks_created;
        report.xattrs_restored += export_report.xattrs_restored;
        report
            .unprivileged_metadata_skipped
            .extend(export_report.unprivileged_metadata_skipped);
        report.warnings.extend(export_report.warnings);
    }
    Ok(report)
}

fn tree_export_report_from(
    tree_key: TreeKey,
    virtual_path_prefix: Option<String>,
    output_dir: &Path,
    entries_exported: usize,
    export_report: ExportReport,
) -> TreeExportReport {
    TreeExportReport {
        tree_key,
        virtual_path_prefix,
        output_dir: output_dir.to_path_buf(),
        entries_exported,
        files_written: export_report.files_written,
        directories_created: export_report.directories_created,
        symlinks_created: export_report.symlinks_created,
        hardlinks_created: export_report.hardlinks_created,
        xattrs_restored: export_report.xattrs_restored,
        unprivileged_metadata_skipped: export_report.unprivileged_metadata_skipped,
        warnings: export_report.warnings,
    }
}

fn validate_export_root_path(output_dir: &Path) -> FsResult<()> {
    if output_dir.as_os_str().is_empty() {
        return Err(FsError::Validation(
            "output directory path is empty".to_string(),
        ));
    }
    for component in output_dir.components() {
        if matches!(component, std::path::Component::ParentDir) {
            return Err(FsError::UnsafePath(format!(
                "output directory path contains `..`: {}",
                output_dir.display()
            )));
        }
    }
    Ok(())
}

/// Create the complete relative destination chain for a tree entry strictly
/// relative to `root_fd` using `mkdirat` + `openat(O_NOFOLLOW | O_DIRECTORY)`.
///
/// Intermediate directories may be shared with other entries (but are still
/// opened without following symlinks); the final target directory must be
/// newly created so pre-existing conflicting content can never be reused.
fn open_tree_destination_dir(
    root_fd: RawFd,
    output_dir: &Path,
    relative: &str,
    report: &mut TreeExportReport,
) -> FsResult<OwnedFd> {
    validate_relative_path(relative)
        .map_err(|err| FsError::UnsafePath(format!("invalid relative path {relative:?}: {err}")))?;
    let mut current = dup_fd(root_fd)?;
    let mut display = output_dir.to_path_buf();
    let segments: Vec<&str> = relative.split('/').collect();
    for (index, segment) in segments.iter().enumerate() {
        display.push(segment);
        let is_final = index + 1 == segments.len();
        if !is_final {
            current = open_child_dir_counted(
                current.as_raw_fd(),
                segment,
                true,
                &mut report.directories_created,
                &display,
            )?;
            continue;
        }
        let c_seg = cstring_segment(segment)?;
        let rc = unsafe { libc::mkdirat(current.as_raw_fd(), c_seg.as_ptr(), 0o755) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::EEXIST) => Err(FsError::UnsafePath(format!(
                    "refusing to export into pre-existing destination directory {}",
                    display.display()
                ))),
                _ => Err(FsError::Io(err)),
            };
        }
        report.directories_created += 1;
        let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let raw = unsafe { libc::openat(current.as_raw_fd(), c_seg.as_ptr(), flags) };
        if raw < 0 {
            let err = std::io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ELOOP) => Err(FsError::UnsafePath(format!(
                    "refusing to follow pre-existing symlink at {}",
                    display.display()
                ))),
                Some(libc::ENOTDIR) => Err(FsError::UnsafePath(format!(
                    "expected directory at {} (non-directory or symlink in the way)",
                    display.display()
                ))),
                _ => Err(FsError::Io(err)),
            };
        }
        current = unsafe { OwnedFd::from_raw_fd(raw) };
    }
    Ok(current)
}

/// Export a pre-fetched manifest and all of its referenced child objects into
/// an already-open, already-verified root directory FD.
async fn export_manifest_to_root_fd(
    client: &SnowClient,
    manifest: &Manifest,
    root_fd: &OwnedFd,
    root_display: &Path,
) -> FsResult<ExportReport> {
    manifest.validate()?;
    let snow_path = manifest.snow_path()?;

    let mut entries: BTreeMap<String, ContentEntry> = BTreeMap::new();
    let mut claims: BTreeMap<String, ClaimKind> = BTreeMap::new();
    collect_manifest_tree(client, &snow_path, manifest, "", &mut entries, &mut claims).await?;
    validate_claims(&claims)?;

    for (relative, entry) in &entries {
        validate_relative_path(relative).map_err(|err| {
            FsError::UnsafePath(format!("invalid manifest path {relative:?}: {err}"))
        })?;
        if let ContentEntry::Hardlink {
            hardlink_target, ..
        } = entry
        {
            validate_relative_path(hardlink_target).map_err(|err| {
                FsError::UnsafePath(format!(
                    "invalid hardlink target {hardlink_target:?}: {err}"
                ))
            })?;
            if !matches!(
                entries.get(hardlink_target),
                Some(ContentEntry::File { .. })
            ) {
                return Err(FsError::Validation(format!(
                    "hardlink {relative} target {hardlink_target} is not a file entry"
                )));
            }
        }
    }

    let mut report = ExportReport {
        snow_path,
        output_dir: root_display.to_path_buf(),
        files_written: 0,
        directories_created: 0,
        symlinks_created: 0,
        hardlinks_created: 0,
        xattrs_restored: 0,
        unprivileged_metadata_skipped: Vec::new(),
        warnings: Vec::new(),
    };

    export_entries(
        client,
        root_display,
        root_fd.as_raw_fd(),
        &entries,
        &mut report,
    )
    .await?;

    restore_root_metadata(
        root_fd.as_raw_fd(),
        &manifest.metadata,
        &root_display.display().to_string(),
        &mut report,
    )?;

    Ok(report)
}

/// Export a pre-fetched manifest and all of its referenced child objects into
/// `output_dir` after validation.
pub async fn export_manifest(
    client: &SnowClient,
    snow_path: &SnowPath,
    manifest: &Manifest,
    output_dir: &Path,
) -> FsResult<ExportReport> {
    verify_manifest_for_snow_path(manifest, snow_path)?;
    let root_fd = open_output_root(output_dir)?;
    export_manifest_to_root_fd(client, manifest, &root_fd, output_dir).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimKind {
    Dir,
    NonDir,
}

struct ReferenceFrame {
    snow_path: SnowPath,
    mount_prefix: String,
    references: Vec<(String, SnowPath)>,
    next_index: usize,
}

#[derive(Debug, Default)]
struct ExpansionBudget {
    path_bytes: usize,
}

impl ExpansionBudget {
    fn account_path(&mut self, path: &str) -> FsResult<()> {
        let Some(total) = self.path_bytes.checked_add(path.len()) else {
            return Err(FsError::Validation(format!(
                "export expansion exceeds MAX_EXPORT_PATH_BYTES ({MAX_EXPORT_PATH_BYTES} bytes)"
            )));
        };
        self.path_bytes = total;
        if self.path_bytes > MAX_EXPORT_PATH_BYTES {
            return Err(FsError::Validation(format!(
                "export expansion exceeds MAX_EXPORT_PATH_BYTES ({MAX_EXPORT_PATH_BYTES} bytes)"
            )));
        }
        Ok(())
    }

    fn check_entry_count(&self, entry_count: usize) -> FsResult<()> {
        if entry_count >= MAX_EXPORT_ENTRIES {
            return Err(FsError::Validation(format!(
                "export expansion exceeds MAX_EXPORT_ENTRIES ({MAX_EXPORT_ENTRIES} entries)"
            )));
        }
        Ok(())
    }
}

fn insert_entry(
    entries: &mut BTreeMap<String, ContentEntry>,
    path: String,
    entry: ContentEntry,
    budget: &ExpansionBudget,
) -> FsResult<()> {
    if entries.contains_key(&path) {
        return Err(FsError::Validation(format!(
            "manifest path collision at {path}"
        )));
    }
    budget.check_entry_count(entries.len())?;
    entries.insert(path, entry);
    Ok(())
}

async fn collect_manifest_tree(
    client: &SnowClient,
    root_snow_path: &SnowPath,
    root_manifest: &Manifest,
    root_mount_prefix: &str,
    entries: &mut BTreeMap<String, ContentEntry>,
    claims: &mut BTreeMap<String, ClaimKind>,
) -> FsResult<()> {
    let mut budget = ExpansionBudget::default();
    let mut manifest_cache: HashMap<SnowPath, Arc<Manifest>> = HashMap::new();
    manifest_cache.insert(root_snow_path.clone(), Arc::new(root_manifest.clone()));

    if !root_mount_prefix.is_empty() {
        claim_path(root_mount_prefix, ClaimKind::Dir, claims, &mut budget)?;
        insert_entry(
            entries,
            root_mount_prefix.to_string(),
            ContentEntry::Dir {
                metadata: root_manifest.metadata.clone(),
            },
            &budget,
        )?;
    }
    claim_manifest_entries(
        root_manifest,
        root_mount_prefix,
        entries,
        claims,
        &mut budget,
    )?;

    let mut active: BTreeSet<SnowPath> = BTreeSet::new();
    active.insert(root_snow_path.clone());
    let mut stack = vec![ReferenceFrame {
        snow_path: root_snow_path.clone(),
        mount_prefix: root_mount_prefix.to_string(),
        references: root_manifest
            .references
            .iter()
            .map(|(relative, child)| (relative.clone(), child.clone()))
            .collect(),
        next_index: 0,
    }];

    loop {
        let next = {
            let Some(frame) = stack.last_mut() else {
                break;
            };
            if frame.next_index >= frame.references.len() {
                None
            } else {
                let item = frame.references[frame.next_index].clone();
                frame.next_index += 1;
                Some((frame.mount_prefix.clone(), item))
            }
        };
        let Some((parent_mount_prefix, (reference_relative, child_snow_path))) = next else {
            let finished = stack.pop().expect("stack is non-empty");
            active.remove(&finished.snow_path);
            continue;
        };

        if active.contains(&child_snow_path) {
            return Err(FsError::Validation(format!(
                "manifest reference cycle detected at {}",
                child_snow_path.as_str()
            )));
        }

        let child_mount_prefix = join_relative(&parent_mount_prefix, &reference_relative)?;
        let child_manifest = if let Some(cached) = manifest_cache.get(&child_snow_path) {
            Arc::clone(cached)
        } else {
            let fetched = fetch_verified_manifest(client, &child_snow_path).await?;
            let cached = Arc::new(fetched);
            manifest_cache.insert(child_snow_path.clone(), Arc::clone(&cached));
            cached
        };

        claim_path(&child_mount_prefix, ClaimKind::Dir, claims, &mut budget)?;
        insert_entry(
            entries,
            child_mount_prefix.clone(),
            ContentEntry::Dir {
                metadata: child_manifest.metadata.clone(),
            },
            &budget,
        )?;
        claim_manifest_entries(
            child_manifest.as_ref(),
            &child_mount_prefix,
            entries,
            claims,
            &mut budget,
        )?;

        active.insert(child_snow_path.clone());
        stack.push(ReferenceFrame {
            snow_path: child_snow_path,
            mount_prefix: child_mount_prefix,
            references: child_manifest
                .references
                .iter()
                .map(|(relative, child)| (relative.clone(), child.clone()))
                .collect(),
            next_index: 0,
        });
    }

    Ok(())
}

fn claim_path(
    path: &str,
    kind: ClaimKind,
    claims: &mut BTreeMap<String, ClaimKind>,
    budget: &mut ExpansionBudget,
) -> FsResult<()> {
    validate_relative_path(path)
        .map_err(|err| FsError::UnsafePath(format!("invalid relative path {path:?}: {err}")))?;
    if claims.contains_key(path) {
        return Err(FsError::Validation(format!(
            "manifest path collision at {path}"
        )));
    }
    budget.account_path(path)?;
    claims.insert(path.to_string(), kind);
    Ok(())
}

fn claim_manifest_entries(
    manifest: &Manifest,
    mount_prefix: &str,
    entries: &mut BTreeMap<String, ContentEntry>,
    claims: &mut BTreeMap<String, ClaimKind>,
    budget: &mut ExpansionBudget,
) -> FsResult<()> {
    for (relative, entry) in &manifest.contents {
        validate_relative_path(relative).map_err(|err| {
            FsError::UnsafePath(format!("invalid manifest path {relative:?}: {err}"))
        })?;
        let joined = join_relative(mount_prefix, relative)?;
        let kind = if matches!(entry, ContentEntry::Dir { .. }) {
            ClaimKind::Dir
        } else {
            ClaimKind::NonDir
        };
        claim_path(&joined, kind, claims, budget)?;
        let mapped_entry = match entry {
            ContentEntry::Hardlink {
                hardlink_target,
                metadata,
            } => ContentEntry::Hardlink {
                hardlink_target: join_relative(mount_prefix, hardlink_target)?,
                metadata: metadata.clone(),
            },
            other => other.clone(),
        };
        insert_entry(entries, joined, mapped_entry, budget)?;
    }
    Ok(())
}

fn validate_claims(claims: &BTreeMap<String, ClaimKind>) -> FsResult<()> {
    for (path, kind) in claims {
        let segments: Vec<&str> = path.split('/').collect();
        let mut prefix = String::new();
        for segment in segments.iter().take(segments.len().saturating_sub(1)) {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(segment);
            if let Some(ClaimKind::NonDir) = claims.get(&prefix) {
                return Err(FsError::Validation(format!(
                    "manifest path collision: {path} traverses non-directory {prefix}"
                )));
            }
        }
        if *kind == ClaimKind::NonDir {
            let descendant_prefix = format!("{path}/");
            if let Some((other, _)) = claims.range(descendant_prefix.clone()..).next() {
                if other.starts_with(descendant_prefix.as_str()) {
                    return Err(FsError::Validation(format!(
                        "manifest path collision: {path} is an ancestor of {other}"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn join_relative(prefix: &str, relative: &str) -> FsResult<String> {
    validate_relative_path(relative)
        .map_err(|err| FsError::UnsafePath(format!("invalid relative path {relative:?}: {err}")))?;
    let joined = if prefix.is_empty() {
        relative.to_string()
    } else {
        format!("{prefix}/{relative}")
    };
    validate_relative_path(&joined)
        .map_err(|err| FsError::UnsafePath(format!("invalid joined path {joined:?}: {err}")))?;
    Ok(joined)
}

async fn export_entries(
    client: &SnowClient,
    output_dir: &Path,
    root_fd: RawFd,
    entries: &BTreeMap<String, ContentEntry>,
    report: &mut ExportReport,
) -> FsResult<()> {
    // 1. Directories first (shallowest to deepest).
    let mut directories: Vec<&String> = entries
        .iter()
        .filter_map(|(relative, entry)| match entry {
            ContentEntry::Dir { .. } => Some(relative),
            _ => None,
        })
        .collect();
    directories.sort_by(|left, right| {
        left.matches('/')
            .count()
            .cmp(&right.matches('/').count())
            .then_with(|| left.cmp(right))
    });
    for relative in directories {
        let _dir = open_dir_chain(root_fd, relative, true, report, output_dir)?;
    }

    let hardlink_targets: BTreeSet<String> = entries
        .values()
        .filter_map(|entry| match entry {
            ContentEntry::Hardlink {
                hardlink_target, ..
            } => Some(hardlink_target.clone()),
            _ => None,
        })
        .collect();

    // All temporary files live in a private 0700 staging directory inside the
    // output root so they remain on the same filesystem for atomic hard links.
    let mut staging = StagingDir::create(root_fd, output_dir)?;

    // 2. Regular files, streamed into exclusive staging temp files, verified,
    // metadata-restored on the open FD, and only then linked into place.
    let mut files: Vec<(&String, &BlobKey, u64, &NodeMetadata)> = entries
        .iter()
        .filter_map(|(relative, entry)| match entry {
            ContentEntry::File {
                blob,
                size,
                metadata,
            } => Some((relative, blob, *size, metadata)),
            _ => None,
        })
        .collect();
    files.sort_by(|left, right| left.0.cmp(right.0));
    let mut retained_files: HashMap<String, RetainedFile> = HashMap::new();
    for (relative, blob, expected_size, metadata) in files {
        let retain = hardlink_targets.contains(relative);
        if let Some(retained) = export_file(
            client,
            output_dir,
            root_fd,
            &mut staging,
            relative,
            blob,
            expected_size,
            metadata,
            retain,
            report,
        )
        .await?
        {
            retained_files.insert(relative.clone(), retained);
        }
    }

    // 3. Hardlinks, linked directly from the verified open target inode.
    let mut hardlinks: Vec<(&String, &String)> = entries
        .iter()
        .filter_map(|(relative, entry)| match entry {
            ContentEntry::Hardlink {
                hardlink_target, ..
            } => Some((relative, hardlink_target)),
            _ => None,
        })
        .collect();
    hardlinks.sort_by(|left, right| left.0.cmp(right.0));
    for (relative, hardlink_target) in hardlinks {
        export_hardlink(
            output_dir,
            root_fd,
            &staging,
            &retained_files,
            relative,
            hardlink_target,
            report,
        )?;
    }
    for (relative, retained) in retained_files.drain() {
        let display = output_dir.join(&relative);
        staging.unlink_temp_verified(
            retained.file.as_raw_fd(),
            &retained.staging_name,
            &display,
        )?;
    }

    // 4. Symlinks, created without following targets.
    let mut symlinks: Vec<(&String, &String)> = entries
        .iter()
        .filter_map(|(relative, entry)| match entry {
            ContentEntry::Symlink { symlink_target, .. } => Some((relative, symlink_target)),
            _ => None,
        })
        .collect();
    symlinks.sort_by(|left, right| left.0.cmp(right.0));
    for (relative, symlink_target) in symlinks {
        export_symlink(output_dir, root_fd, relative, symlink_target, report)?;
    }

    // 5. Metadata restoration: symlinks only (regular file metadata is restored
    // on the verified open FD before publication and hardlinks share that
    // inode), then directories deepest-first.
    let mut symlink_entries: Vec<(&String, &ContentEntry)> = entries
        .iter()
        .filter(|(_, entry)| matches!(entry, ContentEntry::Symlink { .. }))
        .collect();
    symlink_entries.sort_by(|left, right| left.0.cmp(right.0));
    for (relative, entry) in symlink_entries {
        restore_entry_metadata(
            output_dir,
            root_fd,
            relative,
            entry.metadata(),
            true,
            report,
        )?;
    }

    let mut directory_entries: Vec<(&String, &ContentEntry)> = entries
        .iter()
        .filter(|(_, entry)| matches!(entry, ContentEntry::Dir { .. }))
        .collect();
    directory_entries.sort_by(|left, right| {
        right
            .0
            .matches('/')
            .count()
            .cmp(&left.0.matches('/').count())
            .then_with(|| left.0.cmp(right.0))
    });
    for (relative, entry) in directory_entries {
        restore_entry_metadata(
            output_dir,
            root_fd,
            relative,
            entry.metadata(),
            false,
            report,
        )?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn export_file(
    client: &SnowClient,
    output_dir: &Path,
    root_fd: RawFd,
    staging: &mut StagingDir,
    relative: &str,
    blob: &BlobKey,
    expected_size: u64,
    metadata: &NodeMetadata,
    retain_for_hardlinks: bool,
    report: &mut ExportReport,
) -> FsResult<Option<RetainedFile>> {
    let parent_fd = open_parent_dir(root_fd, relative, true, report, output_dir)?;
    let name = final_segment(relative)?;
    let c_name = cstring_segment(name)?;
    let display = output_dir.join(relative);
    ensure_destination_absent(parent_fd.as_raw_fd(), &c_name, &display)?;

    let (c_tmp, raw_tmp_fd) = staging.create_temp(&display)?;
    let std_file = unsafe { File::from_raw_fd(raw_tmp_fd) };
    let mut tokio_file = tokio::fs::File::from_std(std_file);
    let download_result = client.download_blob_to_file(blob, &mut tokio_file).await;
    let actual_size = match download_result {
        Ok(size) => size,
        Err(err) => {
            drop(tokio_file);
            staging.unlink_temp(&c_tmp);
            return Err(FsError::Client(err));
        }
    };
    if actual_size != expected_size {
        drop(tokio_file);
        staging.unlink_temp(&c_tmp);
        return Err(FsError::Integrity(format!(
            "blob {} size mismatch while exporting {relative}: manifest size {}, downloaded size {}",
            blob.as_str(),
            expected_size,
            actual_size
        )));
    }
    let std_file = tokio_file.into_std().await;
    let source_fd = std_file.as_raw_fd();

    // Restore privileged metadata directly on the verified open FD before the
    // inode is exposed under its final destination name.
    restore_file_fd_metadata(source_fd, &display, metadata, report)?;

    publish_fd_no_overwrite(
        source_fd,
        staging.dir_fd(),
        &c_tmp,
        parent_fd.as_raw_fd(),
        &c_name,
        &display,
    )?;
    report.files_written += 1;

    if retain_for_hardlinks {
        Ok(Some(RetainedFile {
            file: std_file,
            staging_name: c_tmp,
        }))
    } else {
        staging.unlink_temp_verified(source_fd, &c_tmp, &display)?;
        Ok(None)
    }
}

fn export_hardlink(
    output_dir: &Path,
    root_fd: RawFd,
    staging: &StagingDir,
    retained_files: &HashMap<String, RetainedFile>,
    relative: &str,
    target: &str,
    report: &mut ExportReport,
) -> FsResult<()> {
    let link_parent = open_parent_dir(root_fd, relative, true, report, output_dir)?;
    let link_name = final_segment(relative)?;
    let c_link = cstring_segment(link_name)?;
    let display = output_dir.join(relative);
    ensure_destination_absent(link_parent.as_raw_fd(), &c_link, &display)?;

    let retained = retained_files.get(target).ok_or_else(|| {
        FsError::Integrity(format!(
            "hardlink target {target} was not exported as a verified file handle"
        ))
    })?;
    publish_fd_no_overwrite(
        retained.file.as_raw_fd(),
        staging.dir_fd(),
        &retained.staging_name,
        link_parent.as_raw_fd(),
        &c_link,
        &display,
    )?;
    report.hardlinks_created += 1;
    Ok(())
}

fn export_symlink(
    output_dir: &Path,
    root_fd: RawFd,
    relative: &str,
    target: &str,
    report: &mut ExportReport,
) -> FsResult<()> {
    let parent_fd = open_parent_dir(root_fd, relative, true, report, output_dir)?;
    let name = final_segment(relative)?;
    let c_name = cstring_segment(name)?;
    let display = output_dir.join(relative);
    ensure_destination_absent(parent_fd.as_raw_fd(), &c_name, &display)?;
    let c_target = CString::new(target.as_bytes()).map_err(|_| {
        FsError::Validation(format!("symlink target contains interior NUL: {target:?}"))
    })?;
    let rc = unsafe { libc::symlinkat(c_target.as_ptr(), parent_fd.as_raw_fd(), c_name.as_ptr()) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EEXIST) {
            return Err(FsError::UnsafePath(format!(
                "refusing to overwrite existing destination {}",
                display.display()
            )));
        }
        return Err(FsError::Io(err));
    }
    report.symlinks_created += 1;
    Ok(())
}

struct RetainedFile {
    file: File,
    staging_name: CString,
}

/// Private `0700` staging directory inside the export root.
///
/// Temporary files remain linked here (and open as `File`s) until their
/// verified inode has been published under its final destination name. The
/// directory is removed unconditionally on drop.
struct StagingDir {
    root_fd: OwnedFd,
    dir_fd: OwnedFd,
    name: CString,
    temps: Vec<CString>,
}

impl StagingDir {
    fn create(root_fd: RawFd, output_dir: &Path) -> FsResult<Self> {
        static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);
        let root_dup = dup_fd(root_fd)?;
        for _ in 0..128 {
            let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
            let suffix = random_staging_suffix();
            let name = format!(
                ".snowstor-staging-{}-{}-{}",
                std::process::id(),
                suffix,
                counter
            );
            let c_name = CString::new(name).map_err(|_| {
                FsError::Validation(format!(
                    "staging name contains NUL for {}",
                    output_dir.display()
                ))
            })?;
            let rc = unsafe { libc::mkdirat(root_fd, c_name.as_ptr(), 0o700) };
            if rc == 0 {
                let raw = unsafe {
                    libc::openat(
                        root_fd,
                        c_name.as_ptr(),
                        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    )
                };
                if raw < 0 {
                    let err = std::io::Error::last_os_error();
                    let _ = unsafe { libc::unlinkat(root_fd, c_name.as_ptr(), libc::AT_REMOVEDIR) };
                    return Err(FsError::Io(err));
                }
                let dir_fd = unsafe { OwnedFd::from_raw_fd(raw) };
                let chmod_rc = unsafe { libc::fchmod(dir_fd.as_raw_fd(), 0o700) };
                if chmod_rc != 0 {
                    let err = std::io::Error::last_os_error();
                    drop(dir_fd);
                    let _ = unsafe { libc::unlinkat(root_fd, c_name.as_ptr(), libc::AT_REMOVEDIR) };
                    return Err(FsError::Io(err));
                }
                return Ok(Self {
                    root_fd: root_dup,
                    dir_fd,
                    name: c_name,
                    temps: Vec::new(),
                });
            }
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(FsError::Io(err));
        }
        Err(FsError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "failed to create a private staging directory in {}",
                output_dir.display()
            ),
        )))
    }

    fn dir_fd(&self) -> RawFd {
        self.dir_fd.as_raw_fd()
    }

    fn create_temp(&mut self, display: &Path) -> FsResult<(CString, RawFd)> {
        static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
        for _ in 0..128 {
            let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let name = format!(".snowstor-tmp-{}-{}", std::process::id(), counter);
            let c_name = CString::new(name).map_err(|_| {
                FsError::Validation(format!(
                    "temporary name contains NUL for {}",
                    display.display()
                ))
            })?;
            let raw = unsafe {
                libc::openat(
                    self.dir_fd.as_raw_fd(),
                    c_name.as_ptr(),
                    libc::O_WRONLY
                        | libc::O_CREAT
                        | libc::O_EXCL
                        | libc::O_NOFOLLOW
                        | libc::O_CLOEXEC,
                    0o600,
                )
            };
            if raw >= 0 {
                self.temps.push(c_name.clone());
                return Ok((c_name, raw));
            }
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(FsError::Io(err));
        }
        Err(FsError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "failed to create a unique temporary file in {}",
                display.display()
            ),
        )))
    }

    fn unlink_temp(&mut self, c_name: &CString) {
        let _ = unsafe { libc::unlinkat(self.dir_fd.as_raw_fd(), c_name.as_ptr(), 0) };
        if let Some(index) = self.temps.iter().position(|name| name == c_name) {
            self.temps.remove(index);
        }
    }

    fn unlink_temp_verified(
        &mut self,
        source_fd: RawFd,
        c_name: &CString,
        display: &Path,
    ) -> FsResult<()> {
        verify_staging_identity(source_fd, self.dir_fd.as_raw_fd(), c_name, display)?;
        let rc = unsafe { libc::unlinkat(self.dir_fd.as_raw_fd(), c_name.as_ptr(), 0) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ENOENT) {
                return Err(FsError::Io(err));
            }
        }
        if let Some(index) = self.temps.iter().position(|name| name == c_name) {
            self.temps.remove(index);
        }
        Ok(())
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        for name in &self.temps {
            let _ = unsafe { libc::unlinkat(self.dir_fd.as_raw_fd(), name.as_ptr(), 0) };
        }
        let _ = unsafe {
            libc::unlinkat(
                self.root_fd.as_raw_fd(),
                self.name.as_ptr(),
                libc::AT_REMOVEDIR,
            )
        };
    }
}

fn random_staging_suffix() -> String {
    let mut bytes = [0u8; 16];
    let filled =
        unsafe { libc::getrandom(bytes.as_mut_ptr().cast::<libc::c_void>(), bytes.len(), 0) };
    if filled == bytes.len() as isize {
        hex::encode(bytes)
    } else {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        format!("{nanos:032x}")
    }
}

fn verify_staging_identity(
    source_fd: RawFd,
    staging_dir_fd: RawFd,
    staging_name: &CString,
    display: &Path,
) -> FsResult<()> {
    let mut fd_stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(source_fd, &mut fd_stat) } != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    let mut path_stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe {
        libc::fstatat(
            staging_dir_fd,
            staging_name.as_ptr(),
            &mut path_stat,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    if (fd_stat.st_mode & libc::S_IFMT) != libc::S_IFREG
        || (path_stat.st_mode & libc::S_IFMT) != libc::S_IFREG
    {
        return Err(FsError::Integrity(format!(
            "staging temp for {} is not a regular file",
            display.display()
        )));
    }
    if fd_stat.st_dev != path_stat.st_dev || fd_stat.st_ino != path_stat.st_ino {
        return Err(FsError::Integrity(format!(
            "staging temp identity mismatch for {}: fd ({}, {}), path ({}, {})",
            display.display(),
            fd_stat.st_dev,
            fd_stat.st_ino,
            path_stat.st_dev,
            path_stat.st_ino
        )));
    }
    Ok(())
}

fn publish_fd_no_overwrite(
    source_fd: RawFd,
    staging_dir_fd: RawFd,
    staging_name: &CString,
    target_parent_fd: RawFd,
    target_name: &CString,
    display: &Path,
) -> FsResult<()> {
    let proc_path = CString::new(format!("/proc/self/fd/{source_fd}"))
        .map_err(|_| FsError::Validation("invalid /proc/self/fd path".to_string()))?;
    let rc = unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            proc_path.as_ptr(),
            target_parent_fd,
            target_name.as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    };
    if rc == 0 {
        return Ok(());
    }
    let err = std::io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::EEXIST) => {
            return Err(FsError::UnsafePath(format!(
                "refusing to overwrite existing destination {}",
                display.display()
            )));
        }
        Some(libc::ENOENT) | Some(libc::EXDEV) => {}
        _ => return Err(FsError::Io(err)),
    }

    verify_staging_identity(source_fd, staging_dir_fd, staging_name, display)?;
    let link_rc = unsafe {
        libc::linkat(
            staging_dir_fd,
            staging_name.as_ptr(),
            target_parent_fd,
            target_name.as_ptr(),
            0,
        )
    };
    if link_rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EEXIST) {
            return Err(FsError::UnsafePath(format!(
                "refusing to overwrite existing destination {}",
                display.display()
            )));
        }
        return Err(FsError::Io(err));
    }
    verify_staging_identity(source_fd, staging_dir_fd, staging_name, display)?;
    Ok(())
}

fn dup_fd(fd: RawFd) -> FsResult<OwnedFd> {
    let new_fd = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if new_fd < 0 {
        Err(FsError::Io(std::io::Error::last_os_error()))
    } else {
        Ok(unsafe { OwnedFd::from_raw_fd(new_fd) })
    }
}

fn open_output_component_error(
    c_seg: &CString,
    base: RawFd,
    display: &Path,
    err: std::io::Error,
) -> FsError {
    match err.raw_os_error() {
        Some(libc::ELOOP) => FsError::UnsafePath(format!(
            "output path contains a symlink: {}",
            display.display()
        )),
        Some(libc::ENOTDIR) => {
            if path_entry_is_symlink(base, c_seg) {
                FsError::UnsafePath(format!(
                    "refusing to follow pre-existing symlink at {}",
                    display.display()
                ))
            } else {
                FsError::Validation(format!(
                    "output path component is not a directory: {}",
                    display.display()
                ))
            }
        }
        _ => FsError::Io(err),
    }
}

fn open_output_root(output_dir: &Path) -> FsResult<OwnedFd> {
    validate_export_root_path(output_dir)?;
    let mut current: Option<OwnedFd> = None;
    let mut display = PathBuf::new();
    for component in output_dir.components() {
        match component {
            std::path::Component::RootDir => {
                let root = CString::new("/").expect("root path has no NUL");
                let raw = unsafe {
                    libc::open(
                        root.as_ptr(),
                        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                    )
                };
                if raw < 0 {
                    return Err(FsError::Io(std::io::Error::last_os_error()));
                }
                current = Some(unsafe { OwnedFd::from_raw_fd(raw) });
                display.push(Path::new("/"));
            }
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                return Err(FsError::UnsafePath(format!(
                    "output directory path contains `..`: {}",
                    output_dir.display()
                )));
            }
            std::path::Component::Prefix(_) => {
                return Err(FsError::Validation(format!(
                    "unsupported output path component: {}",
                    output_dir.display()
                )));
            }
            std::path::Component::Normal(segment) => {
                display.push(segment);
                let c_seg = CString::new(segment.as_bytes()).map_err(|_| {
                    FsError::Validation(format!(
                        "output path contains interior NUL: {}",
                        output_dir.display()
                    ))
                })?;
                let base = current
                    .as_ref()
                    .map(|fd| fd.as_raw_fd())
                    .unwrap_or(libc::AT_FDCWD);
                let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
                let mut raw = unsafe { libc::openat(base, c_seg.as_ptr(), flags) };
                if raw < 0 {
                    let err = std::io::Error::last_os_error();
                    if err.raw_os_error() != Some(libc::ENOENT) {
                        return Err(open_output_component_error(&c_seg, base, &display, err));
                    }
                    let rc = unsafe { libc::mkdirat(base, c_seg.as_ptr(), 0o755) };
                    if rc != 0 {
                        let mkdir_err = std::io::Error::last_os_error();
                        if mkdir_err.raw_os_error() != Some(libc::EEXIST) {
                            return Err(FsError::Io(mkdir_err));
                        }
                    }
                    raw = unsafe { libc::openat(base, c_seg.as_ptr(), flags) };
                    if raw < 0 {
                        return Err(open_output_component_error(
                            &c_seg,
                            base,
                            &display,
                            std::io::Error::last_os_error(),
                        ));
                    }
                }
                current = Some(unsafe { OwnedFd::from_raw_fd(raw) });
            }
        }
    }
    match current {
        Some(fd) => Ok(fd),
        None => {
            let dot = CString::new(".").expect("dot path has no NUL");
            let raw = unsafe {
                libc::openat(
                    libc::AT_FDCWD,
                    dot.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                )
            };
            if raw < 0 {
                return Err(FsError::Io(std::io::Error::last_os_error()));
            }
            Ok(unsafe { OwnedFd::from_raw_fd(raw) })
        }
    }
}

fn open_child_dir(
    parent_fd: RawFd,
    segment: &str,
    create: bool,
    report: &mut ExportReport,
    display: &Path,
) -> FsResult<OwnedFd> {
    open_child_dir_counted(
        parent_fd,
        segment,
        create,
        &mut report.directories_created,
        display,
    )
}

fn open_child_dir_counted(
    parent_fd: RawFd,
    segment: &str,
    create: bool,
    directories_created: &mut usize,
    display: &Path,
) -> FsResult<OwnedFd> {
    let c_seg = cstring_segment(segment)?;
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    for _ in 0..8 {
        let raw = unsafe { libc::openat(parent_fd, c_seg.as_ptr(), flags) };
        if raw >= 0 {
            return Ok(unsafe { OwnedFd::from_raw_fd(raw) });
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::ENOENT) if create => {
                let rc = unsafe { libc::mkdirat(parent_fd, c_seg.as_ptr(), 0o755) };
                if rc == 0 {
                    *directories_created += 1;
                    continue;
                }
                let mkdir_err = std::io::Error::last_os_error();
                if mkdir_err.raw_os_error() == Some(libc::EEXIST) {
                    continue;
                }
                return Err(FsError::Io(mkdir_err));
            }
            Some(libc::ELOOP) => {
                return Err(FsError::UnsafePath(format!(
                    "refusing to follow pre-existing symlink at {}",
                    display.display()
                )));
            }
            Some(libc::ENOTDIR) => {
                if path_entry_is_symlink(parent_fd, &c_seg) {
                    return Err(FsError::UnsafePath(format!(
                        "refusing to follow pre-existing symlink at {}",
                        display.display()
                    )));
                }
                return Err(FsError::Validation(format!(
                    "expected directory at {}",
                    display.display()
                )));
            }
            _ => return Err(FsError::Io(err)),
        }
    }
    Err(FsError::Io(std::io::Error::other(format!(
        "failed to open directory {}",
        display.display()
    ))))
}

fn path_entry_is_symlink(dir_fd: RawFd, c_name: &CString) -> bool {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::fstatat(
            dir_fd,
            c_name.as_ptr(),
            &mut stat,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    rc == 0 && (stat.st_mode & libc::S_IFMT) == libc::S_IFLNK
}

fn open_dir_chain(
    root_fd: RawFd,
    relative: &str,
    create: bool,
    report: &mut ExportReport,
    output_dir: &Path,
) -> FsResult<OwnedFd> {
    validate_relative_path(relative)
        .map_err(|err| FsError::UnsafePath(format!("invalid relative path {relative:?}: {err}")))?;
    let mut current = dup_fd(root_fd)?;
    let mut display = output_dir.to_path_buf();
    for segment in relative.split('/') {
        display.push(segment);
        current = open_child_dir(current.as_raw_fd(), segment, create, report, &display)?;
    }
    Ok(current)
}

fn open_parent_dir(
    root_fd: RawFd,
    relative: &str,
    create: bool,
    report: &mut ExportReport,
    output_dir: &Path,
) -> FsResult<OwnedFd> {
    validate_relative_path(relative)
        .map_err(|err| FsError::UnsafePath(format!("invalid relative path {relative:?}: {err}")))?;
    match relative.rsplit_once('/') {
        Some((parent, _)) => open_dir_chain(root_fd, parent, create, report, output_dir),
        None => dup_fd(root_fd),
    }
}

fn final_segment(relative: &str) -> FsResult<&str> {
    validate_relative_path(relative)
        .map_err(|err| FsError::UnsafePath(format!("invalid relative path {relative:?}: {err}")))?;
    Ok(relative
        .rsplit_once('/')
        .map(|(_, name)| name)
        .unwrap_or(relative))
}

fn cstring_segment(segment: &str) -> FsResult<CString> {
    if segment.is_empty() || segment.contains('/') || segment.as_bytes().contains(&0) {
        return Err(FsError::UnsafePath(format!(
            "invalid path segment {segment:?}"
        )));
    }
    CString::new(segment.as_bytes())
        .map_err(|_| FsError::UnsafePath(format!("path segment contains NUL: {segment:?}")))
}

fn ensure_destination_absent(dir_fd: RawFd, c_name: &CString, display: &Path) -> FsResult<()> {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::fstatat(
            dir_fd,
            c_name.as_ptr(),
            &mut stat,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc == 0 {
        return Err(FsError::UnsafePath(format!(
            "refusing to overwrite existing destination {}",
            display.display()
        )));
    }
    let err = std::io::Error::last_os_error();
    if err.raw_os_error() == Some(libc::ENOENT) {
        Ok(())
    } else {
        Err(FsError::Io(err))
    }
}

fn restore_entry_metadata(
    output_dir: &Path,
    root_fd: RawFd,
    relative: &str,
    metadata: &NodeMetadata,
    is_symlink: bool,
    report: &mut ExportReport,
) -> FsResult<()> {
    let parent_fd = open_parent_dir(root_fd, relative, false, report, output_dir)?;
    let name = final_segment(relative)?;
    let c_name = cstring_segment(name)?;
    let display = output_dir.join(relative);
    if is_symlink {
        restore_symlink_metadata(parent_fd.as_raw_fd(), &c_name, &display, metadata, report)
    } else {
        restore_dir_metadata(parent_fd.as_raw_fd(), &c_name, &display, metadata, report)
    }
}

/// Apply ownership to an already-open, type-verified FD.
///
/// Ownership must be applied before chmod so a privileged chown cannot strip
/// setuid/setgid bits.
fn apply_owner_fd(
    fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    if unsafe { libc::geteuid() } == 0 {
        let rc = unsafe { libc::fchown(fd, metadata.uid, metadata.gid) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(code) if code == libc::EPERM || code == libc::EACCES => {
                    report.unprivileged_metadata_skipped.push(format!(
                        "{}: chown({}, {}) failed: {err}",
                        display.display(),
                        metadata.uid,
                        metadata.gid
                    ));
                }
                _ => return Err(FsError::Io(err)),
            }
        }
    } else {
        report.unprivileged_metadata_skipped.push(format!(
            "{}: chown({}, {}) skipped (not root)",
            display.display(),
            metadata.uid,
            metadata.gid
        ));
    }
    Ok(())
}

/// Apply directory metadata strictly to a verified open directory FD.
fn restore_verified_dir_fd_metadata(
    fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    apply_owner_fd(fd, display, metadata, report)?;
    let rc = unsafe { libc::fchmod(fd, (metadata.mode & 0o7777) as libc::mode_t) };
    if rc != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    restore_acl_xattrs(fd, display, metadata, report)?;
    restore_user_xattrs_fd(fd, display, metadata, report)?;
    apply_times_fd(fd, metadata)?;
    Ok(())
}

/// Restore metadata for a directory entry using only a verified directory FD.
///
/// The directory is opened first with `O_DIRECTORY | O_NOFOLLOW`; if the entry
/// was replaced by a symlink or by a hardlink to a regular file, the open fails
/// before any ownership, mode, xattr, or timestamp operation is attempted.
fn restore_dir_metadata(
    parent_fd: RawFd,
    c_name: &CString,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    let raw = unsafe { libc::openat(parent_fd, c_name.as_ptr(), flags) };
    if raw < 0 {
        let err = std::io::Error::last_os_error();
        return match err.raw_os_error() {
            Some(libc::ELOOP) => Err(FsError::UnsafePath(format!(
                "refusing to follow pre-existing symlink at {}",
                display.display()
            ))),
            Some(libc::ENOTDIR) => Err(FsError::UnsafePath(format!(
                "refusing to restore directory metadata on non-directory at {}",
                display.display()
            ))),
            _ => Err(FsError::Io(err)),
        };
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut stat) } != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFDIR {
        return Err(FsError::Integrity(format!(
            "refusing to restore directory metadata on non-directory at {}",
            display.display()
        )));
    }
    restore_verified_dir_fd_metadata(fd.as_raw_fd(), display, metadata, report)
}

/// Restore metadata for a symlink entry without ever following or modifying a
/// substituted non-symlink inode.
///
/// The symlink is opened first with `O_PATH | O_NOFOLLOW`; `fstat` must confirm
/// `S_IFLNK` before any ownership or timestamp syscall is issued. Ownership and
/// timestamps are then applied directly to that verified FD via
/// `AT_EMPTY_PATH`, so a path substitution race cannot redirect the operation.
fn restore_symlink_metadata(
    parent_fd: RawFd,
    c_name: &CString,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    let raw = unsafe {
        libc::openat(
            parent_fd,
            c_name.as_ptr(),
            libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ELOOP) {
            return Err(FsError::UnsafePath(format!(
                "refusing to follow pre-existing symlink at {}",
                display.display()
            )));
        }
        return Err(FsError::Io(err));
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut stat) } != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFLNK {
        return Err(FsError::UnsafePath(format!(
            "refusing to restore symlink metadata on non-symlink at {}",
            display.display()
        )));
    }

    if unsafe { libc::geteuid() } == 0 {
        let rc = unsafe {
            libc::fchownat(
                fd.as_raw_fd(),
                EMPTY_CSTR.as_ptr().cast::<libc::c_char>(),
                metadata.uid,
                metadata.gid,
                libc::AT_EMPTY_PATH,
            )
        };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(code) if code == libc::EPERM || code == libc::EACCES => {
                    report.unprivileged_metadata_skipped.push(format!(
                        "{}: chown({}, {}) failed: {err}",
                        display.display(),
                        metadata.uid,
                        metadata.gid
                    ));
                }
                _ => return Err(FsError::Io(err)),
            }
        }
    } else {
        report.unprivileged_metadata_skipped.push(format!(
            "{}: chown({}, {}) skipped (not root)",
            display.display(),
            metadata.uid,
            metadata.gid
        ));
    }

    for name in metadata.xattr.keys() {
        if name.starts_with("user.") {
            report.unprivileged_metadata_skipped.push(format!(
                "{}: user xattr {} on symlink cannot be restored",
                display.display(),
                name
            ));
        } else {
            report.warnings.push(format!(
                "{}: skipping unsupported non-user xattr {}",
                display.display(),
                name
            ));
        }
    }
    for acl in &metadata.acl {
        let label = acl.split(':').next().unwrap_or("acl");
        report.unprivileged_metadata_skipped.push(format!(
            "{}: {} on symlink cannot be restored",
            display.display(),
            label
        ));
    }
    apply_times_symlink_fd(fd.as_raw_fd(), display, metadata, report)?;
    Ok(())
}

fn restore_file_fd_metadata(
    fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    // Ownership must be restored before fchmod so a privileged fchown cannot
    // strip setuid/setgid bits.
    let rc = unsafe { libc::fchown(fd, metadata.uid as libc::uid_t, metadata.gid as libc::gid_t) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EPERM) {
            report.unprivileged_metadata_skipped.push(format!(
                "{}: chown({}, {}) failed: {err}",
                display.display(),
                metadata.uid,
                metadata.gid
            ));
        } else {
            return Err(FsError::Io(err));
        }
    }
    let rc = unsafe { libc::fchmod(fd, (metadata.mode & 0o7777) as libc::mode_t) };
    if rc != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    restore_acl_xattrs(fd, display, metadata, report)?;
    restore_user_xattrs_fd(fd, display, metadata, report)?;
    apply_times_fd(fd, metadata)?;
    Ok(())
}

fn restore_root_metadata(
    root_fd: RawFd,
    metadata: &NodeMetadata,
    display: &str,
    report: &mut ExportReport,
) -> FsResult<()> {
    restore_verified_dir_fd_metadata(root_fd, Path::new(display), metadata, report)
}

fn restore_acl_xattrs(
    fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    for entry in &metadata.acl {
        let Some((label, encoded)) = entry.split_once(':') else {
            return Err(FsError::Validation(format!(
                "invalid ACL metadata entry {entry:?} on {}",
                display.display()
            )));
        };
        let xattr_name = match label {
            "posix_acl_access" => "system.posix_acl_access",
            "posix_acl_default" => "system.posix_acl_default",
            other => {
                report.unprivileged_metadata_skipped.push(format!(
                    "{}: unknown ACL label {} not restored",
                    display.display(),
                    other
                ));
                continue;
            }
        };
        let value = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|err| {
                FsError::Validation(format!(
                    "invalid base64 value for ACL {label} on {}: {err}",
                    display.display()
                ))
            })?;
        match set_xattr_fd(fd, xattr_name, &value) {
            Ok(()) => report.xattrs_restored += 1,
            Err(err) if is_xattr_nonfatal(&err) => {
                report.unprivileged_metadata_skipped.push(format!(
                    "{}: ACL {} not restored: {err}",
                    display.display(),
                    xattr_name
                ));
            }
            Err(err) => return Err(FsError::Io(err)),
        }
    }
    Ok(())
}

fn restore_user_xattrs_fd(
    fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    for (name, encoded) in &metadata.xattr {
        if !name.starts_with("user.") {
            report.warnings.push(format!(
                "{}: skipping unsupported non-user xattr {}",
                display.display(),
                name
            ));
            continue;
        }
        let value = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|err| {
                FsError::Validation(format!(
                    "invalid base64 value for xattr {name} on {}: {err}",
                    display.display()
                ))
            })?;
        match set_xattr_fd(fd, name, &value) {
            Ok(()) => report.xattrs_restored += 1,
            Err(err) if is_xattr_nonfatal(&err) => {
                report.unprivileged_metadata_skipped.push(format!(
                    "{}: xattr {} not restored: {err}",
                    display.display(),
                    name
                ));
            }
            Err(err) => return Err(FsError::Io(err)),
        }
    }
    Ok(())
}

fn set_xattr_fd(fd: RawFd, name: &str, value: &[u8]) -> std::io::Result<()> {
    let c_name = CString::new(name)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "NUL in xattr name"))?;
    let rc = unsafe {
        libc::fsetxattr(
            fd,
            c_name.as_ptr(),
            value.as_ptr().cast::<libc::c_void>(),
            value.len(),
            0,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn metadata_times(metadata: &NodeMetadata) -> [libc::timespec; 2] {
    [
        match metadata.atime_ns {
            Some(ns) => ns_to_timespec(ns),
            None => libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_OMIT,
            },
        },
        ns_to_timespec(metadata.mtime_ns),
    ]
}

fn apply_times_fd(fd: RawFd, metadata: &NodeMetadata) -> FsResult<()> {
    let times = metadata_times(metadata);
    let rc = unsafe { libc::futimens(fd, times.as_ptr()) };
    if rc != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    Ok(())
}

const EMPTY_CSTR: &[u8] = b"\0";

/// Apply timestamps to a verified symlink FD.
///
/// On Linux, `utimensat(sym_fd, "", times, AT_EMPTY_PATH)` operates directly on
/// the symlink inode referred to by the `O_PATH` FD. Pathname-based timestamp
/// restoration is never attempted: if the running kernel rejects the FD-based
/// call as unsupported, the timestamp restoration is skipped non-fatally and no
/// pathname is touched.
fn apply_times_symlink_fd(
    symlink_fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
) -> FsResult<()> {
    apply_times_symlink_fd_impl(symlink_fd, display, metadata, report, |fd, times| unsafe {
        let rc = libc::utimensat(
            fd,
            EMPTY_CSTR.as_ptr().cast::<libc::c_char>(),
            times.as_ptr(),
            libc::AT_EMPTY_PATH,
        );
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    })
}

fn apply_times_symlink_fd_impl<F>(
    symlink_fd: RawFd,
    display: &Path,
    metadata: &NodeMetadata,
    report: &mut ExportReport,
    apply: F,
) -> FsResult<()>
where
    F: FnOnce(RawFd, &[libc::timespec; 2]) -> std::io::Result<()>,
{
    let times = metadata_times(metadata);
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(symlink_fd, &mut stat) } != 0 {
        return Err(FsError::Io(std::io::Error::last_os_error()));
    }
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFLNK {
        return Err(FsError::UnsafePath(format!(
            "refusing to restore symlink metadata on non-symlink at {}",
            display.display()
        )));
    }
    match apply(symlink_fd, &times) {
        Ok(()) => Ok(()),
        Err(err) => {
            let unsupported = matches!(
                err.raw_os_error(),
                Some(code)
                    if code == libc::EINVAL
                        || code == libc::ENOENT
                        || code == libc::EOPNOTSUPP
                        || code == libc::ENOTSUP
                        || code == libc::ENOSYS
                        || code == libc::EBADF
            );
            if unsupported {
                report.unprivileged_metadata_skipped.push(format!(
                    "{}: symlink timestamps skipped (FD-based utimensat unsupported: {err})",
                    display.display()
                ));
                Ok(())
            } else {
                Err(FsError::Io(err))
            }
        }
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

fn is_xattr_nonfatal(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(code)
            if code == libc::EPERM
                || code == libc::EACCES
                || code == libc::EOPNOTSUPP
                || code == libc::ENOTSUP
                || code == libc::ENOSYS
    )
}

fn is_xattr_unsupported(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(code)
            if code == libc::ENOTSUP
                || code == libc::EOPNOTSUPP
                || code == libc::ENOSYS
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{ClientConfig, ProtocolMode};
    use snowstor_core::FsTree;
    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::Arc as TestArc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn test_export_report() -> ExportReport {
        ExportReport {
            snow_path: SnowPath::parse(&format!("sha256-{}-test", "0".repeat(64)))
                .expect("valid snow path"),
            output_dir: PathBuf::new(),
            files_written: 0,
            directories_created: 0,
            symlinks_created: 0,
            hardlinks_created: 0,
            xattrs_restored: 0,
            unprivileged_metadata_skipped: Vec::new(),
            warnings: Vec::new(),
        }
    }

    fn set_path_times_ns(path: &Path, mtime_ns: i64, atime_ns: i64) {
        let c_path = CString::new(path.as_os_str().as_bytes()).expect("path without NUL");
        let times = [ns_to_timespec(atime_ns), ns_to_timespec(mtime_ns)];
        let rc = unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0) };
        assert_eq!(
            rc,
            0,
            "utimensat failed for {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        );
    }

    fn cstring_name(name: &str) -> CString {
        CString::new(name).expect("name without NUL")
    }

    fn metadata_mtime_ns(metadata: &fs::Metadata) -> i64 {
        timespec_to_ns(metadata.mtime(), metadata.mtime_nsec())
    }

    fn metadata_atime_ns(metadata: &fs::Metadata) -> i64 {
        timespec_to_ns(metadata.atime(), metadata.atime_nsec())
    }

    #[test]
    fn restore_dir_metadata_rejects_hardlink_to_external_sentinel() {
        let temp = tempfile::tempdir().expect("tempdir");
        let sentinel = temp.path().join("external_sentinel");
        let sentinel_content = b"external sentinel must remain untouched by directory restore\n";
        fs::write(&sentinel, sentinel_content).expect("write sentinel");
        fs::set_permissions(&sentinel, fs::Permissions::from_mode(0o640)).expect("chmod sentinel");
        let sentinel_mtime_ns = 1_234_567_890_123_456_789i64;
        let sentinel_atime_ns = 1_234_567_000_987_654_321i64;
        set_path_times_ns(&sentinel, sentinel_mtime_ns, sentinel_atime_ns);
        let sentinel_before = fs::symlink_metadata(&sentinel).expect("stat sentinel before");

        let export_dir = temp.path().join("export");
        fs::create_dir(&export_dir).expect("create export dir");
        let entry = export_dir.join("dir_entry");
        fs::create_dir(&entry).expect("create placeholder directory");
        fs::remove_dir(&entry).expect("remove placeholder directory");
        fs::hard_link(&sentinel, &entry).expect("replace dir entry with hardlink to sentinel");

        let parent_fd = File::open(&export_dir).expect("open export dir");
        let c_name = cstring_name("dir_entry");
        let display = export_dir.join("dir_entry");
        let metadata = NodeMetadata {
            uid: 12345,
            gid: 12345,
            mode: 0o700,
            mtime_ns: 1_500_000_000_111_222_333,
            atime_ns: Some(1_400_000_000_444_555_666),
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        };
        let mut report = test_export_report();
        let err = restore_dir_metadata(
            parent_fd.as_raw_fd(),
            &c_name,
            &display,
            &metadata,
            &mut report,
        )
        .expect_err("restore_dir_metadata must reject a hardlink to a regular file");
        assert!(
            matches!(
                err,
                FsError::UnsafePath(_) | FsError::Integrity(_) | FsError::Io(_)
            ),
            "unexpected rejection error: {err:?}"
        );

        let sentinel_after = fs::symlink_metadata(&sentinel).expect("stat sentinel after");
        assert_eq!(sentinel_after.mode() & 0o7777, 0o640);
        assert_eq!(
            sentinel_after.mode() & 0o7777,
            sentinel_before.mode() & 0o7777
        );
        assert_eq!(sentinel_after.mtime(), sentinel_before.mtime());
        assert_eq!(sentinel_after.mtime_nsec(), sentinel_before.mtime_nsec());
        assert_eq!(metadata_mtime_ns(&sentinel_after), sentinel_mtime_ns);
        assert_eq!(sentinel_after.uid(), sentinel_before.uid());
        assert_eq!(sentinel_after.gid(), sentinel_before.gid());
        assert_eq!(
            fs::read(&sentinel).expect("read sentinel after"),
            sentinel_content
        );
        assert!(
            report.unprivileged_metadata_skipped.is_empty(),
            "rejection must happen before any metadata attempt: {:?}",
            report.unprivileged_metadata_skipped
        );
        assert!(report.warnings.is_empty());
        assert_eq!(report.xattrs_restored, 0);
    }

    #[test]
    fn restore_symlink_metadata_rejects_hardlink_to_external_sentinel() {
        let temp = tempfile::tempdir().expect("tempdir");
        let sentinel = temp.path().join("external_sentinel");
        let sentinel_content = b"external sentinel must remain untouched by symlink restore\n";
        fs::write(&sentinel, sentinel_content).expect("write sentinel");
        fs::set_permissions(&sentinel, fs::Permissions::from_mode(0o640)).expect("chmod sentinel");
        let sentinel_mtime_ns = 1_234_567_890_123_456_789i64;
        let sentinel_atime_ns = 1_234_567_000_987_654_321i64;
        set_path_times_ns(&sentinel, sentinel_mtime_ns, sentinel_atime_ns);
        let sentinel_before = fs::symlink_metadata(&sentinel).expect("stat sentinel before");

        let export_dir = temp.path().join("export");
        fs::create_dir(&export_dir).expect("create export dir");
        let entry = export_dir.join("symlink_entry");
        std::os::unix::fs::symlink(&sentinel, &entry).expect("create placeholder symlink");
        fs::remove_file(&entry).expect("remove placeholder symlink");
        fs::hard_link(&sentinel, &entry).expect("replace symlink entry with hardlink to sentinel");

        let parent_fd = File::open(&export_dir).expect("open export dir");
        let c_name = cstring_name("symlink_entry");
        let display = export_dir.join("symlink_entry");
        let metadata = NodeMetadata {
            uid: 12345,
            gid: 12345,
            mode: 0o777,
            mtime_ns: 1_500_000_000_111_222_333,
            atime_ns: Some(1_400_000_000_444_555_666),
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        };
        let mut report = test_export_report();
        let err = restore_symlink_metadata(
            parent_fd.as_raw_fd(),
            &c_name,
            &display,
            &metadata,
            &mut report,
        )
        .expect_err("restore_symlink_metadata must reject a hardlink to a regular file");
        assert!(
            matches!(
                err,
                FsError::UnsafePath(_) | FsError::Integrity(_) | FsError::Io(_)
            ),
            "unexpected rejection error: {err:?}"
        );

        let sentinel_after = fs::symlink_metadata(&sentinel).expect("stat sentinel after");
        assert_eq!(sentinel_after.mode() & 0o7777, 0o640);
        assert_eq!(
            sentinel_after.mode() & 0o7777,
            sentinel_before.mode() & 0o7777
        );
        assert_eq!(sentinel_after.mtime(), sentinel_before.mtime());
        assert_eq!(sentinel_after.mtime_nsec(), sentinel_before.mtime_nsec());
        assert_eq!(metadata_mtime_ns(&sentinel_after), sentinel_mtime_ns);
        assert_eq!(sentinel_after.uid(), sentinel_before.uid());
        assert_eq!(sentinel_after.gid(), sentinel_before.gid());
        assert_eq!(sentinel_after.nlink(), 2);
        assert_eq!(
            fs::read(&sentinel).expect("read sentinel after"),
            sentinel_content
        );
        assert!(
            report.unprivileged_metadata_skipped.is_empty(),
            "rejection must happen before any metadata attempt: {:?}",
            report.unprivileged_metadata_skipped
        );
        assert!(report.warnings.is_empty());
        assert_eq!(report.xattrs_restored, 0);
    }

    #[test]
    fn restore_symlink_metadata_restores_verified_symlink_times_without_following() {
        let temp = tempfile::tempdir().expect("tempdir");
        let target = temp.path().join("target.txt");
        let target_content = b"target content must not be touched\n";
        fs::write(&target, target_content).expect("write target");
        let target_mtime_ns = 1_300_000_000_000_000_000i64;
        let target_atime_ns = 1_300_000_000_000_000_001i64;
        set_path_times_ns(&target, target_mtime_ns, target_atime_ns);
        let target_before = fs::symlink_metadata(&target).expect("stat target before");

        let export_dir = temp.path().join("export");
        fs::create_dir(&export_dir).expect("create export dir");
        let entry = export_dir.join("symlink_entry");
        std::os::unix::fs::symlink(&target, &entry).expect("create symlink");

        let parent_fd = File::open(&export_dir).expect("open export dir");
        let c_name = cstring_name("symlink_entry");
        let display = export_dir.join("symlink_entry");
        let link_before = fs::symlink_metadata(&entry).expect("lstat symlink before");
        let symlink_mtime_ns = 1_500_000_000_222_333_444i64;
        let symlink_atime_ns = 1_400_000_000_555_666_777i64;
        let metadata = NodeMetadata {
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            mode: 0o777,
            mtime_ns: symlink_mtime_ns,
            atime_ns: Some(symlink_atime_ns),
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        };
        let mut report = test_export_report();
        restore_symlink_metadata(
            parent_fd.as_raw_fd(),
            &c_name,
            &display,
            &metadata,
            &mut report,
        )
        .expect("restore verified symlink metadata");

        let link_after = fs::symlink_metadata(&entry).expect("lstat symlink after");
        assert!(link_after.file_type().is_symlink());
        assert_eq!(fs::read_link(&entry).expect("read link"), target);
        let timestamps_restored = metadata_mtime_ns(&link_after) == symlink_mtime_ns
            && metadata_atime_ns(&link_after) == symlink_atime_ns;
        if timestamps_restored {
            assert!(
                !report
                    .unprivileged_metadata_skipped
                    .iter()
                    .any(|entry| entry.contains("symlink timestamps skipped")),
                "timestamps were restored but a skip was also recorded: {:?}",
                report.unprivileged_metadata_skipped
            );
        } else {
            assert!(
                report
                    .unprivileged_metadata_skipped
                    .iter()
                    .any(|entry| entry.contains("symlink timestamps skipped")),
                "FD-based utimensat did not restore timestamps and no skip was recorded: {:?}",
                report.unprivileged_metadata_skipped
            );
            assert_eq!(
                metadata_mtime_ns(&link_after),
                metadata_mtime_ns(&link_before),
                "unsupported FD-based utimensat must not modify symlink mtime via a pathname"
            );
            assert_eq!(
                metadata_atime_ns(&link_after),
                metadata_atime_ns(&link_before),
                "unsupported FD-based utimensat must not modify symlink atime via a pathname"
            );
        }
        let target_after = fs::symlink_metadata(&target).expect("stat target after");
        assert_eq!(
            metadata_mtime_ns(&target_after),
            metadata_mtime_ns(&target_before)
        );
        assert_eq!(
            metadata_atime_ns(&target_after),
            metadata_atime_ns(&target_before)
        );
        assert_eq!(fs::read(&target).expect("read target"), target_content);
    }

    #[test]
    fn apply_times_symlink_fd_unsupported_skips_without_touching_swapped_pathname_or_sentinel() {
        let temp = tempfile::tempdir().expect("tempdir");
        let sentinel = temp.path().join("external_sentinel");
        let sentinel_content = b"external sentinel must never be touched by symlink time skip\n";
        fs::write(&sentinel, sentinel_content).expect("write sentinel");
        fs::set_permissions(&sentinel, fs::Permissions::from_mode(0o640)).expect("chmod sentinel");
        let sentinel_mtime_ns = 1_234_567_890_123_456_789i64;
        let sentinel_atime_ns = 1_234_567_000_987_654_321i64;
        set_path_times_ns(&sentinel, sentinel_mtime_ns, sentinel_atime_ns);
        let sentinel_before = fs::symlink_metadata(&sentinel).expect("stat sentinel before");

        let export_dir = temp.path().join("export");
        fs::create_dir(&export_dir).expect("create export dir");
        let entry = export_dir.join("symlink_entry");
        std::os::unix::fs::symlink(&sentinel, &entry).expect("create placeholder symlink");

        let parent_fd = File::open(&export_dir).expect("open export dir");
        let c_name = cstring_name("symlink_entry");
        let symlink_fd_raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        assert!(
            symlink_fd_raw >= 0,
            "openat O_PATH failed: {}",
            std::io::Error::last_os_error()
        );
        let symlink_fd = unsafe { OwnedFd::from_raw_fd(symlink_fd_raw) };

        // Swap the pathname entry for a hardlink to an external regular file
        // after opening the verified symlink FD.
        fs::remove_file(&entry).expect("remove placeholder symlink");
        fs::hard_link(&sentinel, &entry).expect("replace pathname with hardlink to sentinel");

        let display = export_dir.join("symlink_entry");
        let metadata = NodeMetadata {
            uid: 12345,
            gid: 12345,
            mode: 0o777,
            mtime_ns: 1_500_000_000_111_222_333,
            atime_ns: Some(1_400_000_000_444_555_666),
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        };

        for errno in [libc::EINVAL, libc::EOPNOTSUPP] {
            let mut report = test_export_report();
            let mut invoked = false;
            apply_times_symlink_fd_impl(
                symlink_fd.as_raw_fd(),
                &display,
                &metadata,
                &mut report,
                |_fd, _times| {
                    invoked = true;
                    Err(std::io::Error::from_raw_os_error(errno))
                },
            )
            .expect("unsupported FD-based utimensat must be non-fatal");
            assert!(
                invoked,
                "FD-based timestamp syscall closure must be invoked"
            );
            assert!(
                report
                    .unprivileged_metadata_skipped
                    .iter()
                    .any(|entry| entry.contains("symlink timestamps skipped")),
                "expected skipped symlink timestamp entry for errno {errno}: {:?}",
                report.unprivileged_metadata_skipped
            );

            let sentinel_after = fs::symlink_metadata(&sentinel).expect("stat sentinel after");
            assert_eq!(sentinel_after.mode() & 0o7777, 0o640);
            assert_eq!(metadata_mtime_ns(&sentinel_after), sentinel_mtime_ns);
            assert_eq!(metadata_atime_ns(&sentinel_after), sentinel_atime_ns);
            assert_eq!(
                metadata_mtime_ns(&sentinel_after),
                metadata_mtime_ns(&sentinel_before)
            );
            assert_eq!(
                metadata_atime_ns(&sentinel_after),
                metadata_atime_ns(&sentinel_before)
            );
            assert_eq!(sentinel_after.nlink(), 2);
            let entry_after = fs::symlink_metadata(&entry).expect("stat entry after");
            assert_eq!(entry_after.ino(), sentinel_before.ino());
            assert_eq!(entry_after.dev(), sentinel_before.dev());
        }
        assert_eq!(
            fs::read(&sentinel).expect("read sentinel after"),
            sentinel_content
        );
    }

    #[test]
    fn restore_dir_metadata_restores_mode_and_times_on_verified_directory() {
        let temp = tempfile::tempdir().expect("tempdir");
        let export_dir = temp.path().join("export");
        fs::create_dir(&export_dir).expect("create export dir");
        let entry = export_dir.join("dir_entry");
        fs::create_dir(&entry).expect("create dir entry");

        let parent_fd = File::open(&export_dir).expect("open export dir");
        let c_name = cstring_name("dir_entry");
        let display = export_dir.join("dir_entry");
        let dir_mtime_ns = 1_500_000_000_333_444_555i64;
        let dir_atime_ns = 1_400_000_000_666_777_888i64;
        let metadata = NodeMetadata {
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            mode: 0o750,
            mtime_ns: dir_mtime_ns,
            atime_ns: Some(dir_atime_ns),
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        };
        let mut report = test_export_report();
        restore_dir_metadata(
            parent_fd.as_raw_fd(),
            &c_name,
            &display,
            &metadata,
            &mut report,
        )
        .expect("restore verified directory metadata");

        let dir_after = fs::symlink_metadata(&entry).expect("stat dir after");
        assert!(dir_after.is_dir());
        assert_eq!(dir_after.mode() & 0o7777, 0o750);
        assert_eq!(metadata_mtime_ns(&dir_after), dir_mtime_ns);
        assert_eq!(metadata_atime_ns(&dir_after), dir_atime_ns);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_rejects_exponential_dag_expansion_beyond_entry_limit() {
        const LEVELS: usize = 18;
        let metadata = NodeMetadata {
            mode: 0o755,
            ..NodeMetadata::default()
        };
        let mut bodies: HashMap<String, Vec<u8>> = HashMap::new();
        let mut next: Option<SnowPath> = None;
        let mut root: Option<(SnowPath, Manifest)> = None;
        for level in (0..LEVELS).rev() {
            let mut references = BTreeMap::new();
            if let Some(child) = &next {
                references.insert("a".to_string(), child.clone());
                references.insert("b".to_string(), child.clone());
            }
            let manifest = Manifest {
                schema_version: SCHEMA_VERSION,
                name: format!("dag-level-{level}"),
                contents: BTreeMap::new(),
                references,
                metadata: metadata.clone(),
            };
            let snow_path = manifest
                .snow_path()
                .expect("compute DAG manifest snow path");
            bodies.insert(
                snow_path.as_str().to_string(),
                serde_json::to_vec(&manifest).expect("serialize DAG manifest"),
            );
            next = Some(snow_path.clone());
            if level == 0 {
                root = Some((snow_path, manifest));
            }
        }
        let (root_snow_path, root_manifest) = root.expect("root manifest");
        let unique_children = LEVELS - 1;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake manifest server");
        let addr = listener.local_addr().expect("fake server addr");
        let bodies = TestArc::new(bodies);
        let requests = TestArc::new(AtomicUsize::new(0));
        let server_requests = TestArc::clone(&requests);
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _peer)) = listener.accept().await {
                let bodies = TestArc::clone(&bodies);
                let requests = TestArc::clone(&server_requests);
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
                    let key = target.strip_prefix("/v1/objects/").unwrap_or("");
                    let (status, body) = match bodies.get(key) {
                        Some(body) => {
                            requests.fetch_add(1, AtomicOrdering::SeqCst);
                            ("200 OK", body.clone())
                        }
                        None => ("404 Not Found", b"{}".to_vec()),
                    };
                    let header = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.flush().await;
                });
            }
        });

        let client = SnowClient::new(
            ClientConfig::new(format!("http://{addr}")).with_protocol(ProtocolMode::Http1),
        )
        .expect("build fake-server client");
        let mut entries = BTreeMap::new();
        let mut claims = BTreeMap::new();
        let err = collect_manifest_tree(
            &client,
            &root_snow_path,
            &root_manifest,
            "",
            &mut entries,
            &mut claims,
        )
        .await
        .expect_err("exponential DAG expansion must exceed MAX_EXPORT_ENTRIES");
        match err {
            FsError::Validation(message) => {
                assert!(
                    message.contains("MAX_EXPORT_ENTRIES"),
                    "unexpected expansion limit error: {message}"
                );
            }
            other => panic!("unexpected DAG expansion error: {other:?}"),
        }
        assert!(
            entries.len() <= MAX_EXPORT_ENTRIES,
            "expansion must stop at the entry budget, got {} entries",
            entries.len()
        );
        assert!(
            requests.load(AtomicOrdering::SeqCst) <= unique_children,
            "shared child manifests must be fetched once (cached); unique children={unique_children}, requests={}",
            requests.load(AtomicOrdering::SeqCst)
        );
        server.abort();
    }

    async fn start_export_mock_http(
        routes: HashMap<String, (&'static str, Vec<u8>)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind export mock listener");
        let addr = listener.local_addr().expect("export mock listener addr");
        let routes = TestArc::new(routes);
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _peer)) = listener.accept().await {
                let routes = TestArc::clone(&routes);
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
                    let (status, reason, content_type, body) = match routes.get(path) {
                        Some((content_type, body)) => (200, "OK", *content_type, body.clone()),
                        None => (404, "Not Found", "application/json", b"{}".to_vec()),
                    };
                    let header = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.flush().await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    fn export_test_metadata(mode: u32) -> NodeMetadata {
        NodeMetadata {
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            mode,
            mtime_ns: 1_700_000_000_000_000_000,
            atime_ns: None,
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        }
    }

    fn export_test_tree(
        id: &str,
        entries: BTreeMap<String, SnowPath>,
    ) -> (FsTree, TreeKey, Vec<u8>) {
        let tree = FsTree {
            header: snowstor_core::FsTreeHeader {
                schema_version: SCHEMA_VERSION,
                id: id.to_string(),
                name: id.to_string(),
                parent_id: None,
                timestamp: chrono::DateTime::parse_from_rfc3339("2026-12-24T00:00:00Z")
                    .expect("valid timestamp")
                    .with_timezone(&Utc),
                compression: TreeCompression::None,
            },
            entries,
        };
        let (bytes, key) = tree.serialize_persisted().expect("serialize tree");
        (tree, key, bytes)
    }

    fn export_test_manifest(
        name: &str,
        file_name: &str,
        content: &[u8],
    ) -> (Manifest, SnowPath, BlobKey) {
        let blob = BlobKey::from_bytes(content);
        let manifest = Manifest {
            schema_version: SCHEMA_VERSION,
            name: name.to_string(),
            contents: BTreeMap::from([(
                file_name.to_string(),
                ContentEntry::File {
                    blob: blob.clone(),
                    size: content.len() as u64,
                    metadata: export_test_metadata(0o644),
                },
            )]),
            references: BTreeMap::new(),
            metadata: export_test_metadata(0o755),
        };
        let snow_path = manifest.snow_path().expect("manifest snow path");
        (manifest, snow_path, blob)
    }

    fn mock_client_for(endpoint: &str) -> SnowClient {
        SnowClient::new(ClientConfig::new(endpoint).with_protocol(ProtocolMode::Http1))
            .expect("build mock export client")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_tree_rejects_pre_existing_symlink_in_intermediate_directory() {
        let temp = tempfile::tempdir().expect("tempdir");
        let outside = temp.path().join("outside");
        fs::create_dir_all(&outside).expect("create outside dir");
        let output_dir = temp.path().join("export");
        fs::create_dir_all(&output_dir).expect("create output dir");
        std::os::unix::fs::symlink(&outside, output_dir.join("docs"))
            .expect("create intermediate symlink");

        let (manifest, snow_path, _blob) =
            export_test_manifest("evil", "evil.txt", b"must not escape root");
        let (_tree, tree_key, tree_bytes) = export_test_tree(
            "tree-symlink",
            BTreeMap::from([("/docs/evil".to_string(), snow_path.clone())]),
        );
        let routes = HashMap::from([
            (
                format!("/v1/trees/{}", tree_key.as_str()),
                ("application/octet-stream", tree_bytes),
            ),
            (
                format!("/v1/objects/{}", snow_path.as_str()),
                (
                    "application/json",
                    serde_json::to_vec(&manifest).expect("serialize manifest"),
                ),
            ),
        ]);
        let (endpoint, server) = start_export_mock_http(routes).await;
        let client = mock_client_for(&endpoint);

        let err = export_tree(&client, tree_key.as_str(), None, &output_dir)
            .await
            .expect_err("pre-existing intermediate symlink must be rejected");
        assert!(
            matches!(err, FsError::UnsafePath(_)),
            "unexpected symlink rejection error: {err:?}"
        );
        assert_eq!(
            fs::read_dir(&outside).expect("read outside dir").count(),
            0,
            "nothing may be written through the symlink outside the export root"
        );
        let link_meta =
            fs::symlink_metadata(output_dir.join("docs")).expect("lstat intermediate entry");
        assert!(link_meta.file_type().is_symlink());
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_tree_empty_tree_returns_zero_objects_and_creates_root() {
        let temp = tempfile::tempdir().expect("tempdir");
        let output_dir = temp.path().join("empty_export");
        let (_tree, tree_key, tree_bytes) = export_test_tree("tree-empty", BTreeMap::new());
        let routes = HashMap::from([(
            format!("/v1/trees/{}", tree_key.as_str()),
            ("application/octet-stream", tree_bytes),
        )]);
        let (endpoint, server) = start_export_mock_http(routes).await;
        let client = mock_client_for(&endpoint);

        let report = export_tree(&client, tree_key.as_str(), None, &output_dir)
            .await
            .expect("empty tree export succeeds");
        assert_eq!(report.tree_key, tree_key);
        assert_eq!(report.entries_exported, 0);
        assert_eq!(report.files_written, 0);
        assert_eq!(report.directories_created, 0);
        assert!(output_dir.is_dir());

        // A virtual-path filter matching zero entries is still an error.
        let err = export_tree(&client, tree_key.as_str(), Some("/missing"), &output_dir)
            .await
            .expect_err("filtered empty tree must be rejected");
        assert!(matches!(err, FsError::Validation(_)));
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_tree_sole_root_mount_exports_into_output_root_and_rejects_overlap() {
        let temp = tempfile::tempdir().expect("tempdir");
        let content = b"root-mounted tree payload\n";
        let (manifest, snow_path, blob) = export_test_manifest("root-obj", "root.txt", content);
        let (_tree, tree_key, tree_bytes) = export_test_tree(
            "tree-root",
            BTreeMap::from([("/".to_string(), snow_path.clone())]),
        );
        let routes = HashMap::from([
            (
                format!("/v1/trees/{}", tree_key.as_str()),
                ("application/octet-stream", tree_bytes),
            ),
            (
                format!("/v1/objects/{}", snow_path.as_str()),
                (
                    "application/json",
                    serde_json::to_vec(&manifest).expect("serialize manifest"),
                ),
            ),
            (
                format!("/v1/blobs/{}", blob.as_str()),
                ("application/octet-stream", content.to_vec()),
            ),
        ]);
        let (endpoint, server) = start_export_mock_http(routes).await;
        let client = mock_client_for(&endpoint);

        let output_dir = temp.path().join("root_export");
        let report = export_tree(&client, tree_key.as_str(), None, &output_dir)
            .await
            .expect("sole root-mounted tree exports");
        assert_eq!(report.entries_exported, 1);
        assert_eq!(report.files_written, 1);
        assert_eq!(
            fs::read(output_dir.join("root.txt")).expect("read root.txt"),
            content
        );

        let prefixed_dir = temp.path().join("root_prefixed_export");
        let report = export_tree(&client, tree_key.as_str(), Some("/"), &prefixed_dir)
            .await
            .expect("sole root-mounted tree exports with / prefix");
        assert_eq!(report.entries_exported, 1);
        assert_eq!(
            fs::read(prefixed_dir.join("root.txt")).expect("read prefixed root.txt"),
            content
        );

        // Root mount coexisting with another virtual path is an explicit
        // overlapping collision.
        let (_overlap_tree, overlap_key, overlap_bytes) = export_test_tree(
            "tree-root-overlap",
            BTreeMap::from([
                ("/".to_string(), snow_path.clone()),
                ("/sub".to_string(), snow_path),
            ]),
        );
        let routes = HashMap::from([(
            format!("/v1/trees/{}", overlap_key.as_str()),
            ("application/octet-stream", overlap_bytes),
        )]);
        let (endpoint, overlap_server) = start_export_mock_http(routes).await;
        let overlap_client = mock_client_for(&endpoint);
        let overlap_dir = temp.path().join("overlap_export");
        let err = export_tree(&overlap_client, overlap_key.as_str(), None, &overlap_dir)
            .await
            .expect_err("root mount coexisting with another entry must be rejected");
        assert!(
            matches!(err, FsError::Validation(_)),
            "unexpected root-overlap error: {err:?}"
        );
        assert!(!overlap_dir.exists());
        overlap_server.abort();
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_manifest_rejects_mismatched_snow_path_without_touching_output_dir() {
        let temp = tempfile::tempdir().expect("tempdir");
        let output_dir = temp.path().join("mismatched_export");
        let (_manifest_a, snow_path_a, _blob_a) =
            export_test_manifest("manifest-a", "a.txt", b"manifest A");
        let (manifest_b, snow_path_b, _blob_b) =
            export_test_manifest("manifest-b", "b.txt", b"manifest B");
        assert_ne!(snow_path_a, snow_path_b);
        let client = mock_client_for("http://127.0.0.1:1");

        let err = export_manifest(&client, &snow_path_a, &manifest_b, &output_dir)
            .await
            .expect_err("mismatched manifest/snow path must be rejected");
        assert!(
            matches!(err, FsError::Integrity(_)),
            "unexpected mismatch error: {err:?}"
        );
        assert!(
            !output_dir.exists(),
            "mismatched export must fail before opening/creating output_dir"
        );
        assert_eq!(
            fs::read_dir(temp.path()).expect("read temp dir").count(),
            0,
            "no files may be written for a mismatched export"
        );
    }
}
