//! Local filesystem implementation of the four-primitive [`BlobStore`] trait.
//!
//! Blobs live under `blobs/{hex[0..2]}/{hex[2..4]}/{algorithm}-{hex}` and are
//! published atomically from `staging/`: a staged file is fully written,
//! fsynced, hash-verified, chmodded to `0444`, and then renamed into place.
//! Ingest/export helpers add same-filesystem `reflink` (Linux `FICLONE` /
//! `copy_file_range`), optional dropzone-only `hardlink`, and streaming-copy
//! fallbacks without polluting the [`BlobStore`] trait.

use std::collections::VecDeque;
use std::ffi::{CString, OsStr, OsString};
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd};
use std::path::{Component, Path, PathBuf};

use bytes::Bytes;
use futures::{stream, StreamExt};
use sha2::{Digest, Sha256};
use snowstor_core::{BlobHash, HashAlgorithm};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::error::{StorageError, StorageResult};
use crate::{BlobStore, BoxFuture, ByteStream};

/// Directory under the data root holding content-addressed blobs.
pub const BLOBS_DIR: &str = "blobs";
/// Directory under the data root holding in-flight staging files.
pub const STAGING_DIR: &str = "staging";

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const COPY_RANGE_CHUNK_BYTES: usize = 1024 * 1024;

/// Which strategy produced a staged blob during local ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestMethod {
    /// Staged via Linux `FICLONE` ioctl or `copy_file_range` (zero-copy where supported).
    Reflink,
    /// Staged via a hardlink to the source file (only safe for dropzone sources).
    Hardlink,
    /// Staged via a streaming read/write copy.
    Copy,
    /// The target blob already existed; the staged duplicate was discarded.
    Deduplicated,
}

/// Options controlling [`LocalFsBlobStore::ingest_local_file`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LocalIngestOptions {
    /// Allow hardlinking the source file into staging.
    ///
    /// A hardlink shares the source inode, so the subsequent `chmod 0444` on
    /// the published blob also changes the source file's permissions. This
    /// must only be enabled for dropzone sources whose source path will be
    /// deleted by the caller after the SQLite commit succeeds. Mirror sources
    /// must never enable it; use [`LocalIngestOptions::reflink_or_copy`].
    pub allow_hardlink: bool,
    /// Skip reflink/copy_file_range attempts and go straight to hardlink/copy.
    pub disable_reflink: bool,
}

impl LocalIngestOptions {
    /// Reflink/copy_file_range first, then streaming copy fallback (mirror-safe).
    pub fn reflink_or_copy() -> Self {
        Self {
            allow_hardlink: false,
            disable_reflink: false,
        }
    }

    /// Try hardlink first (dropzone only), then streaming copy fallback.
    pub fn hardlink_or_copy() -> Self {
        Self {
            allow_hardlink: true,
            disable_reflink: true,
        }
    }

    /// Try reflink first, then hardlink when allowed, then streaming copy.
    pub fn dropzone_auto() -> Self {
        Self {
            allow_hardlink: true,
            disable_reflink: false,
        }
    }
}

/// Content-addressed blob storage rooted at a local data directory.
///
/// The directory layout is:
///
/// * `<data_root>/blobs/{hex[0..2]}/{hex[2..4]}/{algorithm}-{hex}` — immutable,
///   read-only (`0444`) blobs.
/// * `<data_root>/staging/` — same-filesystem temporary files for in-flight
///   puts and local ingest.
#[derive(Debug, Clone)]
pub struct LocalFsBlobStore {
    data_root: PathBuf,
    blobs_root: PathBuf,
    staging_root: PathBuf,
}

impl LocalFsBlobStore {
    /// Create a store rooted at `data_root`, ensuring `blobs/` and `staging/`
    /// exist.
    pub fn new(data_root: impl AsRef<Path>) -> StorageResult<Self> {
        let data_root = data_root.as_ref().to_path_buf();
        let blobs_root = data_root.join(BLOBS_DIR);
        let staging_root = data_root.join(STAGING_DIR);
        std::fs::create_dir_all(&blobs_root)?;
        std::fs::create_dir_all(&staging_root)?;
        Ok(Self {
            data_root,
            blobs_root,
            staging_root,
        })
    }

    /// Alias for [`LocalFsBlobStore::new`].
    pub fn open(data_root: impl AsRef<Path>) -> StorageResult<Self> {
        Self::new(data_root)
    }

    /// Return the configured data root.
    pub fn data_root(&self) -> &Path {
        &self.data_root
    }

    /// Return the `blobs/` root directory.
    pub fn blobs_root(&self) -> &Path {
        &self.blobs_root
    }

    /// Return the `staging/` directory.
    pub fn staging_root(&self) -> &Path {
        &self.staging_root
    }

    /// Resolve the physical path of `hash` under `blobs/`.
    ///
    /// The returned path is
    /// `<data_root>/blobs/{hex[0..2]}/{hex[2..4]}/{algorithm}-{hex}`.
    pub fn resolve_path(&self, hash: &BlobHash) -> PathBuf {
        self.blobs_root.join(hash.blob_rel_path())
    }

    /// Ingest a local source file under an already-known `hash`.
    ///
    /// Strategy order is: reflink (`FICLONE` / `copy_file_range`) unless
    /// disabled, then hardlink when `allow_hardlink` is set, then a streaming
    /// copy into `staging/`. The staged bytes are verified against `hash`,
    /// chmodded to `0444`, and atomically renamed into `blobs/`. If the target
    /// blob already exists the staged duplicate is discarded and
    /// [`IngestMethod::Deduplicated`] is returned.
    ///
    /// # Hardlink contract (dropzone only)
    ///
    /// When a hardlink is used, the staged file and the source file share one
    /// inode, so the `chmod 0444` applied to the published blob also changes
    /// the source file's mode (the source is never deleted or rewritten by
    /// this method). Consequently `allow_hardlink` is only valid for dropzone
    /// sources, whose source file is removed by the CLI after the SQLite
    /// commit succeeds. Mirror ingestion must use
    /// [`LocalIngestOptions::reflink_or_copy`] /
    /// [`LocalFsBlobStore::ingest_reflink_or_copy`] (`allow_hardlink = false`)
    /// so the source directory's files keep their mode, mtime, and inode.
    ///
    /// Permission restoration for hardlinked sources is best-effort and only
    /// applies before the blob is published: on deduplication or on a failure
    /// before the staged file is renamed into `blobs/`, the source file's
    /// original mode is restored. If the rename into `blobs/` succeeds but a
    /// subsequent step (such as syncing the shard directory) fails, the source
    /// permissions are deliberately left at `0444` because restoring them
    /// would also make the published shared-inode blob writable, violating the
    /// immutable `0444` blob contract; the caller keeps its source file on
    /// ingest failure.
    pub async fn ingest_local_file(
        &self,
        hash: &BlobHash,
        source: impl AsRef<Path>,
        options: LocalIngestOptions,
    ) -> StorageResult<IngestMethod> {
        if hash.algorithm() != HashAlgorithm::Sha256 {
            return Err(StorageError::UnsupportedAlgorithm);
        }

        let source = source.as_ref();
        let source_meta = tokio::fs::metadata(source).await?;
        if !source_meta.is_file() {
            return Err(StorageError::InvalidState(format!(
                "ingest source is not a regular file: {}",
                source.display()
            )));
        }
        let original_permissions = source_meta.permissions();

        let temp = tempfile::Builder::new()
            .prefix("staging-")
            .tempfile_in(&self.staging_root)?;
        let temp_path = temp.into_temp_path();

        let mut method: Option<IngestMethod> = None;
        let mut hardlinked = false;

        if !options.disable_reflink {
            match try_reflink(source, temp_path.as_ref()) {
                Ok(true) => method = Some(IngestMethod::Reflink),
                Ok(false) => {}
                Err(err) => return Err(err.into()),
            }
        }

        if method.is_none() && options.allow_hardlink {
            match tokio::fs::remove_file(&temp_path).await {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
            match tokio::fs::hard_link(source, &temp_path).await {
                Ok(()) => {
                    method = Some(IngestMethod::Hardlink);
                    hardlinked = true;
                }
                Err(_) => {
                    // Fall through to the streaming copy fallback.
                }
            }
        }

        if method.is_none() {
            copy_file_streaming(source, temp_path.as_ref()).await?;
            method = Some(IngestMethod::Copy);
        }

        let actual_hex = compute_file_sha256_hex(temp_path.as_ref()).await?;
        if actual_hex != hash.hex() {
            return Err(StorageError::IntegrityMismatch {
                expected: hash.to_string(),
                actual: format!("sha256-{actual_hex}"),
            });
        }

        if let Err(err) =
            tokio::fs::set_permissions(&temp_path, std::fs::Permissions::from_mode(0o444)).await
        {
            if hardlinked {
                let _ = restore_permissions(source, &original_permissions).await;
            }
            return Err(err.into());
        }

        match self.finalize_staged_file(hash, temp_path.as_ref()).await {
            Ok(FinalizeOutcome::Created) => Ok(method.unwrap_or(IngestMethod::Copy)),
            Ok(FinalizeOutcome::Deduplicated) => {
                if hardlinked {
                    restore_permissions(source, &original_permissions).await?;
                }
                Ok(IngestMethod::Deduplicated)
            }
            Err(FinalizeError::BeforePublish(err)) => {
                if hardlinked {
                    if let Err(restore_err) =
                        restore_permissions(source, &original_permissions).await
                    {
                        return Err(StorageError::InvalidState(format!(
                            "{err}; additionally failed to restore source permissions: {restore_err}"
                        )));
                    }
                }
                Err(err)
            }
            Err(FinalizeError::AfterPublish(err)) => {
                // The staged file has already been renamed into `blobs/`. When
                // it was hardlinked to the source, restoring the source mode
                // would also make the published blob writable, violating the
                // immutable `0444` blob contract. Leave the shared inode at
                // `0444`; the caller keeps its source on ingest failure.
                Err(err)
            }
        }
    }

    /// Convenience wrapper: reflink-or-copy ingestion (never hardlinks).
    pub async fn ingest_reflink_or_copy(
        &self,
        hash: &BlobHash,
        source: impl AsRef<Path>,
    ) -> StorageResult<IngestMethod> {
        self.ingest_local_file(hash, source, LocalIngestOptions::reflink_or_copy())
            .await
    }

    /// Convenience wrapper: hardlink-or-copy ingestion for dropzone sources.
    pub async fn ingest_hardlink_or_copy(
        &self,
        hash: &BlobHash,
        source: impl AsRef<Path>,
    ) -> StorageResult<IngestMethod> {
        self.ingest_local_file(hash, source, LocalIngestOptions::hardlink_or_copy())
            .await
    }

    /// Export a stored blob to `dest`, preferring a reflink/copy_file_range and
    /// falling back to a streaming copy. Missing parent directories are
    /// created. The blob is written to a temporary file inside the destination
    /// parent directory and atomically renamed over `dest`, so an existing
    /// destination (including a `0444` read-only regular file) is replaced
    /// without an unlink-then-create window. The source blob is never modified
    /// and remains `0444`.
    ///
    /// # O(1) export safety contract
    ///
    /// Export performs a fixed, O(1)-with-respect-to-blob-count set of checks
    /// before creating or replacing anything:
    ///
    /// 1. The canonical `blobs/` root and the destination parent path are
    ///    normalized component by component, following symlinks and treating
    ///    missing components as directories to be created. If `dest`, any
    ///    parent component it traverses, or its normalized location enters
    ///    `blobs/` (including through a symlinked directory, a dangling
    ///    intermediate directory symlink pointing into `blobs/`, a missing
    ///    component followed by `..` that lexically escapes again, or `dest`
    ///    being any blob file inside `blobs/`), export refuses with
    ///    [`StorageError::InvalidState`] before creating anything. Missing
    ///    parent directories are created only from the normalized parent path,
    ///    so validation and creation share the same path semantics.
    /// 2. If `dest` is a symlink, a live symlink is checked not to resolve
    ///    into `blobs/`; a dangling symlink whose link target contains `..` or
    ///    points into `blobs/` is rejected with [`StorageError::InvalidState`].
    ///    A live symlink pointing outside `blobs/` is replaced atomically as
    ///    the symlink entry itself without following or writing its target.
    /// 3. If `dest` exists (or resolves) to the source blob's inode, compared
    ///    by `(dev, ino)`, export refuses with [`StorageError::InvalidState`].
    ///    This also rejects hardlinks to the source inode.
    ///
    /// Every blocking filesystem operation (canonicalization, `open`/`openat`,
    /// `renameat`, `FICLONE`/`sync_all`, and failure cleanup) runs inside
    /// [`tokio::task::spawn_blocking`]. Validation and publication happen
    /// relative to a pinned destination parent directory descriptor, so a
    /// concurrent swap of the destination parent path cannot redirect
    /// unlinking or writing into `blobs/`.
    ///
    /// # Explicitly out of scope
    ///
    /// A privileged external `bind mount` that mounts `blobs/` or one of its
    /// subdirectories onto an unrelated path outside the data root is **not**
    /// within the user-space export path checks. Detecting it would require an
    /// O(N) recursive scan of `blobs/` or an in-memory inode index; neither is
    /// used. Hardlinks to *other* stored blobs outside `blobs/` are likewise
    /// not scanned for. A missing source blob returns
    /// [`StorageError::NotFound`].
    pub async fn export_to_path(
        &self,
        hash: &BlobHash,
        dest: impl AsRef<Path>,
    ) -> StorageResult<()> {
        let source = self.resolve_path(hash);
        let blobs_root = self.blobs_root.clone();
        let dest = dest.as_ref().to_path_buf();
        let hash_label = hash.to_string();

        tokio::task::spawn_blocking(move || {
            export_to_path_blocking(&source, &blobs_root, &dest, &hash_label)
        })
        .await
        .map_err(|err| {
            StorageError::InvalidState(format!("export blocking task failed: {err}"))
        })?
    }

    /// Flush all dirty filesystem data for the filesystem containing the data
    /// root. Uses Linux `syncfs(2)` and falls back to fsyncing `blobs/` and
    /// `staging/` directories when `syncfs` is unavailable or fails.
    pub fn sync_filesystem(&self) -> StorageResult<()> {
        #[cfg(target_os = "linux")]
        {
            let dir = std::fs::File::open(&self.data_root)?;
            let rc = unsafe { libc::syncfs(dir.as_raw_fd()) };
            if rc == 0 {
                return Ok(());
            }
        }
        sync_dir(&self.blobs_root)?;
        sync_dir(&self.staging_root)?;
        Ok(())
    }

    /// Alias for [`LocalFsBlobStore::sync_filesystem`].
    pub fn syncfs(&self) -> StorageResult<()> {
        self.sync_filesystem()
    }

    async fn finalize_staged_file(
        &self,
        hash: &BlobHash,
        temp_path: &Path,
    ) -> Result<FinalizeOutcome, FinalizeError> {
        let target = self.resolve_path(hash);
        if let Some(parent) = target.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|err| FinalizeError::BeforePublish(err.into()))?;
        }

        match tokio::fs::symlink_metadata(&target).await {
            Ok(meta) if meta.is_file() => {
                match tokio::fs::remove_file(temp_path).await {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(FinalizeError::BeforePublish(err.into())),
                }
                Ok(FinalizeOutcome::Deduplicated)
            }
            Ok(_) => Err(FinalizeError::BeforePublish(StorageError::InvalidState(
                format!(
                    "blob target path exists and is not a regular file: {}",
                    target.display()
                ),
            ))),
            Err(err) if err.kind() == ErrorKind::NotFound => {
                tokio::fs::rename(temp_path, &target)
                    .await
                    .map_err(|err| FinalizeError::BeforePublish(err.into()))?;
                if let Some(parent) = target.parent() {
                    sync_dir(parent).map_err(FinalizeError::AfterPublish)?;
                }
                Ok(FinalizeOutcome::Created)
            }
            Err(err) => Err(FinalizeError::BeforePublish(err.into())),
        }
    }
}

struct PinnedParentDir {
    file: std::fs::File,
    canonical_path: PathBuf,
}

impl PinnedParentDir {
    fn open(parent: &Path) -> StorageResult<Self> {
        let c_parent = CString::new(parent.as_os_str().as_bytes()).map_err(|_| {
            StorageError::InvalidState(format!(
                "export destination parent path contains NUL: {}",
                parent.display()
            ))
        })?;
        let fd = unsafe {
            libc::open(
                c_parent.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        let canonical_path = pinned_directory_path(&file, parent)?;
        Ok(Self {
            file,
            canonical_path,
        })
    }

    fn ensure_outside_blobs(&self, canonical_blobs_root: &Path, dest: &Path) -> StorageResult<()> {
        if self.canonical_path.starts_with(canonical_blobs_root) {
            return Err(refuse_into_blobs(dest));
        }
        Ok(())
    }

    fn entry_path(&self, name: &OsStr) -> PathBuf {
        pinned_entry_path(&self.file, &self.canonical_path, name)
    }
}

struct TempEntryCleanup<'a> {
    dir: &'a std::fs::File,
    name: CString,
    armed: bool,
}

impl Drop for TempEntryCleanup<'_> {
    fn drop(&mut self) {
        if self.armed {
            unsafe {
                libc::unlinkat(self.dir.as_raw_fd(), self.name.as_ptr(), 0);
            }
        }
    }
}

fn pinned_directory_path(file: &std::fs::File, fallback_parent: &Path) -> StorageResult<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        let _ = fallback_parent;
        let link_path = format!("/proc/self/fd/{}", file.as_raw_fd());
        let path = std::fs::read_link(&link_path)?;
        if path.is_absolute() {
            Ok(path)
        } else {
            Ok(std::env::current_dir()?.join(path))
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        Ok(std::fs::canonicalize(fallback_parent)?)
    }
}

fn pinned_entry_path(file: &std::fs::File, canonical_parent: &Path, name: &OsStr) -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        let _ = canonical_parent;
        PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd())).join(name)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        canonical_parent.join(name)
    }
}

fn c_string_from_os_str(value: &OsStr, dest: &Path) -> StorageResult<CString> {
    CString::new(value.as_bytes()).map_err(|_| {
        StorageError::InvalidState(format!(
            "export destination contains NUL byte: {}",
            dest.display()
        ))
    })
}

fn create_temp_export_file(dir: &std::fs::File) -> StorageResult<(CString, std::fs::File)> {
    for _ in 0..8 {
        let name = format!(".snowstor-export-{}.tmp", uuid::Uuid::new_v4());
        let c_name = CString::new(name).map_err(|_| {
            StorageError::InvalidState("temporary export file name contains NUL".to_string())
        })?;
        let fd = unsafe {
            libc::openat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o666 as libc::mode_t,
            )
        };
        if fd >= 0 {
            return Ok((c_name, unsafe { std::fs::File::from_raw_fd(fd) }));
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == ErrorKind::AlreadyExists {
            continue;
        }
        return Err(err.into());
    }
    Err(StorageError::InvalidState(
        "could not allocate a temporary export file in destination directory".to_string(),
    ))
}

fn copy_into_temp_file(source: &Path, temp_file: &mut std::fs::File) -> StorageResult<()> {
    use std::io::{Read, Write};

    let mut src = std::fs::File::open(source)?;
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        temp_file.write_all(&buf[..n])?;
    }
    temp_file.flush()?;
    temp_file.sync_all()?;
    Ok(())
}

fn refuse_into_blobs(dest: &Path) -> StorageError {
    StorageError::InvalidState(format!(
        "refusing to export blob into the blob store directory: {}",
        dest.display()
    ))
}

/// Execute the whole export synchronously on a blocking thread.
///
/// All filesystem work is O(1) with respect to the number of stored blobs: no
/// recursive scan of `blobs/` and no in-memory inode index is ever built.
fn export_to_path_blocking(
    source: &Path,
    blobs_root: &Path,
    dest: &Path,
    hash_label: &str,
) -> StorageResult<()> {
    let source_meta = match std::fs::metadata(source) {
        Ok(meta) if meta.is_file() => meta,
        Ok(_) => {
            return Err(StorageError::InvalidState(format!(
                "blob path is not a regular file: {}",
                source.display()
            )));
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Err(StorageError::NotFound(hash_label.to_string()));
        }
        Err(err) => return Err(err.into()),
    };

    let canonical_blobs_root = std::fs::canonicalize(blobs_root)?;

    let file_name = match dest.file_name() {
        Some(name) => name.to_os_string(),
        None => {
            return Err(StorageError::InvalidState(format!(
                "invalid export destination path: {}",
                dest.display()
            )));
        }
    };
    let parent = match dest.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };

    // Reject by location first, without following a final symlink: a symlink
    // (live or dangling) that itself lives inside `blobs/` must never be
    // unlinked/replaced by export, even if it points outside. The parent path
    // is resolved component by component (following symlinks and continuing
    // past missing components) and any traversal through `blobs/` is rejected,
    // even if a later `..` would lexically escape again.
    let resolved_parent = canonicalize_target(parent, &canonical_blobs_root)?;
    let entry_path = resolved_parent.join(&file_name);
    if entry_path.starts_with(&canonical_blobs_root) {
        return Err(refuse_into_blobs(dest));
    }

    // Reject target symlinks pointing into `blobs/` (including dangling ones),
    // and conservatively reject dangling symlink targets containing `..`.
    check_final_symlink_safety(&entry_path, dest, &canonical_blobs_root)?;

    // Follow the destination itself to catch symlinks pointing into `blobs/`
    // from outside, including dangling intermediate directory symlinks.
    let resolved = canonicalize_target(&entry_path, &canonical_blobs_root)?;
    if resolved.starts_with(&canonical_blobs_root) {
        return Err(refuse_into_blobs(dest));
    }

    // Create missing parent directories from the normalized parent path rather
    // than the raw path, so validation and directory creation use identical
    // path semantics and nothing can be created inside `blobs/`.
    std::fs::create_dir_all(&resolved_parent)?;

    // Pin the destination parent directory with a descriptor and perform every
    // remaining check and mutation relative to that pinned directory
    // (`openat`/`renameat`/`unlinkat` and `/proc/self/fd` lookups on Linux),
    // so a concurrent replacement of the parent path with a symlink into
    // `blobs/` cannot redirect an unlink, create, or rename onto a stored blob.
    let pinned_parent = PinnedParentDir::open(&resolved_parent)?;
    pinned_parent.ensure_outside_blobs(&canonical_blobs_root, dest)?;
    ensure_destination_in_pinned_parent(
        &pinned_parent,
        &file_name,
        dest,
        &source_meta,
        &canonical_blobs_root,
    )?;

    let dest_c_name = c_string_from_os_str(&file_name, dest)?;
    let (temp_name, mut temp_file) = create_temp_export_file(&pinned_parent.file)?;
    let mut cleanup = TempEntryCleanup {
        dir: &pinned_parent.file,
        name: temp_name,
        armed: true,
    };

    match try_reflink_into_file(source, &mut temp_file) {
        Ok(true) => {}
        Ok(false) => copy_into_temp_file(source, &mut temp_file)?,
        Err(err) => return Err(err.into()),
    }

    let rc = unsafe {
        libc::renameat(
            pinned_parent.file.as_raw_fd(),
            cleanup.name.as_ptr(),
            pinned_parent.file.as_raw_fd(),
            dest_c_name.as_ptr(),
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    cleanup.armed = false;
    Ok(())
}

/// Check a final destination symlink before any directories are created.
///
/// - A live symlink is validated via its resolved path by the caller; here
///   only dangling symlinks get the conservative `..` / `blobs/` rejection.
/// - A dangling symlink whose link target contains a `..` component or points
///   inside `blobs/` is rejected with [`StorageError::InvalidState`].
fn check_final_symlink_safety(
    entry_path: &Path,
    dest_display: &Path,
    canonical_blobs_root: &Path,
) -> StorageResult<()> {
    let meta = match std::fs::symlink_metadata(entry_path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    if !meta.file_type().is_symlink() {
        return Ok(());
    }

    let link = std::fs::read_link(entry_path)?;
    match std::fs::metadata(entry_path) {
        Ok(_) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            if link
                .components()
                .any(|component| matches!(component, Component::ParentDir))
            {
                return Err(StorageError::InvalidState(format!(
                    "refusing to export blob over dangling symlink with '..' target: {}",
                    dest_display.display()
                )));
            }
            let parent = match entry_path.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => parent,
                _ => Path::new("."),
            };
            let target = if link.is_absolute() {
                link
            } else {
                parent.join(link)
            };
            let resolved = canonicalize_target(&target, canonical_blobs_root)?;
            if resolved.starts_with(canonical_blobs_root) {
                return Err(refuse_into_blobs(dest_display));
            }
            Ok(())
        }
        Err(err) => Err(err.into()),
    }
}

fn ensure_destination_in_pinned_parent(
    pinned_parent: &PinnedParentDir,
    file_name: &OsStr,
    dest_display: &Path,
    source_meta: &std::fs::Metadata,
    canonical_blobs_root: &Path,
) -> StorageResult<()> {
    if pinned_parent
        .canonical_path
        .join(file_name)
        .starts_with(canonical_blobs_root)
    {
        return Err(refuse_into_blobs(dest_display));
    }

    let entry_path = pinned_parent.entry_path(file_name);
    let entry_meta = match std::fs::symlink_metadata(&entry_path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };

    if entry_meta.file_type().is_symlink() {
        let link = std::fs::read_link(&entry_path)?;
        match std::fs::metadata(&entry_path) {
            Ok(followed_meta) => {
                let target = if link.is_absolute() {
                    link
                } else {
                    pinned_parent.canonical_path.join(&link)
                };
                let resolved = canonicalize_target(&target, canonical_blobs_root)?;
                if resolved.starts_with(canonical_blobs_root) {
                    return Err(refuse_into_blobs(dest_display));
                }
                // A live symlink outside `blobs/` is replaced atomically as
                // the symlink entry itself; still refuse to replace one that
                // resolves to the source blob's inode.
                verify_destination_metadata(&followed_meta, source_meta, dest_display)?;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                // Dangling symlink: reject link targets containing `..` or
                // pointing inside `blobs/`.
                if link
                    .components()
                    .any(|component| matches!(component, Component::ParentDir))
                {
                    return Err(StorageError::InvalidState(format!(
                        "refusing to export blob over dangling symlink with '..' target: {}",
                        dest_display.display()
                    )));
                }
                let target = if link.is_absolute() {
                    link
                } else {
                    pinned_parent.canonical_path.join(&link)
                };
                let resolved = canonicalize_target(&target, canonical_blobs_root)?;
                if resolved.starts_with(canonical_blobs_root) {
                    return Err(refuse_into_blobs(dest_display));
                }
            }
            Err(err) => return Err(err.into()),
        }
    } else {
        verify_destination_metadata(&entry_meta, source_meta, dest_display)?;
    }

    Ok(())
}

fn verify_destination_metadata(
    dest_meta: &std::fs::Metadata,
    source_meta: &std::fs::Metadata,
    dest_display: &Path,
) -> StorageResult<()> {
    if is_same_file(source_meta, dest_meta) {
        return Err(StorageError::InvalidState(format!(
            "refusing to export blob onto its own source inode: {}",
            dest_display.display()
        )));
    }
    Ok(())
}

enum FinalizeOutcome {
    Created,
    Deduplicated,
}

enum FinalizeError {
    /// Failed before the staged file was renamed into `blobs/`.
    BeforePublish(StorageError),
    /// Failed after the staged file was already renamed into `blobs/`.
    AfterPublish(StorageError),
}

impl FinalizeError {
    fn into_error(self) -> StorageError {
        match self {
            FinalizeError::BeforePublish(err) | FinalizeError::AfterPublish(err) => err,
        }
    }
}

fn is_same_file(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    a.dev() == b.dev() && a.ino() == b.ino()
}

enum PendingPathComponent {
    ParentDir,
    Normal(OsString),
}

/// Resolve `dest` to a canonical path even when trailing components do not
/// exist yet. Every component is walked from the filesystem root; symlinks are
/// expanded component by component (bounded to avoid loops), including
/// dangling intermediate directory symlinks and a dangling final destination
/// symlink. Missing components are treated as directories that will be created
/// and the walk continues past them, so a later `..` can return to an existing
/// directory and any symlink encountered there is still followed.
///
/// If the walk enters `canonical_blobs_root`, or a missing component would be
/// created inside it, resolution fails with [`StorageError::InvalidState`].
/// This rejects a path that traverses `blobs/` even when a later `..` would
/// lexically escape again, keeping validation and directory creation aligned.
fn canonicalize_target(
    dest: &Path,
    canonical_blobs_root: &Path,
) -> StorageResult<PathBuf> {
    let absolute = if dest.is_absolute() {
        dest.to_path_buf()
    } else {
        std::env::current_dir()?.join(dest)
    };

    let mut pending: VecDeque<PendingPathComponent> = VecDeque::new();
    for component in absolute.components() {
        match component {
            Component::RootDir | Component::Prefix(_) => {}
            Component::CurDir => {}
            Component::ParentDir => pending.push_back(PendingPathComponent::ParentDir),
            Component::Normal(name) => {
                pending.push_back(PendingPathComponent::Normal(name.to_os_string()));
            }
        }
    }

    let mut resolved = PathBuf::from("/");
    let mut symlink_hops = 0usize;
    while let Some(component) = pending.pop_front() {
        match component {
            PendingPathComponent::ParentDir => {
                resolved.pop();
            }
            PendingPathComponent::Normal(name) => {
                let candidate = resolved.join(Path::new(&name));
                if candidate.starts_with(canonical_blobs_root) {
                    return Err(refuse_into_blobs(dest));
                }
                match std::fs::symlink_metadata(&candidate) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        symlink_hops += 1;
                        if symlink_hops > 40 {
                            return Err(StorageError::InvalidState(format!(
                                "too many symlink levels while resolving export destination: {}",
                                dest.display()
                            )));
                        }
                        let link = std::fs::read_link(&candidate)?;
                        if link.is_absolute() {
                            resolved = PathBuf::from("/");
                        }
                        let mut link_components: Vec<PendingPathComponent> = Vec::new();
                        for link_component in link.components() {
                            match link_component {
                                Component::RootDir | Component::Prefix(_) => {}
                                Component::CurDir => {}
                                Component::ParentDir => {
                                    link_components.push(PendingPathComponent::ParentDir);
                                }
                                Component::Normal(link_name) => {
                                    link_components.push(PendingPathComponent::Normal(
                                        link_name.to_os_string(),
                                    ));
                                }
                            }
                        }
                        for link_component in link_components.into_iter().rev() {
                            pending.push_front(link_component);
                        }
                    }
                    Ok(_) => {
                        resolved.push(Path::new(&name));
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        // Treat the missing component as a directory that will
                        // be created and keep walking the remaining components.
                        resolved.push(Path::new(&name));
                    }
                    Err(err) => return Err(err.into()),
                }
                if resolved.starts_with(canonical_blobs_root) {
                    return Err(refuse_into_blobs(dest));
                }
            }
        }
    }
    if resolved.starts_with(canonical_blobs_root) {
        return Err(refuse_into_blobs(dest));
    }
    Ok(resolved)
}

impl BlobStore for LocalFsBlobStore {
    fn put<'a>(
        &'a self,
        hash: &'a BlobHash,
        stream: ByteStream,
    ) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            if hash.algorithm() != HashAlgorithm::Sha256 {
                return Err(StorageError::UnsupportedAlgorithm);
            }

            let temp = tempfile::Builder::new()
                .prefix("staging-")
                .tempfile_in(&self.staging_root)?;
            let temp_path = temp.into_temp_path();

            let mut file = tokio::fs::File::create(&temp_path).await?;
            let mut hasher = Sha256::new();
            let mut stream = stream;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                hasher.update(&chunk);
                file.write_all(&chunk).await?;
            }
            file.flush().await?;
            file.sync_all().await?;
            drop(file);

            let actual_hex = hex::encode(hasher.finalize());
            if actual_hex != hash.hex() {
                return Err(StorageError::IntegrityMismatch {
                    expected: hash.to_string(),
                    actual: format!("sha256-{actual_hex}"),
                });
            }

            tokio::fs::set_permissions(&temp_path, std::fs::Permissions::from_mode(0o444)).await?;
            self.finalize_staged_file(hash, temp_path.as_ref())
                .await
                .map_err(FinalizeError::into_error)?;
            Ok(())
        })
    }

    fn get<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<ByteStream>> {
        Box::pin(async move {
            let path = self.resolve_path(hash);
            match tokio::fs::File::open(&path).await {
                Ok(file) => Ok(file_byte_stream(file)),
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    Err(StorageError::NotFound(hash.to_string()))
                }
                Err(err) => Err(err.into()),
            }
        })
    }

    fn exists<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<bool>> {
        Box::pin(async move {
            let path = self.resolve_path(hash);
            match tokio::fs::metadata(&path).await {
                Ok(meta) => Ok(meta.is_file()),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
                Err(err) => Err(err.into()),
            }
        })
    }

    fn delete<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            let path = self.resolve_path(hash);
            match tokio::fs::remove_file(&path).await {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err.into()),
            }
        })
    }
}

fn file_byte_stream(file: tokio::fs::File) -> ByteStream {
    struct ReadState {
        file: tokio::fs::File,
        buf: Vec<u8>,
    }

    let state = ReadState {
        file,
        buf: vec![0u8; STREAM_CHUNK_BYTES],
    };

    Box::pin(stream::unfold(state, |state| async move {
        let ReadState { mut file, mut buf } = state;
        match file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                let chunk = Bytes::copy_from_slice(&buf[..n]);
                Some((Ok(chunk), ReadState { file, buf }))
            }
            Err(err) => Some((Err(StorageError::Io(err)), ReadState { file, buf })),
        }
    }))
}

async fn compute_file_sha256_hex(path: &Path) -> StorageResult<String> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

async fn copy_file_streaming(source: &Path, dest: &Path) -> StorageResult<()> {
    let mut src = tokio::fs::File::open(source).await?;
    let mut dst = tokio::fs::File::create(dest).await?;
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    loop {
        let n = src.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n]).await?;
    }
    dst.flush().await?;
    dst.sync_all().await?;
    Ok(())
}

async fn restore_permissions(path: &Path, permissions: &std::fs::Permissions) -> StorageResult<()> {
    tokio::fs::set_permissions(path, permissions.clone()).await?;
    Ok(())
}

fn sync_dir(dir: &Path) -> StorageResult<()> {
    let file = std::fs::File::open(dir)?;
    file.sync_all()?;
    Ok(())
}

/// Attempt a same-filesystem reflink of `source` to `dest`.
///
/// Returns `Ok(true)` when either `FICLONE` or `copy_file_range` completed,
/// `Ok(false)` when neither is available (the destination is truncated and the
/// caller should fall back to a streaming copy), or an I/O error when the
/// source/destination could not be opened or synced.
fn try_reflink(source: &Path, dest: &Path) -> std::io::Result<bool> {
    let src = std::fs::File::open(source)?;
    let mut dst = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(dest)?;
    reflink_or_copy_range(&src, &mut dst)
}

/// Attempt a same-filesystem reflink of `source` into an already-open
/// destination file descriptor (used by the race-safe export path).
fn try_reflink_into_file(source: &Path, dest: &mut std::fs::File) -> std::io::Result<bool> {
    let src = std::fs::File::open(source)?;
    reflink_or_copy_range(&src, dest)
}

fn reflink_or_copy_range(
    source: &std::fs::File,
    destination: &mut std::fs::File,
) -> std::io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::io::{Seek, SeekFrom};

        // Linux `FS_IOC_FICLONE` = _IOW(0x94, 9, int).
        const FICLONE: libc::c_ulong = 0x4004_9409;

        let rc = unsafe { libc::ioctl(destination.as_raw_fd(), FICLONE, source.as_raw_fd()) };
        if rc == 0 {
            destination.sync_all()?;
            return Ok(true);
        }

        // FICLONE is unavailable (for example ext4/tmpfs/overlayfs); try the
        // kernel-side copy_file_range before falling back to userspace copying.
        destination.set_len(0)?;
        destination.seek(SeekFrom::Start(0))?;
        loop {
            let n = unsafe {
                libc::copy_file_range(
                    source.as_raw_fd(),
                    std::ptr::null_mut(),
                    destination.as_raw_fd(),
                    std::ptr::null_mut(),
                    COPY_RANGE_CHUNK_BYTES,
                    0,
                )
            };
            if n > 0 {
                continue;
            }
            if n == 0 {
                destination.sync_all()?;
                return Ok(true);
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            let _ = destination.set_len(0);
            let _ = destination.seek(SeekFrom::Start(0));
            return Ok(false);
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = (source, destination);
        Ok(false)
    }
}
