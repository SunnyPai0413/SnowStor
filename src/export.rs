//! 只读原子导出：把指定目录树（或子树）完整导出到一个**尚不存在的新目录**。
//! - 管什么：先全量预检目标边界和 Blob 完好性，再在同父目录建私有临时目录（`0700`）写完全部文件，最后一次原子改名发布。
//! - 会改哪里：只在 `--dest` 所在父目录下建临时目录并原子改名为 `--dest`（文件优先 reflink，权限剥离 setuid/setgid/sticky 只留 `0o0777`）。
//! - 绝不会碰什么：绝不写 SQLite，绝不改动 `blobs/`、`staging/`、`views/` 或 `data_root`，目标目录已存在立刻报错拒绝合并。
use std::collections::VecDeque;
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::marker::PhantomData;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};
use chrono::DateTime;

use crate::db::{MetaDb, TreeItem, TreePlan};
use crate::fs::{self as sfs, BlobStore, IngestMethod};
use crate::model::{validate_tree_name, validate_virtual_path, BlobHash, EntityMeta};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportReport {
    pub files_exported: usize,
    pub reflinked: usize,
    pub copied: usize,
    pub symlinks_exported: usize,
    pub dirs_created: usize,
}

fn enqueue_segs(queue: &mut VecDeque<Option<OsString>>, path: &Path, front: bool) {
    let iter = path.components().filter_map(|c| match c {
        Component::ParentDir => Some(None),
        Component::Normal(n) => Some(Some(n.to_os_string())),
        _ => None,
    });
    if front {
        for item in iter.rev() {
            queue.push_front(item);
        }
    } else {
        queue.extend(iter);
    }
}

/// 逐段展开路径里的软链（含悬空软链），用来核对目标绝不会绕进 `data_root`/`blobs/` 等受管理区域。
fn resolve_path(path: &Path) -> Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut queue = VecDeque::new();
    enqueue_segs(&mut queue, &abs, false);
    let mut cur = PathBuf::from("/");
    let mut hops = 0usize;
    while let Some(seg) = queue.pop_front() {
        let Some(name) = seg else {
            cur.pop();
            continue;
        };
        let candidate = cur.join(&name);
        match fs::symlink_metadata(&candidate) {
            Ok(m) if m.file_type().is_symlink() => {
                hops += 1;
                ensure!(
                    hops <= 40,
                    "too many symlink levels resolving {}",
                    path.display()
                );
                let target = fs::read_link(&candidate)?;
                if target.is_absolute() {
                    cur = PathBuf::from("/");
                }
                enqueue_segs(&mut queue, &target, true);
            }
            Ok(_) => cur.push(name),
            Err(e) if e.kind() == ErrorKind::NotFound => cur.push(name),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(cur)
}

fn split_dest(dest: &Path) -> Result<(&Path, &OsStr)> {
    let name = dest
        .file_name()
        .ok_or_else(|| anyhow!("invalid export destination: {}", dest.display()))?;
    let b = name.as_bytes();
    ensure!(
        !b.is_empty() && b != b"." && b != b".." && !b.contains(&0),
        "invalid export destination name: {}",
        dest.display()
    );
    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    Ok((parent, name))
}

fn ensure_not_managed(resolved_dest: &Path, store: &BlobStore) -> Result<()> {
    let views = store.data_root().join("views");
    let regions: [(&Path, &str); 4] = [
        (store.blobs_root(), "the blob store"),
        (store.staging_root(), "the staging area"),
        (views.as_path(), "the views area"),
        (store.data_root(), "the managed data root"),
    ];
    for (region, label) in regions {
        let r = resolve_path(region)?;
        if resolved_dest.starts_with(&r) || r.starts_with(resolved_dest) {
            bail!(
                "refusing to export into {label}: {}",
                resolved_dest.display()
            );
        }
    }
    Ok(())
}

fn build_export_plan(
    tree_name: &str,
    prefix: Option<&str>,
    plan: TreePlan,
) -> Result<Vec<(String, TreeItem)>> {
    let Some(prefix) = prefix else {
        return Ok(plan.entries.into_iter().collect());
    };
    ensure!(
        !plan.entries.is_empty(),
        "virtual path not found in {tree_name}: {prefix}"
    );
    let with_slash = format!("{prefix}/");
    let mut out = Vec::new();
    for (vpath, item) in plan.entries {
        if vpath == prefix {
            if matches!(item, TreeItem::File { .. } | TreeItem::Symlink(_)) {
                let leaf = prefix.rsplit('/').next().unwrap_or(prefix);
                return Ok(vec![(leaf.to_string(), item)]);
            }
            continue;
        }
        if let Some(rel) = vpath.strip_prefix(&with_slash) {
            if !rel.is_empty() {
                out.push((rel.to_string(), item));
            }
        }
    }
    Ok(out)
}

fn preflight_blobs(store: &BlobStore, plan: &[(String, TreeItem)]) -> Result<()> {
    for (_, item) in plan {
        let TreeItem::File { hash, .. } = item else {
            continue;
        };
        let st = store.stat_blob(hash).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                anyhow!("blob not found: {hash}")
            } else {
                anyhow!("failed to stat blob {hash}: {e}")
            }
        })?;
        ensure!(sfs::mode_is_file(&st), "blob {hash} is not a regular file");
    }
    Ok(())
}

/// 导出临时目录守卫：只要没走到最后原子改名并调用 `disarm()`，中途报错退出时 `Drop` 会自动把整个半成品目录树删干净。
struct StagingDirGuard<'a> {
    parent_fd: RawFd,
    name: OsString,
    armed: bool,
    _parent: PhantomData<&'a OwnedFd>,
}

impl<'a> StagingDirGuard<'a> {
    fn new(parent: &'a OwnedFd, name: OsString) -> Self {
        Self {
            parent_fd: parent.as_raw_fd(),
            name,
            armed: true,
            _parent: PhantomData,
        }
    }
    fn name(&self) -> &OsStr {
        &self.name
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
/// 任何前序步骤失败提前退出时，自动递归无跟随清理私有临时导出目录，保证绝不给用户留半成品。
impl Drop for StagingDirGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            // `Drop` 中不能抛错；尽力清掉私有 staging 目录，即使失败也不能掩盖导出本身的真实错误。
            let _ = sfs::remove_dir_tree_nofollow(self.parent_fd, &self.name);
        }
    }
}

fn create_staging_dir(parent_fd: RawFd) -> Result<OsString> {
    for _ in 0..16 {
        let name = sfs::unique_temp_name("export");
        match sfs::mkdirat(parent_fd, &name, 0o700) {
            Ok(()) => return Ok(name),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    bail!("failed to allocate unique export staging directory")
}

fn rel_components(rel: &str) -> Result<Vec<&str>> {
    let parts: Vec<&str> = rel.split('/').collect();
    ensure!(
        parts
            .iter()
            .all(|p| !p.is_empty() && *p != "." && *p != ".."),
        "invalid export relative path: {rel:?}"
    );
    Ok(parts)
}

fn open_rel_parent(staging_fd: RawFd, parts: &[&str]) -> Result<(OwnedFd, String)> {
    let (leaf, parents) = parts
        .split_last()
        .ok_or_else(|| anyhow!("empty export relative path"))?;
    let parent = sfs::open_or_create_dir_chain(staging_fd, parents, 0o755)?;
    Ok((parent, (*leaf).to_string()))
}

fn export_file(
    store: &BlobStore,
    staging_fd: RawFd,
    rel: &str,
    hash: &BlobHash,
    meta: &EntityMeta,
    report: &mut ExportReport,
) -> Result<()> {
    let parts = rel_components(rel)?;
    let (parent_fd, leaf) = open_rel_parent(staging_fd, &parts)?;
    let blob = store.open_blob(hash)?;
    let c_leaf =
        CString::new(leaf.as_str()).map_err(|_| anyhow!("invalid export filename: {leaf:?}"))?;
    // 用 O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC 在已锚定的 staging 父目录里排他创建导出文件，防软链劫持和覆盖同名文件。
    let flags = libc::O_CREAT | libc::O_EXCL | libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // 调用 Linux `openat` 相对父目录句柄新建 0600 导出文件。
    let fd = unsafe { libc::openat(parent_fd.as_raw_fd(), c_leaf.as_ptr(), flags, 0o600) };
    if fd < 0 {
        bail!(
            "failed to create export file {rel}: {}",
            std::io::Error::last_os_error()
        );
    }
    // 立刻把内核返回的裸 fd 交给 Rust `File` 托管，离开函数自动关闭。
    let dst = unsafe { File::from_raw_fd(fd) };
    match sfs::copy_or_clone_fd(&blob, &dst)? {
        IngestMethod::Reflink => report.reflinked += 1,
        _ => report.copied += 1,
    }
    // 只还原 `0o0777` 常规读写执行位，强制剥离 setuid/setgid/sticky 等危险特权位。
    sfs::fchmod_fd(dst.as_raw_fd(), meta.mode & 0o0777)?;
    if let Ok(parsed) = DateTime::parse_from_rfc3339(&meta.mtime) {
        sfs::futimens_fd(
            dst.as_raw_fd(),
            parsed.timestamp(),
            i64::from(parsed.timestamp_subsec_nanos()),
        )?;
    }
    report.files_exported += 1;
    Ok(())
}

fn export_symlink(
    staging_fd: RawFd,
    rel: &str,
    target: &str,
    report: &mut ExportReport,
) -> Result<()> {
    let parts = rel_components(rel)?;
    let (parent_fd, leaf) = open_rel_parent(staging_fd, &parts)?;
    sfs::symlinkat(OsStr::new(target), parent_fd.as_raw_fd(), OsStr::new(&leaf))?;
    report.symlinks_exported += 1;
    Ok(())
}

/// 原子导出整棵树或指定子树的主流程：
/// 1. 校验树名、路径与 `--dest` 不落入仓库托管区，读出共享 `TreePlan` 并预检所有待导出 Blob 都在盘上。
/// 2. 锚定 `--dest` 父目录句柄，二次核对真实路径（`/proc/self/fd`）不在托管区，并确认 `--dest` 尚不存在。
/// 3. 在同父目录建 `0700` 私有 staging 目录并挂上 `StagingDirGuard`，全程无跟随写入全部目录、文件（优先 reflink + 还原安全权限与 mtime）和软链。
/// 4. 把 staging 权限放开为 `0755`，调用 `renameat2(RENAME_NOREPLACE)` 瞬间原子发布为 `--dest` 并撤防守卫。
///
/// 中途报错或断电状态：原子改名前任何错误都会由 `StagingDirGuard` 自动删除整个临时目录，`--dest` 完全不出现；若极端断电只会在父目录留一个隐藏的 `.snowstor-export-...` 目录，不影响原仓库。
pub fn export_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree_name: &str,
    virtual_path: Option<&str>,
    dest: &Path,
) -> Result<ExportReport> {
    validate_tree_name(tree_name)?;
    let prefix = match virtual_path {
        Some(v) => {
            validate_virtual_path(v)?;
            Some(v)
        }
        None => None,
    };
    let (parent_path, dest_name) = split_dest(dest)?;
    ensure_not_managed(&resolve_path(parent_path)?.join(dest_name), store)?;
    let plan = db.load_tree_plan(tree_name, prefix)?;
    let plan = build_export_plan(tree_name, prefix, plan)?;
    preflight_blobs(store, &plan)?;

    fs::create_dir_all(parent_path)?;
    let parent_fd = sfs::open_dir_nofollow(parent_path).map_err(|e| {
        anyhow!(
            "failed to open export parent directory {}: {e}",
            parent_path.display()
        )
    })?;
    let real_parent = fs::read_link(format!("/proc/self/fd/{}", parent_fd.as_raw_fd()))?;
    ensure_not_managed(&real_parent.join(dest_name), store)?;
    match sfs::fstatat_nofollow(parent_fd.as_raw_fd(), dest_name) {
        Ok(_) => bail!("export destination already exists: {}", dest.display()),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }

    let mut guard = StagingDirGuard::new(&parent_fd, create_staging_dir(parent_fd.as_raw_fd())?);
    let staging_fd = sfs::openat_dir_nofollow(parent_fd.as_raw_fd(), guard.name())?;
    let mut report = ExportReport::default();
    for (rel, item) in &plan {
        if matches!(item, TreeItem::Dir | TreeItem::EmptyDir) {
            let parts = rel_components(rel)?;
            sfs::open_or_create_dir_chain(staging_fd.as_raw_fd(), &parts, 0o755)?;
            report.dirs_created += 1;
        }
    }
    for (rel, item) in &plan {
        if let TreeItem::File { hash, meta } = item {
            export_file(store, staging_fd.as_raw_fd(), rel, hash, meta, &mut report)?;
        }
    }
    for (rel, item) in &plan {
        if let TreeItem::Symlink(target) = item {
            export_symlink(staging_fd.as_raw_fd(), rel, target, &mut report)?;
        }
    }
    sfs::fchmod_fd(staging_fd.as_raw_fd(), 0o755)?;
    sfs::renameat2_noreplace(
        parent_fd.as_raw_fd(),
        guard.name(),
        parent_fd.as_raw_fd(),
        dest_name,
    )
    .map_err(|e| anyhow!("failed to publish export to {}: {e}", dest.display()))?;
    guard.disarm();
    Ok(report)
}
