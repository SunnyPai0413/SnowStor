//! 只读原子导出：把指定目录树（或子树）完整导出到一个**尚不存在的新目录**。
//! - 管什么：先全量预检目标边界和 Blob 完好性，再在同父目录建私有临时目录（`0700`）写完全部文件，最后一次原子改名发布。
//! - 会改哪里：只在 `--dest` 所在父目录下建临时目录并原子改名为 `--dest`（文件优先 reflink，文件和目录权限剥离 setuid/setgid/sticky 只留 `0o0777`）。
//! - 绝不会碰什么：绝不写 SQLite，绝不改动 `blobs/`、`staging/`、`views/` 或 `data_root`，目标目录已存在立刻报错拒绝合并。
use std::collections::{HashMap, VecDeque};
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::marker::PhantomData;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Context, Result};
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

#[derive(Default)]
struct ExportPlan<'a> {
    root: Option<&'a EntityMeta>,
    dirs: Vec<(&'a str, Option<&'a EntityMeta>)>,
    files: Vec<(&'a str, &'a BlobHash, &'a EntityMeta)>,
    symlinks: Vec<(&'a str, &'a str, &'a EntityMeta)>,
}

fn build_export_plan<'a>(
    prefix: Option<&str>,
    plan: &'a TreePlan,
    non_file_meta: &'a HashMap<String, EntityMeta>,
) -> Result<ExportPlan<'a>> {
    let mut out = ExportPlan::default();
    if let Some(prefix) = prefix {
        ensure!(
            !plan.entries.is_empty(),
            "virtual path not found in {}: {prefix}",
            plan.tree_name
        );
    }
    for (vpath, item) in &plan.entries {
        let rel = match prefix {
            None => vpath.as_str(),
            Some(p) if vpath == p => {
                if matches!(item, TreeItem::Dir | TreeItem::EmptyDir) {
                    // 导出子树时，目标目录本身就是所选目录。
                    out.root = non_file_meta.get(vpath);
                    continue;
                }
                vpath
                    .rsplit_once('/')
                    .map_or(vpath.as_str(), |(_, leaf)| leaf)
            }
            Some(p) => {
                // 跳过 TreePlan 补齐的、位于所选子树之外的隐式祖先。
                let Some(rel) = vpath.strip_prefix(p).and_then(|s| s.strip_prefix('/')) else {
                    continue;
                };
                rel
            }
        };
        match item {
            TreeItem::Dir | TreeItem::EmptyDir => out.dirs.push((rel, non_file_meta.get(vpath))),
            TreeItem::File { hash, meta } => out.files.push((rel, hash, meta)),
            TreeItem::Symlink(target) => {
                let meta = non_file_meta
                    .get(vpath)
                    .ok_or_else(|| anyhow!("missing symlink metadata: {vpath}"))?;
                out.symlinks.push((rel, target, meta));
            }
        }
    }
    out.dirs
        .sort_by_cached_key(|(rel, _)| rel.split('/').count());
    Ok(out)
}

fn preflight_blobs(store: &BlobStore, plan: &ExportPlan<'_>) -> Result<()> {
    for &(_, hash, _) in &plan.files {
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

fn open_rel_parent(staging_fd: RawFd, rel: &str) -> Result<(OwnedFd, &OsStr)> {
    let parts = rel_components(rel)?;
    let parent = sfs::open_parent_nofollow(staging_fd, &parts)?;
    let &leaf = parts
        .last()
        .ok_or_else(|| anyhow!("empty export relative path"))?;
    Ok((parent, OsStr::new(leaf)))
}

fn restore_owner(
    rel: &str,
    meta: &EntityMeta,
    op: &str,
    chown: impl FnOnce(u32, u32) -> std::io::Result<()>,
) -> Result<()> {
    if meta.uid.is_none() && meta.gid.is_none() {
        return Ok(());
    }
    // POSIX 的 -1 表示保留当前值，不能把显式记录的 -1 当作还原成功。
    ensure!(
        meta.uid != Some(u32::MAX) && meta.gid != Some(u32::MAX),
        "invalid uid or gid for {rel}"
    );
    let uid = meta.uid.unwrap_or(u32::MAX);
    let gid = meta.gid.unwrap_or(u32::MAX);
    chown(uid, gid).map_err(|err| {
        let hint = match err.raw_os_error() {
            Some(libc::EPERM) => " (EPERM: run snow export as root with CAP_CHOWN)",
            Some(libc::EINVAL) => {
                " (EINVAL: uid/gid is unmapped in the current user namespace; run snow export as host root with CAP_CHOWN)"
            }
            _ => "",
        };
        let describe =
            |id: Option<u32>| id.map_or_else(|| "unchanged".to_owned(), |n| n.to_string());
        anyhow::Error::new(err).context(format!(
            "failed to {op} {rel} to uid={} gid={}{hint}",
            describe(meta.uid),
            describe(meta.gid)
        ))
    })
}

/// 文件与目录共用同一顺序。chown 可能清除权限位，mtime 必须最后设置。
fn restore_fd_meta(fd: RawFd, rel: &str, meta: Option<&EntityMeta>) -> Result<()> {
    // 隐式父目录、NULL 挂载和整树导出的根目录没有对应实体。
    let Some(meta) = meta else {
        return sfs::fchmod_fd(fd, 0o755).with_context(|| format!("failed to chmod {rel}"));
    };
    restore_owner(rel, meta, "chown", |uid, gid| sfs::fchown_fd(fd, uid, gid))?;
    sfs::fchmod_fd(fd, meta.mode & 0o0777).with_context(|| format!("failed to chmod {rel}"))?;
    let mtime = DateTime::parse_from_rfc3339(&meta.mtime)?;
    sfs::futimens_fd(
        fd,
        mtime.timestamp(),
        i64::from(mtime.timestamp_subsec_nanos()),
    )
    .with_context(|| format!("failed to restore mtime for {rel}"))
}

fn export_file(
    store: &BlobStore,
    staging_fd: RawFd,
    rel: &str,
    hash: &BlobHash,
    meta: &EntityMeta,
    report: &mut ExportReport,
) -> Result<()> {
    let (parent_fd, leaf) = open_rel_parent(staging_fd, rel)?;
    let blob = store.open_blob(hash)?;
    let c_leaf =
        CString::new(leaf.as_bytes()).map_err(|_| anyhow!("invalid export filename: {leaf:?}"))?;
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
    restore_fd_meta(dst.as_raw_fd(), rel, Some(meta))?;
    report.files_exported += 1;
    Ok(())
}

fn export_symlink(
    staging_fd: RawFd,
    rel: &str,
    target: &str,
    meta: &EntityMeta,
    report: &mut ExportReport,
) -> Result<()> {
    let (parent_fd, leaf) = open_rel_parent(staging_fd, rel)?;
    let fd = parent_fd.as_raw_fd();
    sfs::symlinkat(OsStr::new(target), fd, leaf)?;
    restore_owner(rel, meta, "lchown", |uid, gid| {
        sfs::fchownat_nofollow(fd, leaf, uid, gid)
    })?;
    let mtime = DateTime::parse_from_rfc3339(&meta.mtime)?;
    sfs::utimensat_nofollow(
        fd,
        leaf,
        mtime.timestamp(),
        i64::from(mtime.timestamp_subsec_nanos()),
    )
    .with_context(|| format!("failed to restore symlink mtime for {rel}"))?;
    report.symlinks_exported += 1;
    Ok(())
}

/// 原子导出整棵树或指定子树的主流程：
/// 1. 校验树名、路径与 `--dest` 不落入仓库托管区，读出共享 `TreePlan` 并预检所有待导出 Blob 都在盘上。
/// 2. 锚定 `--dest` 父目录句柄，二次核对真实路径（`/proc/self/fd`）不在托管区，并确认 `--dest` 尚不存在。
/// 3. 在同父目录建 `0700` 私有 staging 目录并挂上 `StagingDirGuard`，先建目录，再写文件和软链。
/// 4. 从深到浅还原目录元数据，调用 `renameat2(RENAME_NOREPLACE)` 瞬间原子发布为 `--dest` 并撤防守卫。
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
    let mut non_file_meta = HashMap::new();
    let tree = db.load_tree_plan_with_meta(tree_name, prefix, |path, meta| {
        non_file_meta.insert(path.to_owned(), meta.clone());
    })?;
    let plan = build_export_plan(prefix, &tree, &non_file_meta)?;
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
    let root = staging_fd.as_raw_fd();

    // 1. 从浅到深建骨架，暂不应用备份中的只读目录权限。
    for &(rel, _) in &plan.dirs {
        let (parent, leaf) = open_rel_parent(root, rel)?;
        sfs::mkdirat(parent.as_raw_fd(), leaf, 0o755)?;
        report.dirs_created += 1;
    }

    // 2. 文件写完、软链创建后立即还原各自的元数据。
    for &(rel, hash, meta) in &plan.files {
        export_file(store, root, rel, hash, meta, &mut report)?;
    }
    for &(rel, target, meta) in &plan.symlinks {
        export_symlink(root, rel, target, meta, &mut report)?;
    }

    // 3. 子项全部落盘后从深到浅收尾，避免创建子项刷新父目录 mtime。
    for &(rel, meta) in plan.dirs.iter().rev() {
        let (parent, leaf) = open_rel_parent(root, rel)?;
        let dir = sfs::openat_dir_nofollow(parent.as_raw_fd(), leaf)?;
        restore_fd_meta(dir.as_raw_fd(), rel, meta)?;
    }
    restore_fd_meta(root, prefix.unwrap_or("."), plan.root)?;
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
