//! 本地增量只读视图投影：把 SQLite 里的虚拟目录树投射成 `<data_root>/views/{tree}/` 下的真实文件夹。
//! - 管什么：用同盘硬链接把只读 Blob 摆成普通目录，方便外部 Caddy/dufs/rclone 直接浏览，且可随时全量重建。
//! - 会改哪里：只增删改 `<data_root>/views/` 下的目录、硬链接和软链接。
//! - 绝不会碰什么：绝不写 SQLite，绝不改删 `blobs/` 和用户源目录；
//!   `views/` 与 `blobs/` 跨盘（EXDEV）一律报错绝不降级复制；视图根、树根或父路径是软链一律 fail-closed；
//!   活跃树内的未托管条目（如 `nlink <= 1` 的独立文件）绝不覆盖或清理。
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};

use anyhow::{anyhow, bail, ensure, Result};

use crate::db::{MetaDb, TreeItem, TreePlan};
use crate::fs::{self as sfs, BlobStore};
use crate::model::{validate_tree_name, validate_virtual_path, BlobHash};

pub const VIEWS_DIR: &str = "views";
const NON_EMPTY_DIR_ERR: &str = "existing directory is not empty (fail-closed)";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializeReport {
    pub dry_run: bool,
    pub linked: usize,
    pub unchanged: usize,
    pub unlinked: usize,
    pub dirs_created: usize,
    pub dirs_removed: usize,
    pub symlinks_updated: usize,
}
enum DiskEntry {
    Dir,
    File {
        dev: u64,
        ino: u64,
        nlink: libc::nlink_t,
    },
    Symlink(OsString),
    Other,
}
#[derive(Default)]
struct Actions {
    stale: Vec<(String, bool)>,               // (path, is_dir), bottom-up
    dirs: Vec<(String, bool)>,                // (路径, 预检时是否为软链)，自顶向下
    files: Vec<(String, BlobHash, u64, u64)>, // (path, hash, blob_dev, blob_ino)
    symlinks: Vec<(String, String)>,          // (path, target)
}
enum LeafTarget<'a> {
    File {
        blob_dir_fd: RawFd,
        blob_name: &'a OsStr,
        dev: u64,
        ino: u64,
    },
    Symlink(&'a str),
}

pub fn materialize(
    db: &MetaDb,
    store: &BlobStore,
    tree: Option<&str>,
    dry_run: bool,
) -> Result<MaterializeReport> {
    match tree {
        Some(name) => materialize_tree(db, store, name, dry_run),
        None => materialize_all(db, store, dry_run),
    }
}

/// 投影单棵目录树的主入口：
/// 1. 校验树名合法且存在于 SQLite，一次性用单次 LEFT JOIN 读出整棵树的期望蓝图 `TreePlan`。
/// 2. 校验 `views/` 与 `blobs/` 在同一块盘上（dry-run 且 `views/` 不存在时零写入）。
/// 3. 调 `plan_tree` 完成全量 Blob 预检、冲突排查和差异计算。
/// 4. 非 `dry_run` 时才调 `apply_tree` 按三阶段动盘落地。
///
/// 中途报错或断电状态：第 3 步预检失败零写入；第 4 步中途断电只影响可重建的 `views/`，重跑 `snow materialize` 即可自愈。
pub fn materialize_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
    dry_run: bool,
) -> Result<MaterializeReport> {
    validate_tree_name(tree)?;
    ensure!(
        db.get_tree_by_name(tree)?.is_some(),
        "tree not found: {tree}"
    );
    let plan = db.load_tree_plan(tree, None)?;
    let views_fd = ensure_views_root(store, dry_run)?;
    let mut report = MaterializeReport {
        dry_run,
        ..Default::default()
    };
    let actions = plan_tree(
        store,
        plan,
        &scan_tree_disk(views_fd.as_ref(), tree)?,
        &mut report,
    )?;
    if !dry_run {
        apply_tree(
            store,
            views_fd.as_ref().expect("views root exists").as_raw_fd(),
            tree,
            &actions,
        )?;
    }
    Ok(report)
}

/// 投影全部目录树并顺手清理已删除树目录的主入口（GC 前置步骤也走这里）：
/// 1. 查出 SQLite 里所有树，并对每个树名强制做单组件合法性校验（防坏库穿越出 `views/`）。
/// 2. 校验 `views/` 与 `blobs/` 同盘。
/// 3. 先把**每一棵活跃树**都走完 `plan_tree` 全量预检与规划（只要有任意一棵树缺 Blob 或撞冲突，直接停手一棵都不改）。
/// 4. 非 `dry_run` 时逐棵执行 `apply_tree`，最后清理 `views/` 里数据库已不存在的旧树目录。
///
/// 中途报错或断电状态：所有预检失败零写入；清理若遇到权限等异常错误会直接向上抛错，阻止后续 GC 继续删盘。
pub fn materialize_all(db: &MetaDb, store: &BlobStore, dry_run: bool) -> Result<MaterializeReport> {
    let trees = db.list_trees()?;
    for tree in &trees {
        validate_tree_name(&tree.name)?;
    }
    let views_fd = ensure_views_root(store, dry_run)?;
    let mut report = MaterializeReport {
        dry_run,
        ..Default::default()
    };
    // 必须在动任何一棵树的硬盘之前，先把所有活跃树的 Blob 和冲突全部预检完毕。
    let mut planned = Vec::with_capacity(trees.len());
    for tree in &trees {
        let plan = db.load_tree_plan(&tree.name, None)?;
        let actions = plan_tree(
            store,
            plan,
            &scan_tree_disk(views_fd.as_ref(), &tree.name)?,
            &mut report,
        )?;
        planned.push((tree.name.as_str(), actions));
    }
    if !dry_run {
        let views_raw = views_fd.as_ref().expect("views root exists").as_raw_fd();
        for (tree_name, actions) in &planned {
            apply_tree(store, views_raw, tree_name, actions)?;
        }
    }
    let active: BTreeSet<&str> = trees.iter().map(|t| t.name.as_str()).collect();
    if let Some(views_fd) = views_fd.as_ref() {
        cleanup_deleted_trees(views_fd.as_raw_fd(), &active, dry_run, &mut report)?;
    }
    Ok(report)
}

fn nofollow_ctx<T>(res: std::io::Result<T>, label: &str) -> Result<T> {
    res.map_err(|e| {
        if sfs::is_no_follow_error(&e) {
            anyhow!("{label} is a symlink or non-directory (fail-closed)")
        } else {
            anyhow::Error::from(e)
        }
    })
}

fn stat_or_none(fd: RawFd, name: &OsStr) -> Result<Option<libc::stat>> {
    sfs::fstatat_nofollow(fd, name).map(Some).or_else(|e| {
        if e.kind() == ErrorKind::NotFound {
            Ok(None)
        } else {
            Err(e.into())
        }
    })
}

fn mkdir_if_missing(parent: RawFd, name: &OsStr) -> Result<()> {
    sfs::mkdirat(parent, name, 0o755).or_else(|e| {
        if e.kind() == ErrorKind::AlreadyExists {
            Ok(())
        } else {
            Err(e.into())
        }
    })
}

fn ensure_views_root(store: &BlobStore, dry_run: bool) -> Result<Option<OwnedFd>> {
    let data_fd = sfs::open_dir_nofollow(store.data_root()).map_err(|e| {
        anyhow!(
            "failed to open data root {}: {e}",
            store.data_root().display()
        )
    })?;
    let views_name = OsStr::new(VIEWS_DIR);
    let views_fd = match sfs::openat_dir_nofollow(data_fd.as_raw_fd(), views_name) {
        Ok(fd) => fd,
        Err(e) if sfs::is_no_follow_error(&e) => {
            bail!("views root is a symlink or non-directory (fail-closed)")
        }
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e.into()),
        Err(_) => {
            // 建 `views/` 前先校验 `data_root` 和 `blobs/` 同盘；dry-run 遇到 `views/` 还没建直接返回 None，保证零写入。
            sfs::ensure_same_dev(data_fd.as_raw_fd(), store.blobs_fd(), "views root")?;
            if dry_run {
                return Ok(None);
            }
            mkdir_if_missing(data_fd.as_raw_fd(), views_name)?;
            nofollow_ctx(
                sfs::openat_dir_nofollow(data_fd.as_raw_fd(), views_name),
                "views root",
            )?
        }
    };
    sfs::ensure_same_dev(views_fd.as_raw_fd(), store.blobs_fd(), "views root")?;
    Ok(Some(views_fd))
}

fn scan_tree_disk(views_fd: Option<&OwnedFd>, tree: &str) -> Result<BTreeMap<String, DiskEntry>> {
    let mut disk = BTreeMap::new();
    let Some(views_fd) = views_fd else {
        return Ok(disk);
    };
    let vfd = views_fd.as_raw_fd();
    let name = OsStr::new(tree);
    let Some(stat) = stat_or_none(vfd, name)? else {
        return Ok(disk);
    };
    if sfs::mode_is_symlink(&stat) {
        bail!("views/{tree} is a symlink (fail-closed)");
    }
    if !sfs::mode_is_dir(&stat) {
        return Ok(disk);
    } // non-symlink tree root is replaced on apply
    let tree_fd = nofollow_ctx(
        sfs::openat_dir_nofollow(vfd, name),
        &format!("views/{tree}"),
    )?;
    walk_disk(tree_fd.as_raw_fd(), "", &mut disk)?;
    Ok(disk)
}

fn walk_disk(dir_fd: RawFd, prefix: &str, disk: &mut BTreeMap<String, DiskEntry>) -> Result<()> {
    for name_os in sfs::read_dir_names(dir_fd)? {
        let Some(name) = name_os.to_str() else {
            bail!("non-UTF-8 path component in views: {name_os:?}");
        };
        if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0']) {
            bail!("invalid path component in views: {name:?}");
        }
        let rel = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };
        let Some(stat) = stat_or_none(dir_fd, &name_os)? else {
            continue;
        };
        let entry = if sfs::mode_is_symlink(&stat) {
            DiskEntry::Symlink(sfs::readlinkat(dir_fd, &name_os)?)
        } else if sfs::mode_is_dir(&stat) {
            match sfs::openat_dir_nofollow(dir_fd, &name_os) {
                Ok(child) => walk_disk(child.as_raw_fd(), &rel, disk)?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) if sfs::is_no_follow_error(&e) => {
                    bail!("encountered symlink or non-directory while traversing views")
                }
                Err(e) => return Err(e.into()),
            }
            DiskEntry::Dir
        } else if sfs::mode_is_file(&stat) {
            DiskEntry::File {
                dev: stat.st_dev,
                ino: stat.st_ino,
                nlink: stat.st_nlink,
            }
        } else {
            DiskEntry::Other
        };
        disk.insert(rel, entry);
    }
    Ok(())
}

/// 纯只读规划单棵树的投影动作清单（在动任何文件之前把所有能预见的坑全部排完）：
/// 1. 预先 `stat_blob` 核验树里每一个期望文件对应的 Blob 都存在、是普通文件且同盘（避免先删旧视图再半路缺 Blob）。
/// 2. 逐条对照磁盘现状：祖先软链仅在期望为目录时放行；期望文件/软链但原地是目录时，用 `BTreeMap::range`
///    检查所有后代，只要混有未托管文件立刻报错保护；`(dev, ino)` 相同的硬链接或目标一致的软链直接记 `unchanged`。
/// 3. 把磁盘上多余的旧条目按路径深度**从深到浅**排好（供阶段 1 自底向上清理）。
/// 4. 把需新建/替换的目录按深度**从浅到深**排好（供阶段 2 自顶向下创建）。
///
/// 中途报错或断电状态：全程零写入，报错时硬盘与数据库完全保持原样。
fn plan_tree(
    store: &BlobStore,
    plan: TreePlan,
    disk: &BTreeMap<String, DiskEntry>,
    report: &mut MaterializeReport,
) -> Result<Actions> {
    let expected = plan.entries;
    // 在动硬盘前先查齐所有待投影的 Blob 及其 `(st_dev, st_ino)`，避免先删旧文件后才发现 Blob 缺失。
    let mut blobs: BTreeMap<BlobHash, (u64, u64)> = BTreeMap::new();
    for item in expected.values() {
        let TreeItem::File { hash, .. } = item else {
            continue;
        };
        if blobs.contains_key(hash) {
            continue;
        }
        let st = store
            .stat_blob(hash)
            .map_err(|e| anyhow!("missing or unreadable blob {hash}: {e}"))?;
        ensure!(sfs::mode_is_file(&st), "blob {hash} is not a regular file");
        ensure!(
            st.st_dev == store.dev(),
            "blob {hash} is not on the store filesystem (EXDEV)"
        );
        blobs.insert(hash.clone(), (st.st_dev, st.st_ino));
    }
    let store_dev = store.dev();
    let mut actions = Actions::default();
    for (path, item) in &expected {
        for (i, _) in path.rmatch_indices('/') {
            if matches!(disk.get(&path[..i]), Some(DiskEntry::Symlink(_)))
                && !matches!(
                    expected.get(&path[..i]),
                    Some(TreeItem::Dir | TreeItem::EmptyDir)
                )
            {
                bail!("parent path {} is a symlink (fail-closed)", &path[..i]);
            }
        }
        if let Some(entry) = disk.get(path) {
            ensure!(
                is_managed_entry(entry, store_dev),
                "existing unmanaged entry at {path} (fail-closed)"
            );
        }
        if matches!(item, TreeItem::Dir | TreeItem::EmptyDir) {
            if matches!(disk.get(path), Some(DiskEntry::Dir)) {
                report.unchanged += 1;
            } else {
                report.dirs_created += 1;
                // 阶段 2 先移除软链并建目录，再处理其子项。
                let replace_symlink = matches!(disk.get(path), Some(DiskEntry::Symlink(_)));
                actions.dirs.push((path.clone(), replace_symlink));
            }
            continue;
        }
        if matches!(disk.get(path), Some(DiskEntry::Dir)) {
            // 用 BTreeMap 前缀范围只扫该目录下的后代，避免多目录冲突时退化成 O(N^2) 全盘重扫。
            let prefix = format!("{path}/");
            for (candidate, entry) in disk.range(prefix.clone()..) {
                if !candidate.starts_with(&prefix) {
                    break;
                }
                ensure!(is_managed_entry(entry, store_dev), NON_EMPTY_DIR_ERR);
            }
        }
        match item {
            TreeItem::Dir | TreeItem::EmptyDir => unreachable!(),
            TreeItem::File { hash, .. } => {
                let &(dev, ino) = blobs.get(hash).expect("blob prechecked");
                let same = matches!(disk.get(path), Some(DiskEntry::File { dev: d, ino: i, .. }) if *d == dev && *i == ino);
                if same {
                    report.unchanged += 1;
                } else {
                    report.linked += 1;
                    actions.files.push((path.clone(), hash.clone(), dev, ino));
                }
            }
            TreeItem::Symlink(target) => {
                let same = matches!(disk.get(path), Some(DiskEntry::Symlink(cur)) if cur.as_os_str() == OsStr::new(target));
                if same {
                    report.unchanged += 1;
                } else {
                    report.symlinks_updated += 1;
                    actions.symlinks.push((path.clone(), target.clone()));
                }
            }
        }
    }
    let mut stale: Vec<(&String, &DiskEntry)> = disk
        .iter()
        .filter(|(p, _)| !expected.contains_key(*p))
        .collect();
    stale.sort_by(|(l, _), (r, _)| path_depth(r).cmp(&path_depth(l)).then_with(|| r.cmp(l)));
    for (path, entry) in stale {
        ensure!(
            is_managed_entry(entry, store_dev),
            "existing unmanaged entry at {path} (fail-closed)"
        );
        let is_dir = matches!(entry, DiskEntry::Dir);
        if is_dir {
            report.dirs_removed += 1;
        } else {
            report.unlinked += 1;
        }
        actions.stale.push((path.clone(), is_dir));
    }
    actions
        .dirs
        .sort_by(|(l, _), (r, _)| path_depth(l).cmp(&path_depth(r)).then_with(|| l.cmp(r)));
    Ok(actions)
}

/// 按三阶段严格顺序把 `Actions` 落盘到 `views/{tree}/`：
/// 1. 阶段 1（自底向上清理）：先删掉不在期望树里的多余文件、软链和空目录，防止旧目录残留子项造成“目录变文件”死锁。
/// 2. 阶段 2（自顶向下建目录）：逐级补建期望目录（旧文件或预检确认的叶子软链先删再建）。
/// 3. 阶段 3（原子替换叶子）：对变更的文件硬链接和软链，先在同父目录建临时名再 `renameat` 瞬间替换，避免空窗期。
///
/// 中途报错或断电状态：`views/{tree}/` 可能停在半同步状态，但 SQLite 和 `blobs/` 丝毫未动，重跑 `snow materialize` 即可完全修平。
fn apply_tree(store: &BlobStore, views_fd: RawFd, tree: &str, actions: &Actions) -> Result<()> {
    let tree_fd = ensure_dir_child(views_fd, OsStr::new(tree), &format!("views/{tree}"), false)?;
    let root = tree_fd.as_raw_fd();
    // 阶段 1：自底向上删除失效文件、软链和空目录（任何非 NotFound 的错误都会直接中止，不静默吞错）。
    for (path, is_dir) in &actions.stale {
        if let Some((parent, leaf)) = open_parent_opt(root, path)? {
            unlink_ignore_notfound(parent.as_raw_fd(), &leaf, *is_dir)?;
        }
    }
    // 阶段 2：自顶向下创建目录，只允许替换预检时已识别的叶子软链。
    for (path, replace_symlink) in &actions.dirs {
        let (parent, leaf) = open_parent_required(root, path)?;
        drop(ensure_dir_child(
            parent.as_raw_fd(),
            &leaf,
            path,
            *replace_symlink,
        )?);
    }
    // 阶段 3：在同父目录用临时名 + 原子 rename 替换变更的硬链接和软链接。
    for (path, hash, dev, ino) in &actions.files {
        let (p1, p2, name) = hash.shard_parts();
        let blob_parent = sfs::open_parent_nofollow(store.blobs_fd(), &[p1, p2, name])?;
        replace_leaf(
            root,
            path,
            LeafTarget::File {
                blob_dir_fd: blob_parent.as_raw_fd(),
                blob_name: OsStr::new(name),
                dev: *dev,
                ino: *ino,
            },
        )?;
    }
    for (path, target) in &actions.symlinks {
        replace_leaf(root, path, LeafTarget::Symlink(target))?;
    }
    Ok(())
}

fn ensure_dir_child(
    parent_fd: RawFd,
    name: &OsStr,
    label: &str,
    allow_replace_leaf_symlink: bool,
) -> Result<OwnedFd> {
    match sfs::openat_dir_nofollow(parent_fd, name) {
        Ok(fd) => return Ok(fd),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) if sfs::is_no_follow_error(&e) => match stat_or_none(parent_fd, name)? {
            Some(st) if sfs::mode_is_symlink(&st) && !allow_replace_leaf_symlink => {
                bail!("{label} is a symlink (fail-closed)")
            }
            Some(_) => unlink_ignore_notfound(parent_fd, name, false)?,
            None => {}
        },
        Err(e) => return Err(e.into()),
    }
    mkdir_if_missing(parent_fd, name)?;
    nofollow_ctx(sfs::openat_dir_nofollow(parent_fd, name), label)
}

fn open_parent_opt(root_fd: RawFd, rel_path: &str) -> Result<Option<(OwnedFd, OsString)>> {
    validate_virtual_path(rel_path)?;
    let comps: Vec<&str> = rel_path.split('/').collect();
    let leaf = *comps.last().expect("validated non-empty path");
    match sfs::open_parent_nofollow(root_fd, &comps) {
        Ok(fd) => Ok(Some((fd, OsString::from(leaf)))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) if sfs::is_no_follow_error(&e) => {
            bail!("encountered symlink or non-directory while traversing views")
        }
        Err(e) => Err(e.into()),
    }
}

fn open_parent_required(root_fd: RawFd, rel_path: &str) -> Result<(OwnedFd, OsString)> {
    open_parent_opt(root_fd, rel_path)?
        .ok_or_else(|| anyhow!("missing parent directory for {rel_path}"))
}

/// 原子替换单个文件硬链接或软链接：先核对原地是否已经一致，若原地是空目录先删空目录，再建临时名并 `renameat` 瞬间顶掉。
fn replace_leaf(tree_fd: RawFd, rel_path: &str, target: LeafTarget<'_>) -> Result<()> {
    let (parent, leaf) = open_parent_required(tree_fd, rel_path)?;
    let pfd = parent.as_raw_fd();
    if let Some(st) = stat_or_none(pfd, &leaf)? {
        let same = match &target {
            LeafTarget::File { dev, ino, .. } => {
                sfs::mode_is_file(&st) && st.st_dev == *dev && st.st_ino == *ino
            }
            LeafTarget::Symlink(expected) => {
                sfs::mode_is_symlink(&st)
                    && sfs::readlinkat(pfd, &leaf)?.as_os_str() == OsStr::new(*expected)
            }
        };
        if same {
            return Ok(());
        }
        if sfs::mode_is_dir(&st) {
            match sfs::unlinkat(pfd, &leaf, true) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) if is_dir_busy_error(&e) => bail!("{NON_EMPTY_DIR_ERR}"),
                Err(e) => return Err(e.into()),
            }
        }
    }
    let temp = sfs::unique_temp_name("mat");
    let created = match &target {
        LeafTarget::File {
            blob_dir_fd,
            blob_name,
            ..
        } => sfs::hardlinkat(*blob_dir_fd, blob_name, pfd, &temp),
        LeafTarget::Symlink(t) => sfs::symlinkat(OsStr::new(*t), pfd, &temp),
    };
    if let Err(e) = created {
        return Err(temp_io_error(pfd, &temp, rel_path, e));
    }
    match sfs::renameat(pfd, &temp, pfd, &leaf) {
        Ok(()) => Ok(()),
        Err(e) if is_dir_busy_error(&e) => Err(temp_cleanup_error(pfd, &temp, NON_EMPTY_DIR_ERR)),
        Err(e) => Err(temp_io_error(pfd, &temp, rel_path, e)),
    }
}

fn temp_cleanup_error(pfd: RawFd, temp: &OsStr, msg: &str) -> anyhow::Error {
    match unlink_ignore_notfound(pfd, temp, false) {
        Ok(()) => anyhow!("{msg}"),
        Err(ce) => anyhow!("{msg}; failed to remove temporary link: {ce}"),
    }
}

fn temp_io_error(pfd: RawFd, temp: &OsStr, rel_path: &str, e: std::io::Error) -> anyhow::Error {
    // Linux 跨文件系统建硬链接会报 `EXDEV`；这里绝不降级成复制，清掉临时名后直接报错。
    if e.raw_os_error() == Some(libc::EXDEV) {
        return temp_cleanup_error(pfd, temp, "cannot hardlink across filesystems (EXDEV)");
    }
    match unlink_ignore_notfound(pfd, temp, false) {
        Ok(()) => anyhow!(e),
        Err(ce) => {
            anyhow!("failed to replace {rel_path}: {e}; failed to remove temporary link: {ce}")
        }
    }
}

/// 清理已经从 SQLite 删除的旧树视图：若是目录则不跟软链递归删除；若 `views/{deleted_tree}` 本身是软链，只删软链本身绝不追踪。
fn cleanup_deleted_trees(
    views_fd: RawFd,
    active: &BTreeSet<&str>,
    dry_run: bool,
    report: &mut MaterializeReport,
) -> Result<()> {
    for entry in sfs::read_dir_names(views_fd)? {
        let Some(name) = entry.to_str() else {
            continue;
        };
        if validate_tree_name(name).is_err() || active.contains(name) {
            continue;
        }
        let Some(stat) = stat_or_none(views_fd, &entry)? else {
            continue;
        };
        if sfs::mode_is_dir(&stat) {
            cleanup_dir_tree(views_fd, &entry, dry_run, report)?;
        } else {
            report.unlinked += 1;
            if !dry_run {
                unlink_ignore_notfound(views_fd, &entry, false)?;
            }
        }
    }
    Ok(())
}

fn cleanup_dir_tree(
    parent_fd: RawFd,
    dir_name: &OsStr,
    dry_run: bool,
    report: &mut MaterializeReport,
) -> Result<()> {
    let dir_fd = match sfs::openat_dir_nofollow(parent_fd, dir_name) {
        Ok(fd) => fd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let raw = dir_fd.as_raw_fd();
    for child in sfs::read_dir_names(raw)? {
        let Some(stat) = stat_or_none(raw, &child)? else {
            continue;
        };
        if sfs::mode_is_dir(&stat) {
            cleanup_dir_tree(raw, &child, dry_run, report)?;
        } else {
            report.unlinked += 1;
            if !dry_run {
                unlink_ignore_notfound(raw, &child, false)?;
            }
        }
    }
    report.dirs_removed += 1;
    if !dry_run {
        drop(dir_fd);
        unlink_ignore_notfound(parent_fd, dir_name, true)?;
    }
    Ok(())
}

fn is_managed_entry(entry: &DiskEntry, store_dev: u64) -> bool {
    match entry {
        // 视图里的目录和软链都归 SnowStor 托管；普通文件只有满足“同盘且硬链接数 > 1（即指向 Blob）”才算旧投影，
        // 防止把用户手工放进来的独立私密文件（nlink == 1）当成旧投影删掉。
        DiskEntry::Dir | DiskEntry::Symlink(_) => true,
        DiskEntry::File { dev, nlink, .. } => *nlink > 1 && *dev == store_dev,
        DiskEntry::Other => false,
    }
}

fn unlink_ignore_notfound(fd: RawFd, name: &OsStr, is_dir: bool) -> Result<()> {
    sfs::unlinkat(fd, name, is_dir).or_else(|e| {
        if e.kind() == ErrorKind::NotFound {
            Ok(())
        } else {
            Err(e.into())
        }
    })
}

/// 内核在 `unlinkat(AT_REMOVEDIR)` 或 `renameat` 撞见非空目录时可能返回 `EISDIR`、`ENOTEMPTY` 或 `EEXIST`，统一转为 fail-closed 报错。
fn is_dir_busy_error(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::EISDIR | libc::ENOTEMPTY | libc::EEXIST)
    )
}

fn path_depth(path: &str) -> usize {
    path.split('/').count()
}
