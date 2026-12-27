//! Incremental hardlink projection of SQLite trees into `<data_root>/views/`.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::model::{
    validate_tree_name, validate_virtual_path, BlobHash, EntityKind, EntityMeta, EntityRecord,
};

pub const VIEWS_DIR: &str = "views";
const NON_EMPTY: &str = "existing directory is not empty (fail-closed)";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializeReport {
    pub linked: usize,
    pub unchanged: usize,
    pub unlinked: usize,
    pub dirs_created: usize,
    pub dirs_removed: usize,
    pub symlinks_updated: usize,
}

pub(crate) enum TreeItem {
    EmptyDir,
    Dir,
    File { hash: BlobHash, meta: EntityMeta },
    Symlink(String),
}
enum Disk {
    Dir,
    File(u64, u64),
    Symlink(OsString),
    Other,
}
enum Leaf<'a> {
    File(RawFd, &'a OsStr, u64, u64),
    Symlink(&'a str),
}

pub(crate) fn resolve_tree_entries(
    db: &MetaDb,
    tree: &str,
    pfx: Option<&str>,
) -> Result<Vec<(String, TreeItem)>> {
    let mut cache: HashMap<String, EntityRecord> = HashMap::new();
    db.list_tree_entries_with_prefix(tree, pfx)?
        .into_iter()
        .map(|e| {
            validate_virtual_path(&e.virtual_path)
                .map_err(|err| anyhow!("invalid virtual path: {err}"))?;
            let item = match e.entity_id.as_deref() {
                None => TreeItem::EmptyDir,
                Some(id) => {
                    if !cache.contains_key(id) {
                        cache.insert(
                            id.into(),
                            db.get_entity(id)?.ok_or_else(|| anyhow!("missing {id}"))?,
                        );
                    }
                    let ent = &cache[id];
                    match ent.kind {
                        EntityKind::Group => TreeItem::Dir,
                        EntityKind::File => TreeItem::File {
                            hash: ent.blob_hash.clone().ok_or_else(|| anyhow!("no blob"))?,
                            meta: ent.meta.clone(),
                        },
                        EntityKind::Symlink => TreeItem::Symlink(
                            ent.meta
                                .symlink_target
                                .clone()
                                .filter(|t| !t.is_empty())
                                .ok_or_else(|| anyhow!("empty symlink"))?,
                        ),
                    }
                }
            };
            Ok((e.virtual_path, item))
        })
        .collect()
}

pub fn materialize(
    db: &MetaDb,
    store: &BlobStore,
    tree: Option<&str>,
    dry: bool,
) -> Result<MaterializeReport> {
    match tree {
        Some(n) => materialize_tree(db, store, n, dry),
        None => materialize_all(db, store, dry),
    }
}

pub fn materialize_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
    dry: bool,
) -> Result<MaterializeReport> {
    validate_tree_name(tree)?;
    ensure!(
        db.get_tree_by_name(tree)?.is_some(),
        "tree not found: {tree}"
    );
    let mut rep = MaterializeReport::default();
    sync_tree(
        db,
        store,
        &ensure_views_root(store, dry)?,
        tree,
        dry,
        &mut rep,
    )?;
    Ok(rep)
}

pub fn materialize_all(db: &MetaDb, store: &BlobStore, dry: bool) -> Result<MaterializeReport> {
    let (trees, views) = (db.list_trees()?, ensure_views_root(store, dry)?);
    let mut rep = MaterializeReport::default();
    for t in &trees {
        sync_tree(db, store, &views, &t.name, dry, &mut rep)?;
    }
    let keep: BTreeSet<&str> = trees.iter().map(|t| t.name.as_str()).collect();
    if let Some(vfd) = nf(sfs::open_dir_nofollow(&views), true)? {
        let vr = vfd.as_raw_fd();
        for n_os in sfs::read_dir_names(vr)? {
            let Some(name) = n_os.to_str() else { continue };
            if validate_tree_name(name).is_err() || keep.contains(name) {
                continue;
            }
            let Some(st) = nf(sfs::fstatat_nofollow(vr, &n_os), true)? else {
                continue;
            };
            if sfs::mode_is_symlink(&st) {
                rep.unlinked += 1;
                if !dry {
                    let _ = sfs::unlinkat(vr, &n_os, false);
                }
            } else if sfs::mode_is_dir(&st) {
                cleanup_dir_at(vr, &n_os, dry, &mut rep)?;
            }
        }
    }
    Ok(rep)
}

fn ensure_views_root(store: &BlobStore, dry: bool) -> Result<PathBuf> {
    let (data, blobs) = (store.data_root(), store.blobs_root());
    let views = data.join(VIEWS_DIR);
    let bm = match fs::symlink_metadata(&blobs) {
        Ok(m) => m,
        Err(e) if e.kind() == EK::NotFound && dry => return Ok(views),
        Err(e) => return Err(e.into()),
    };
    ensure!(
        !bm.file_type().is_symlink() && bm.file_type().is_dir(),
        "blobs root not dir"
    );
    let chk = |m: fs::Metadata| -> Result<()> {
        ensure!(
            !m.file_type().is_symlink() && m.file_type().is_dir(),
            "views root symlink or non-dir"
        );
        sfs::ensure_same_fs(bm.dev(), m.dev())
    };
    match fs::symlink_metadata(&views) {
        Ok(m) => chk(m)?,
        Err(e) if e.kind() == EK::NotFound => {
            sfs::ensure_same_fs(bm.dev(), fs::metadata(data)?.dev())?;
            if !dry {
                let _ = fs::create_dir(&views);
                chk(fs::symlink_metadata(&views)?)?;
            }
        }
        Err(e) => return Err(e.into()),
    }
    Ok(views)
}

fn nf<T>(r: std::io::Result<T>, ok_missing: bool) -> Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(e) if ok_missing && e.kind() == EK::NotFound => Ok(None),
        Err(e) if sfs::is_no_follow_error(&e) => bail!("symlink or non-dir"),
        Err(e) => Err(e.into()),
    }
}

fn open_child(fd: RawFd, name: &OsStr, create: bool) -> Result<Option<OwnedFd>> {
    match sfs::openat_dir_nofollow(fd, name) {
        Ok(c) => Ok(Some(c)),
        Err(e) if e.kind() == EK::NotFound && create => {
            let _ = sfs::mkdirat(fd, name, 0o755);
            nf(sfs::openat_dir_nofollow(fd, name), false)
        }
        other => nf(other, true),
    }
}

fn open_parent(root_fd: RawFd, rel: &str, create: bool) -> Result<Option<(OwnedFd, OsString)>> {
    let segs: Vec<&str> = rel.split('/').collect();
    ensure!(
        !rel.is_empty()
            && !rel.contains('\0')
            && segs
                .iter()
                .all(|s| !s.is_empty() && *s != "." && *s != ".."),
        "invalid virtual path"
    );
    let mut cur = sfs::dup_cloexec(root_fd)?;
    for s in &segs[..segs.len() - 1] {
        let Some(next) = open_child(cur.as_raw_fd(), OsStr::new(s), create)? else {
            return Ok(None);
        };
        cur = next;
    }
    Ok(Some((cur, OsString::from(segs[segs.len() - 1]))))
}

fn walk_disk(fd: RawFd, pfx: &Path, disk: &mut BTreeMap<String, Disk>) -> Result<()> {
    for name in sfs::read_dir_names(fd)? {
        let rel = pfx.join(&name);
        let key = rel
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8"))?
            .replace('\\', "/");
        let Some(st) = nf(sfs::fstatat_nofollow(fd, &name), true)? else {
            continue;
        };
        let entry = if sfs::mode_is_symlink(&st) {
            Disk::Symlink(sfs::readlinkat(fd, &name)?)
        } else if sfs::mode_is_dir(&st) {
            if let Some(c) = open_child(fd, &name, false)? {
                walk_disk(c.as_raw_fd(), &rel, disk)?;
            }
            Disk::Dir
        } else if sfs::mode_is_file(&st) {
            Disk::File(st.st_dev, st.st_ino)
        } else {
            Disk::Other
        };
        disk.insert(key, entry);
    }
    Ok(())
}

fn sync_tree(
    db: &MetaDb,
    store: &BlobStore,
    views: &Path,
    tree: &str,
    dry: bool,
    rep: &mut MaterializeReport,
) -> Result<()> {
    let mut exp: BTreeMap<String, TreeItem> = BTreeMap::new();
    for (p, item) in resolve_tree_entries(db, tree, None)? {
        let is_dir = matches!(item, TreeItem::Dir | TreeItem::EmptyDir);
        if let Some(prev) = exp.get(&p) {
            ensure!(is_dir && matches!(prev, TreeItem::Dir), "conflict at {p}");
        }
        let mut s = p.as_str();
        while let Some(i) = s.rfind('/') {
            s = &s[..i];
            ensure!(
                matches!(exp.get(s), None | Some(TreeItem::Dir)),
                "needs dir parent {s}"
            );
            exp.entry(s.into()).or_insert(TreeItem::Dir);
        }
        exp.insert(p, if is_dir { TreeItem::Dir } else { item });
    }
    let vfd = nf(sfs::open_dir_nofollow(views), dry)?;
    let mut disk = BTreeMap::new();
    if let Some(v) = &vfd {
        if let Some(t) = open_child(v.as_raw_fd(), OsStr::new(tree), false)? {
            walk_disk(t.as_raw_fd(), Path::new(""), &mut disk)?;
        }
    }
    let is_disk_dir = |p: &str| matches!(disk.get(p), Some(Disk::Dir));
    for (p, k) in &exp {
        let mut s = p.as_str();
        while let Some(i) = s.rfind('/') {
            s = &s[..i];
            if let Some(e) = disk.get(s) {
                ensure!(!matches!(e, Disk::Symlink(_)), "parent {s} is a symlink");
                ensure!(
                    matches!(e, Disk::Dir) || matches!(exp.get(s), Some(TreeItem::Dir)),
                    "parent {s} not dir"
                );
            }
        }
        let pfx = format!("{p}/");
        ensure!(
            !(is_disk_dir(p)
                && !matches!(k, TreeItem::Dir)
                && disk.keys().any(|x| x.starts_with(&pfx))),
            "{NON_EMPTY}"
        );
    }
    let bfd = exp
        .values()
        .any(|k| matches!(k, TreeItem::File { .. }))
        .then(|| sfs::open_dir_nofollow(&store.blobs_root()))
        .transpose()?;
    let tfd = (!dry)
        .then(|| open_child(vfd.as_ref().unwrap().as_raw_fd(), OsStr::new(tree), true))
        .transpose()?
        .flatten();
    let depth = |p: &str| p.split('/').count();

    let mut dirs: Vec<_> = exp
        .iter()
        .filter_map(|(p, k)| matches!(k, TreeItem::Dir).then_some(p))
        .collect();
    dirs.sort_by(|a, b| depth(a).cmp(&depth(b)).then_with(|| a.cmp(b)));
    for p in dirs {
        if is_disk_dir(p) {
            rep.unchanged += 1;
        } else {
            rep.dirs_created += 1;
        }
        if let Some(fd) = &tfd {
            let (pfd, leaf) =
                open_parent(fd.as_raw_fd(), p, true)?.ok_or_else(|| anyhow!("missing parent"))?;
            let r = pfd.as_raw_fd();
            if nf(sfs::fstatat_nofollow(r, &leaf), true)?.is_some_and(|st| !sfs::mode_is_dir(&st)) {
                let _ = sfs::unlinkat(r, &leaf, false);
            }
            let _ = sfs::mkdirat(r, &leaf, 0o755);
            ensure!(
                sfs::mode_is_dir(&sfs::fstatat_nofollow(r, &leaf)?),
                "not dir"
            );
        }
    }

    for (p, k) in &exp {
        match k {
            TreeItem::File { hash, .. } => {
                let brel = hash.blob_rel_path();
                let (bpfd, bn) = open_parent(
                    bfd.as_ref().unwrap().as_raw_fd(),
                    brel.to_str().unwrap(),
                    false,
                )?
                .ok_or_else(|| anyhow!("missing blob"))?;
                let bst = sfs::fstatat_nofollow(bpfd.as_raw_fd(), &bn)?;
                ensure!(sfs::mode_is_file(&bst), "blob not file");
                if matches!(disk.get(p), Some(Disk::File(d, i)) if *d == bst.st_dev && *i == bst.st_ino)
                {
                    rep.unchanged += 1;
                } else {
                    rep.linked += 1;
                    if let Some(fd) = &tfd {
                        replace_leaf(
                            fd.as_raw_fd(),
                            p,
                            Leaf::File(bpfd.as_raw_fd(), &bn, bst.st_dev, bst.st_ino),
                        )?;
                    }
                }
            }
            TreeItem::Symlink(t) => {
                if matches!(disk.get(p), Some(Disk::Symlink(c)) if c.as_os_str() == OsStr::new(t)) {
                    rep.unchanged += 1;
                } else {
                    rep.symlinks_updated += 1;
                    if let Some(fd) = &tfd {
                        replace_leaf(fd.as_raw_fd(), p, Leaf::Symlink(t))?;
                    }
                }
            }
            _ => {}
        }
    }

    let mut stale: Vec<_> = disk.iter().filter(|(p, _)| !exp.contains_key(*p)).collect();
    stale.sort_by(|(a, _), (b, _)| depth(b).cmp(&depth(a)).then_with(|| b.cmp(a)));
    for (p, e) in stale {
        let is_dir = matches!(e, Disk::Dir);
        if is_dir {
            rep.dirs_removed += 1;
        } else {
            rep.unlinked += 1;
        }
        if let Some(fd) = &tfd {
            if let Some((pfd, leaf)) = open_parent(fd.as_raw_fd(), p, false)? {
                let r = pfd.as_raw_fd();
                if let Some(st) = nf(sfs::fstatat_nofollow(r, &leaf), true)? {
                    ensure!(sfs::mode_is_dir(&st) == is_dir, "stale changed");
                    nf(sfs::unlinkat(r, &leaf, is_dir), true)?;
                }
            }
        }
    }
    Ok(())
}

fn replace_leaf(tree_fd: RawFd, rel: &str, target: Leaf<'_>) -> Result<()> {
    let (pfd, leaf) = open_parent(tree_fd, rel, true)?.ok_or_else(|| anyhow!("missing parent"))?;
    let raw = pfd.as_raw_fd();
    let busy = |e: &std::io::Error| {
        matches!(
            e.raw_os_error(),
            Some(libc::EISDIR | libc::ENOTEMPTY | libc::EEXIST)
        )
    };
    if let Some(st) = nf(sfs::fstatat_nofollow(raw, &leaf), true)? {
        match target {
            Leaf::File(_, _, d, i)
                if sfs::mode_is_file(&st) && st.st_dev == d && st.st_ino == i =>
            {
                return Ok(())
            }
            Leaf::Symlink(t)
                if sfs::mode_is_symlink(&st)
                    && sfs::readlinkat(raw, &leaf)?.as_os_str() == OsStr::new(t) =>
            {
                return Ok(())
            }
            _ => {}
        }
        if sfs::mode_is_dir(&st) {
            if let Err(e) = sfs::unlinkat(raw, &leaf, true) {
                if busy(&e) {
                    bail!("{NON_EMPTY}");
                }
                if e.kind() != EK::NotFound && !sfs::is_no_follow_error(&e) {
                    return Err(e.into());
                }
            }
        }
    }
    let tmp = sfs::unique_temp_name("tmp");
    let r = match target {
        Leaf::File(bfd, bn, _, _) => sfs::hardlinkat(bfd, bn, raw, &tmp),
        Leaf::Symlink(t) => sfs::symlinkat(OsStr::new(t), raw, &tmp),
    };
    if let Err(e) = r {
        ensure!(e.raw_os_error() != Some(libc::EXDEV), "EXDEV");
        return Err(e.into());
    }
    if let Err(e) = sfs::renameat(raw, &tmp, raw, &leaf) {
        let _ = sfs::unlinkat(raw, &tmp, false);
        ensure!(!busy(&e), "{NON_EMPTY}");
        return Err(e.into());
    }
    Ok(())
}

fn cleanup_dir_at(pfd: RawFd, name: &OsStr, dry: bool, rep: &mut MaterializeReport) -> Result<()> {
    let Some(dfd) = open_child(pfd, name, false)? else {
        return Ok(());
    };
    let r = dfd.as_raw_fd();
    for c in sfs::read_dir_names(r)? {
        let Some(st) = nf(sfs::fstatat_nofollow(r, &c), true)? else {
            continue;
        };
        if sfs::mode_is_dir(&st) {
            cleanup_dir_at(r, &c, dry, rep)?;
        } else {
            rep.unlinked += 1;
            if !dry {
                nf(sfs::unlinkat(r, &c, false), true)?;
            }
        }
    }
    rep.dirs_removed += 1;
    if !dry {
        drop(dfd);
        nf(sfs::unlinkat(pfd, name, true), true)?;
    }
    Ok(())
}
