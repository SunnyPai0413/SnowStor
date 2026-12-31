//! 本地 JSONL 快照与两阶段 Blob 接收。传输、游标和过期暂存清理由调用方管理。
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use anyhow::{anyhow, bail, ensure, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::db::LATEST_SCHEMA_VERSION;
use crate::fs::{ensure_same_dev, open_dir_nofollow};
use crate::model::*;
use crate::{AppConfig, OpenMode, Store};

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum SyncRecord {
    Header {
        schema_version: u32,
        source_store_id: String,
        export_seq: i64,
    },
    Tree {
        name: String,
        created_at: DateTime<Utc>,
    },
    Blob {
        hash: BlobHash,
        size: u64,
    },
    Entity(Box<Branch>),
    Entry(Entry),
    Recyclebin(Tombstone),
    Clue(IngestClueRecord),
    Relation(Relation),
    Deletion(Deletion),
    Footer {
        records: usize,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Branch {
    pub id: String,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub meta: EntityMeta,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub versions: Vec<EntityVersionRecord>,
    pub peer_meta: Option<String>,
    pub peer_ai: Option<String>,
    pub peer_vector: Option<String>,
    pub semantic: Option<AiSemanticRecord>,
    pub embedding: Option<AiSemanticEmbeddingRecord>,
    pub supplements: Vec<String>,
}

impl Branch {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.id.trim().is_empty() && !self.id.contains(['/', '\0']),
            "invalid entity id"
        );
        self.meta.validate(self.kind)?;
        if let Some(s) = &self.semantic {
            ensure!(s.entity_id == self.id, "invalid AI owner");
            crate::db::validate_tags_json(s.tags_json.as_deref())?;
        }
        if let Some(v) = &self.embedding {
            ensure!(
                v.entity_id == self.id && v.dim == v.embedding.len() && !v.model.trim().is_empty(),
                "invalid vector"
            );
            crate::db::validate_embedding_vector(&v.embedding)?;
        }
        for raw in &self.supplements {
            serde_json::from_str::<serde_json::Value>(raw)?;
        }
        ensure!(
            (self.kind == EntityKind::File || self.blob_hash.is_none())
                && self.blob_hash.as_ref() == self.versions.last().map(|v| &v.blob_hash),
            "invalid version head for {}",
            self.id
        );
        for (i, v) in self.versions.iter().enumerate() {
            ensure!(
                v.entity_id == self.id && v.version == i as i64 + 1,
                "invalid version history for {}",
                self.id
            );
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub tree_name: String,
    pub virtual_path: String,
    pub entity_id: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Tombstone {
    pub tree_name: String,
    pub virtual_path: String,
    pub deleted_at: DateTime<Utc>,
    pub source_store_id: String,
    pub removed_id: Option<String>,
    pub removed_version: Option<i64>,
    pub removed_hash: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Relation {
    pub parent_id: String,
    pub child_id: String,
    pub rel_name: String,
    pub peer_label: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Deletion {
    pub kind: String,
    pub first_id: String,
    pub second_id: String,
    pub deleted_at: DateTime<Utc>,
    pub observed: Vec<String>,
}

#[derive(Default)]
pub(crate) struct Bundle {
    pub source_store_id: String,
    pub export_seq: i64,
    pub trees: BTreeMap<String, DateTime<Utc>>,
    pub blobs: BTreeMap<BlobHash, u64>,
    pub entities: BTreeMap<String, Branch>,
    pub entries: Vec<Entry>,
    pub tombstones: Vec<Tombstone>,
    pub clues: Vec<IngestClueRecord>,
    pub relations: Vec<Relation>,
    pub deletions: Vec<Deletion>,
}

impl Bundle {
    fn read(path: &Path) -> Result<Self> {
        let mut lines = BufReader::new(File::open(path)?).lines();
        let first = lines
            .next()
            .ok_or_else(|| anyhow!("missing sync header"))??;
        let SyncRecord::Header {
            schema_version,
            source_store_id,
            export_seq,
        } = serde_json::from_str(&first)?
        else {
            bail!("missing sync header")
        };
        ensure!(
            schema_version == LATEST_SCHEMA_VERSION && export_seq >= 0,
            "invalid sync schema_version or export_seq"
        );
        validate_store_id(&source_store_id)?;
        let mut bundle = Self {
            source_store_id,
            export_seq,
            ..Self::default()
        };
        for (count, line) in lines.by_ref().enumerate() {
            let record = serde_json::from_str(&line?)
                .with_context(|| format!("invalid sync record at line {}", count + 2))?;
            match record {
                SyncRecord::Header { .. } => bail!("duplicate sync header"),
                SyncRecord::Tree { name, created_at } => {
                    validate_tree_name(&name)?;
                    ensure!(
                        bundle.trees.insert(name, created_at).is_none(),
                        "duplicate tree"
                    );
                }
                SyncRecord::Blob { hash, size } => {
                    ensure!(
                        hash.algorithm() == HashAlgorithm::Sha256 && size <= i64::MAX as u64,
                        "unsupported sync blob"
                    );
                    ensure!(bundle.blobs.insert(hash, size).is_none(), "duplicate blob");
                }
                SyncRecord::Entity(branch) => {
                    branch.validate()?;
                    ensure!(
                        bundle.entities.insert(branch.id.clone(), *branch).is_none(),
                        "duplicate entity"
                    );
                }
                SyncRecord::Entry(e) => {
                    validate_virtual_path(&e.virtual_path)?;
                    bundle.entries.push(e);
                }
                SyncRecord::Recyclebin(t) => {
                    validate_tree_name(&t.tree_name)?;
                    validate_virtual_path(&t.virtual_path)?;
                    validate_store_id(&t.source_store_id)?;
                    ensure!(
                        t.removed_version.is_some() == t.removed_hash.is_some()
                            && t.removed_version
                                .is_none_or(|n| n > 0 && t.removed_id.is_some()),
                        "invalid removed version"
                    );
                    if let Some(hash) = &t.removed_hash {
                        BlobHash::parse(hash)?;
                    }
                    bundle.tombstones.push(t);
                }
                SyncRecord::Clue(c) => bundle.clues.push(c),
                SyncRecord::Relation(r) => bundle.relations.push(r),
                SyncRecord::Deletion(d) => {
                    match d.kind.as_str() {
                        "tree" if d.second_id.is_empty() && d.observed.is_empty() => {
                            validate_tree_name(&d.first_id)?
                        }
                        "ai" if d.second_id.is_empty() && !d.first_id.is_empty() => {}
                        "relation" if !d.first_id.is_empty() && !d.second_id.is_empty() => {}
                        _ => bail!("unknown deletion type"),
                    }
                    for hash in &d.observed {
                        BlobHash::parse(hash)?;
                    }
                    bundle.deletions.push(d);
                }
                SyncRecord::Footer { records } => {
                    ensure!(
                        count == records && lines.next().is_none(),
                        "invalid sync footer or trailing data"
                    );
                    bundle.validate()?;
                    return Ok(bundle);
                }
            }
        }
        bail!("missing sync footer")
    }

    fn validate(&self) -> Result<()> {
        let mut paths = BTreeSet::new();

        for e in &self.entries {
            ensure!(
                self.trees.contains_key(&e.tree_name)
                    && paths.insert((&e.tree_name, &e.virtual_path)),
                "unknown tree or duplicate entry"
            );
            if let Some(id) = &e.entity_id {
                let entity = self
                    .entities
                    .get(id)
                    .with_context(|| format!("missing entity {id}"))?;
                ensure!(
                    entity.kind != EntityKind::File || entity.blob_hash.is_some(),
                    "mounted file without blob: {id}"
                );
            }
        }
        for r in &self.relations {
            ensure!(
                !r.rel_name.is_empty()
                    && self.entities.contains_key(&r.parent_id)
                    && self.entities.contains_key(&r.child_id),
                "invalid relation endpoints"
            );
        }
        ensure!(
            self.entities
                .values()
                .flat_map(|b| &b.versions)
                .all(|v| self.blobs.contains_key(&v.blob_hash)),
            "incomplete blob set"
        );
        for c in &self.clues {
            let entity = self
                .entities
                .get(&c.entity_id)
                .context("unknown clue entity")?;
            ensure!(
                c.version
                    .is_none_or(|v| v > 0 && v <= entity.versions.len() as i64),
                "invalid clue version"
            );
        }
        Ok(())
    }

    fn missing<'a>(&'a self, store: &Store) -> Result<Vec<(&'a BlobHash, u64)>> {
        ensure!(
            self.source_store_id != store.store_id,
            "cannot sync with same store_id"
        );
        let mut missing = Vec::new();
        for (hash, &size) in &self.blobs {
            if let Some(row) = store.db.get_blob(hash)? {
                ensure!(row.size == size, "database size mismatch for {hash}");
                if store.blobs.check_blob_size(hash, size)? {
                    continue;
                }
            }
            missing.push((hash, size));
        }
        Ok(missing)
    }
}

pub fn export_sync(
    config: &AppConfig,
    after_seq: Option<i64>,
    after_store_id: Option<&str>,
    out: impl Write,
) -> Result<()> {
    ensure!(
        after_seq.is_some() == after_store_id.is_some(),
        "cursor requires store_id and sequence"
    );
    ensure!(after_seq.is_none_or(|n| n >= 0), "negative after-seq");
    if let Some(id) = after_store_id {
        validate_store_id(id)?;
    }
    let store = Store::open(config, OpenMode::ReadOnly)?;
    let mut out = BufWriter::new(out);
    store
        .db
        .export_sync_snapshot(&store.store_id, after_seq, after_store_id, |record| {
            serde_json::to_writer(&mut out, &record)?;
            out.write_all(b"\n")?;
            Ok(())
        })?;
    out.flush()?;
    Ok(())
}

// 清单可复用，但不能把已有的仓库文件、输入包或其链接当作输出截断。
fn open_manifest(config: &AppConfig, bundle: &Path, output: &Path) -> Result<File> {
    let dir = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dest = dir
        .canonicalize()?
        .join(output.file_name().context("invalid missing list path")?);
    let root = config.paths.data_root.canonicalize()?;
    let sqlite = config.paths.sqlite_path.canonicalize()?;
    let reserved = ["blobs", "staging", "views", crate::STORE_ID_FILE];
    ensure!(
        !reserved
            .iter()
            .any(|name| dest.starts_with(root.join(name)))
            && dest != bundle.canonicalize()?
            && !["", "-wal", "-shm"].iter().any(|suffix| {
                let mut path = sqlite.as_os_str().to_owned();
                path.push(suffix);
                dest == Path::new(&path)
            }),
        "unsafe missing list destination"
    );
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&dest)?;
    let st = file.metadata()?;
    ensure!(st.is_file() && st.nlink() == 1, "unsafe missing list file");
    file.set_len(0)?;
    Ok(file)
}

pub fn plan_sync(
    config: &AppConfig,
    path: &Path,
    incoming: Option<&Path>,
    output: &Path,
) -> Result<()> {
    let bundle = Bundle::read(path)?;
    let store = Store::open(config, OpenMode::ReadOnly)?;
    let missing = bundle.missing(&store)?;
    if !missing.is_empty() {
        if let Some(root) = incoming.filter(|dir| dir.exists()) {
            ensure_same_dev(
                store.blobs.blobs_fd(),
                open_dir_nofollow(root)?.as_raw_fd(),
                "incoming directory",
            )?;
        }
    }
    drop(store);
    let mut out = BufWriter::new(open_manifest(config, path, output)?);
    for (hash, _) in missing {
        writeln!(out, "{}", hash.blob_rel_path().display())?;
    }
    out.flush()?;
    Ok(())
}

pub fn apply_sync(config: &AppConfig, path: &Path, incoming: &Path) -> Result<(String, i64)> {
    let mut bundle = Bundle::read(path)?;
    // 只带出校验过身份的 Blob 目录句柄，读库连接和共享锁在散列前释放。
    let (identity, blobs, missing) = {
        let reader = Store::open(config, OpenMode::ReadOnly)?;
        let missing = bundle.missing(&reader)?;
        if bundle.trees.is_empty()
            && bundle.tombstones.is_empty()
            && bundle.blobs.is_empty()
            && bundle.entities.is_empty()
            && bundle.deletions.is_empty()
        {
            return Ok((bundle.source_store_id, bundle.export_seq));
        }
        (reader.store_id, reader.blobs, missing)
    };
    let mut prepared = Vec::new();
    let mut root = None;
    for (hash, size) in missing {
        if blobs.check_blob_size(hash, size)? {
            // 上轮已发布但账本事务失败，重读校验后可直接补登记。
            ensure!(
                blobs.verify_blob_sha256(hash)? == size,
                "unregistered blob size mismatch"
            );
            continue;
        }
        let dir = match &root {
            Some(dir) => dir,
            None => root.insert(open_dir_nofollow(incoming)?),
        };
        prepared.push(
            blobs
                .prepare_incoming_blob(dir.as_raw_fd(), hash, size)
                .with_context(|| format!("preparing {hash}"))?,
        );
    }
    let store = Store::open(config, OpenMode::Existing)?;
    ensure!(identity == store.store_id, "store changed during sync");
    if let Some(dir) = root {
        for blob in &prepared {
            store.blobs.promote_prepared_blob(dir.as_raw_fd(), blob)?;
        }
    }
    if !bundle.blobs.is_empty() {
        store.blobs.syncfs()?;
    }
    for (hash, &size) in &bundle.blobs {
        ensure!(
            store.blobs.check_blob_size(hash, size)?,
            "missing blob {hash}"
        );
    }
    let trees = store.db.apply_sync_bundle(&mut bundle)?;
    crate::materialize::project(&store.db, &store.blobs, Some(trees), false)
        .context("sync committed but materialize failed")?;
    Ok((bundle.source_store_id, bundle.export_seq))
}

pub(crate) fn conflict_path(path: &str, tag: &str) -> String {
    let name = path.rsplit('/').next().unwrap();
    let split = name
        .rfind('.')
        .filter(|&i| i > 0 && i + 1 < name.len())
        .unwrap_or(name.len());
    let (base, ext) = path.split_at(path.len() - name.len() + split);
    format!("{base}.conflict-{tag}{ext}")
}

pub(crate) fn deterministic_conflict_uuid(id: &str, version: i64, hash: &BlobHash) -> String {
    let mut digest = Sha256::new();
    digest.update(b"snowstor/fork/v1\0");
    digest.update(id.as_bytes());
    digest.update(version.to_be_bytes());
    digest.update(hash.as_str().as_bytes());
    uuid_from_hash(digest)
}
pub(crate) fn derived_uuid(data: &[u8]) -> String {
    uuid_from_hash(Sha256::new().chain_update(data))
}
fn uuid_from_hash(digest: Sha256) -> String {
    let mut bytes = digest.finalize();
    bytes[6] = (bytes[6] & 15) | 0x80;
    bytes[8] = (bytes[8] & 63) | 0x80;
    let h = hex::encode(&bytes[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}
