//! Entity and AI subcommand implementations.
use std::fs;
use std::path::PathBuf;

use anyhow::{anyhow, bail, Context, Result};

use super::{open_db, open_store, AiCommand, EntityCommand};
use crate::config::AppConfig;
use crate::fs::LocalIngestOptions;
use crate::ingest::{entity_meta_from_metadata, hash_file};
use crate::model::{AiSemanticInput, AiSemanticStatus, EntityKind};

fn parse_octal_mode(raw: &str) -> Result<u32> {
    let trimmed = raw.trim();
    let digits = trimmed
        .strip_prefix("0o")
        .or_else(|| trimmed.strip_prefix("0O"))
        .unwrap_or(trimmed);
    let mode =
        u32::from_str_radix(digits, 8).map_err(|_| anyhow!("invalid octal mode: {raw:?}"))?;
    if mode > 0o7777 {
        bail!("mode out of range (0..=0o7777): {raw:?}");
    }
    Ok(mode)
}

pub(super) fn run_entity(config: &AppConfig, command: EntityCommand) -> Result<()> {
    let db = open_db(config)?;
    match command {
        EntityCommand::Get { id } => {
            let e = db
                .get_entity(&id)?
                .ok_or_else(|| anyhow!("entity not found: {id}"))?;
            let versions = db
                .list_entity_versions(&id)?
                .iter()
                .map(|v| v.version.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let blob = e.blob_hash.as_ref().map(|h| h.as_str()).unwrap_or("-");
            println!("id: {}", e.id);
            println!("kind: {}", e.kind);
            println!("blob_hash: {blob}");
            println!("meta_json: {}", e.meta_json);
            println!("versions: {versions}");
            println!("created_at: {}", e.created_at.to_rfc3339());
            println!("updated_at: {}", e.updated_at.to_rfc3339());
        }
        EntityCommand::Update {
            id,
            mode,
            mtime,
            uid,
            gid,
            symlink_target,
        } => {
            let e = db
                .get_entity(&id)?
                .ok_or_else(|| anyhow!("entity not found: {id}"))?;
            let mut meta = e.meta.clone();
            if let Some(v) = &mode {
                meta.mode = parse_octal_mode(v)?;
            }
            if let Some(v) = mtime {
                meta.mtime = v;
            }
            if let Some(v) = uid {
                meta.uid = Some(v);
            }
            if let Some(v) = gid {
                meta.gid = Some(v);
            }
            if let Some(v) = symlink_target {
                meta.symlink_target = Some(v);
            }
            meta.validate(e.kind)?;
            let updated = db.update_entity_meta(&id, &meta.to_json()?)?;
            println!(
                "updated entity {}: meta_json={}",
                updated.id, updated.meta_json
            );
        }
        EntityCommand::Replace { id, source_file } => {
            let e = db
                .get_entity(&id)?
                .ok_or_else(|| anyhow!("entity not found: {id}"))?;
            if e.kind != EntityKind::File {
                bail!("entity {id} is not a file entity");
            }
            let md = fs::symlink_metadata(&source_file)?;
            if !md.file_type().is_file() {
                bail!(
                    "source file {} must be a regular file",
                    source_file.display()
                );
            }
            let (hash, size) = hash_file(&source_file)?;
            let store = open_store(config)?;
            store.ingest_local_file(&hash, &source_file, LocalIngestOptions::default())?;
            store.sync_filesystem()?;
            let meta = entity_meta_from_metadata(&md, None);
            meta.validate(EntityKind::File)?;
            let v = db.replace_entity_blob(&id, &hash, size, &meta.to_json()?)?;
            println!(
                "replaced entity {} with {} (version {}, size {})",
                v.entity_id, v.blob_hash, v.version, size
            );
        }
        EntityCommand::Versions { id } => {
            if db.get_entity(&id)?.is_none() {
                bail!("entity not found: {id}");
            }
            for v in db.list_entity_versions(&id)? {
                println!(
                    "{}\t{}\t{}",
                    v.version,
                    v.blob_hash,
                    v.created_at.to_rfc3339()
                );
            }
        }
        EntityCommand::Link {
            parent_id,
            child_id,
            rel_name,
        } => {
            let rel = rel_name.unwrap_or_else(|| "link".to_string());
            let r = db.add_entity_relation(&parent_id, &child_id, &rel)?;
            println!("linked {} -> {} [{}]", r.parent_id, r.child_id, r.rel_name);
        }
        EntityCommand::Unlink {
            parent_id,
            child_id,
        } => {
            if db.remove_entity_relation(&parent_id, &child_id)? {
                println!("unlinked {parent_id} -> {child_id}");
            } else {
                println!("relation not found: {parent_id} -> {child_id}");
            }
        }
        EntityCommand::Relations { id } => {
            if db.get_entity(&id)?.is_none() {
                bail!("entity not found: {id}");
            }
            for r in db.list_entity_relations(&id)? {
                println!("{}\t{}\t{}", r.parent_id, r.child_id, r.rel_name);
            }
        }
    }
    Ok(())
}

fn load_vector_arg(vec_json: Option<&str>, vec_file: Option<&PathBuf>) -> Result<Vec<f32>> {
    let raw = match (vec_json, vec_file) {
        (Some(j), None) => j.to_string(),
        (None, Some(p)) => fs::read_to_string(p)?,
        (Some(_), Some(_)) => bail!("specify exactly one of --vec or --file"),
        (None, None) => bail!("one of --vec or --file is required"),
    };
    serde_json::from_str(&raw).context("invalid vector JSON")
}

fn parse_tags(tags: Option<&str>, extra: &[String]) -> Result<Option<String>> {
    if tags.is_none() && extra.is_empty() {
        return Ok(None);
    }
    let mut list: Vec<String> = Vec::new();
    if let Some(raw) = tags {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if trimmed.starts_with('[') {
                list.extend(
                    serde_json::from_str::<Vec<String>>(trimmed).context("invalid tags JSON")?,
                );
            } else {
                list.extend(
                    trimmed
                        .split(',')
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(String::from),
                );
            }
        }
    }
    list.extend(
        extra
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(String::from),
    );
    Ok(Some(serde_json::to_string(&list)?))
}

pub(super) fn run_ai(config: &AppConfig, command: AiCommand) -> Result<()> {
    let db = open_db(config)?;
    match command {
        AiCommand::Pending => {
            for r in db.list_ai_pending()? {
                println!(
                    "{}\t{}\t{}\t{}\t{}",
                    r.entity_id,
                    r.status.as_str(),
                    r.model.as_deref().unwrap_or("-"),
                    r.description.as_deref().unwrap_or(""),
                    r.tags_json.as_deref().unwrap_or("[]")
                );
            }
        }
        AiCommand::Set {
            entity_id,
            description,
            tags,
            tag,
            status,
            model,
        } => {
            let existing = db.get_ai_semantic(&entity_id)?;
            let parsed_tags = parse_tags(tags.as_deref(), &tag)?;
            let description =
                description.or_else(|| existing.as_ref().and_then(|r| r.description.clone()));
            let tags_json =
                parsed_tags.or_else(|| existing.as_ref().and_then(|r| r.tags_json.clone()));
            let status = match status.as_deref() {
                Some(raw) => raw.parse::<AiSemanticStatus>()?,
                None => existing
                    .as_ref()
                    .map(|r| r.status)
                    .unwrap_or(AiSemanticStatus::Pending),
            };
            let model = model.or_else(|| existing.as_ref().and_then(|r| r.model.clone()));
            let record = db.upsert_ai_semantic(&AiSemanticInput {
                entity_id: entity_id.clone(),
                description,
                tags_json,
                status,
                model,
            })?;
            println!(
                "set ai semantic for {}: status={} tags_json={}",
                record.entity_id,
                record.status.as_str(),
                record.tags_json.as_deref().unwrap_or("[]")
            );
        }
        AiCommand::Clear { entity_id } => {
            println!(
                "cleared ai semantic for {entity_id}: {}",
                db.delete_ai_semantic(&entity_id)?
            );
        }
        AiCommand::SetVec {
            entity,
            model,
            vec,
            file,
        } => {
            let emb = load_vector_arg(vec.as_deref(), file.as_ref())?;
            let r = db.store_embedding(&entity, &model, &emb)?;
            println!("set-vec {}: model={} dim={}", r.entity_id, r.model, r.dim);
        }
        AiCommand::VecSearch { vec, file, limit } => {
            let q = load_vector_arg(vec.as_deref(), file.as_ref())?;
            let r = db.search_vector(&q, limit)?;
            println!("limit: {}", r.limit);
            println!("backend: {}", r.backend);
            for h in r.results {
                println!(
                    "{}\t{:.6}\t{}\t{}",
                    h.entity_id,
                    h.score,
                    h.description.as_deref().unwrap_or(""),
                    h.tags_json.as_deref().unwrap_or("[]")
                );
            }
        }
        AiCommand::RebuildVec { dim } => {
            let (rebuilt_dim, indexed) = db.rebuild_vec_index(dim)?;
            println!("rebuilt ai_semantics_vec: dim={rebuilt_dim} indexed={indexed}");
        }
    }
    Ok(())
}
