//! `snowstor` 核心库根模块：把 各子模块串起来，并只对外暴露命令行与集成测试真正需要的最小接口。
//! - 管什么：模块装配、零依赖警告输出（`warn_log`），以及最小化公共重导出。
//! - 绝不会碰什么：不对外暴露底层 POSIX 原语或测试后门，也不引入 `tracing` 日志框架。

pub mod cli;
pub mod config;
pub mod db;
pub mod export;
pub mod fs;
pub mod gc;
pub mod ingest;
pub mod materialize;
pub mod model;
pub mod store;
pub mod sync;

#[cfg(test)]
use std::cell::RefCell;

#[cfg(test)]
thread_local! {
    static WARN_CAPTURE: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

/// 极简无依赖告警输出：直接往 stderr 打印 `[WARN] ...`（仅在内部单元测试捕获时写入线程局部缓冲）。
pub(crate) fn warn_log(msg: &str) {
    #[cfg(test)]
    {
        if WARN_CAPTURE.with(|cell| {
            if let Some(buf) = cell.borrow_mut().as_mut() {
                buf.push(msg.to_owned());
                return true;
            }
            false
        }) {
            return;
        }
    }
    eprintln!("[WARN] {msg}");
}

/// 仅内部单元测试用：临时捕获当前线程的 `warn_log` 输出。
#[cfg(test)]
pub(crate) fn capture_warnings<F: FnOnce() -> R, R>(f: F) -> (R, Vec<String>) {
    struct ClearOnDrop;
    /// 即使测试闭包中途 panic，`Drop` 也会清空线程局部捕获缓冲，防止污染同一线程的后续测试。
    impl Drop for ClearOnDrop {
        fn drop(&mut self) {
            WARN_CAPTURE.with(|cell| {
                cell.borrow_mut().take();
            });
        }
    }
    WARN_CAPTURE.with(|cell| *cell.borrow_mut() = Some(Vec::new()));
    let guard = ClearOnDrop;
    let result = f();
    let warnings = WARN_CAPTURE.with(|cell| cell.borrow_mut().take().unwrap_or_default());
    drop(guard);
    (result, warnings)
}

// 仅保留 `main.rs` 与集成测试需要的最小公共导出，其余底层实现留在 crate 内部。
pub use config::{
    AiConfig, AppConfig, GcConfig, IngestConfig, PathsConfig, SourceConfig, SourceMode,
    DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS,
};
pub use db::{
    cosine_similarity, decode_embedding_f32_le, default_orphan_grace, encode_embedding_f32_le,
    normalize_embedding_f32, validate_embedding_vector, MetaDb, TreeItem, TreePlan,
};
pub use export::{export_tree, ExportReport};
pub use fs::{ensure_same_fs, BlobStore, IngestMethod, LocalIngestOptions, PutOutcome};
pub use gc::{apply_gc, plan_gc, run_blob_gc, run_gc_with_db, GcOptions, GcPlan, GcReport};
pub use ingest::{
    ingest_all, ingest_all_with_stop, ingest_source, is_ignored_path, IngestReport,
    SourceIngestReport,
};
pub use materialize::{
    materialize, materialize_all, materialize_tree, MaterializeReport, VIEWS_DIR,
};
pub use model::*;
pub use store::{OpenMode, Store, STORE_ID_FILE};
