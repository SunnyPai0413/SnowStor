# SnowStor

纯本地内容寻址冷数据归档与数据湖 CLI（单一 Rust crate `snowstor`，二进制 `snow`）：**本地入库引擎 + NVMe 单 SQLite + 同盘增量硬链接只读视图**。

- **内容寻址**：SHA-256 去重，不可变只读 Blob（`chmod 444`），物理路径与分类解耦。
- **单一元数据**：实体、版本、关系、多目录树、入库线索、镜像状态与 AI 语义/外部向量存于单个 SQLite（WAL + `synchronous=FULL` + `foreign_keys=ON` + FTS5 + 可选 `sqlite-vec`）。
- **零网络监听**：不提供 HTTP API / WebDAV / 远程客户端；远程导入交给 **Syncthing**，只读暴露由外部 **Caddy / dufs / rclone** 挂载 `<data_root>/views/{tree_name}/` 负责。
- **与旧 v0.1 不兼容**：不读取或迁移旧 v0.1 数据（旧实现仅保留在 Git 标签 `v0.1.0`），请从空目录部署。

权威契约见 [`docs/SPEC.md`](docs/SPEC.md)，文档索引见 [`docs/README.md`](docs/README.md)。

## 架构与数据布局

```text
Syncthing (dropzone / mirror) ──► snow ingest / watch ──► blobs/ + SQLite (NVMe)
                                          │
                                          ▼ (同盘硬链接增量投影)
                                   views/{tree}/ ──► Caddy / dufs / rclone (只读暴露)
```

```text
<data_root>/
├── blobs/{hex[0..2]}/{hex[2..4]}/sha256-{hex}   # 只读 Blob (0444)
├── staging/                                      # 同盘暂存，校验后原子 rename
├── views/{tree_name}/...                         # 同盘硬链接投影视图（可重建）
└── snowstor.sqlite                               # 默认 sqlite_path（可指向 NVMe）
```

> `blobs/`、`staging/`、`views/` 必须位于同一文件系统；`views/` 的同盘 `st_dev` 校验在投影时（`ensure_views_root`）执行，跨盘（`EXDEV`）fail-closed，绝不降级复制。

## 快速开始

```bash
nix develop .                       # 严禁 nix develop path:.
cargo build --release
./target/release/snow --help

snow migrate                        # 初始化/迁移 SQLite schema
snow tree create main               # 创建只读树（每个 [[sources]].tree 需先建树）
snow ingest                         # 单次扫描本地源并自动增量投影
snow watch                          # 持续轮询（默认 5s，Ctrl+C 优雅退出）
snow materialize [--tree main] [--dry-run]
snow tree ls main [path]
snow export --tree main --dest /srv/restore/main
snow gc [--prune-orphans] [--dry-run]
snow search "receipt 2025" --limit 20
snow ai set-vec --entity <id> --model m1 --vec '[0.1,0.2,0.3]'
snow ai vec-search --vec '[0.1,0.2,0.3]' --limit 10
```

- **联动**：`ingest`/`watch` 在单批 `syncfs` + SQLite 提交后、删 dropzone 源前先增量投影，投影失败保留源文件；`gc` 删 Blob 前先全树投影，投影失败中止 GC。

## 配置示例（`snowstor.toml`）

优先级：**CLI > `SNOWSTOR_*` 环境变量 > TOML > 默认值**（无凭据、密钥或网络监听字段）。

```toml
[paths]
data_root = "/srv/snowstor-data"
sqlite_path = "/nvme/snowstor/catalog.sqlite"   # 省略默认 <data_root>/snowstor.sqlite

[gc]
enabled = true
orphan_grace_secs = 604800
staging_grace_secs = 604800

[ingest]
poll_interval_secs = 5

[ai]
# sqlite_vec_path = "/opt/sqlite-vec/vec0.so"   # 可选；未配置时精确余弦检索

[[sources]]
id = "dropzone-main"
mode = "dropzone"                               # dropzone | mirror
tree = "main"
path = "/srv/snowstor-dropzone"
source_host = "az1"
cooldown_secs = 10
batch_max_files = 500
batch_max_bytes = 134217728
```

环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`、`SNOWSTOR_SQLITE_VEC_PATH`。

## 核心安全与运维边界

- **入库不污染源**：dropzone 与 mirror 均用 `reflink`（`FICLONE`）或流式复制写入 `staging/`，**永不 hardlink 源文件**；dropzone 删源前在源 inode 复核 `(dev, ino, size, mtime)`，变化即保留并告警；mirror 绝不改删源。
- **强制忽略**：跳过前缀 `.syncthing.` / `~syncthing~` / `._`、精确名 `.stfolder` / `.stignore` / `.stversions` / `.DS_Store`（大小写敏感）与 `Thumbs.db`（ASCII 大小写不敏感）。
- **投影安全**：全程基于 dirfd（`O_DIRECTORY|O_NOFOLLOW`、`fstatat`/`unlinkat`/`renameat`），不跟随 symlink；symlink 父路径与非空目录冲突一律 fail-closed。
- **备份**：SQLite 用一致快照（`.backup` / `VACUUM INTO` 或停服连同 `-wal`/`-shm` 复制）并与 `blobs/` 成对备份；`views/` 可随时用 `snow materialize` 重建。
- **已知限制**：不兼容 v0.1；本地测试未端到端加载真实 `sqlite-vec .so`；`snow export` 守卫不防 root `bind mount`。

## 开发与测试

```bash
nix develop . -c cargo fmt -- --check
nix develop . -c cargo clippy --all-targets -- -D warnings
nix develop . -c cargo test
```

集成测试对齐 `flake.nix` 的 `cargoTestFlags`：`tests/fs_gc_tests.rs`、`tests/db_tests.rs`、`tests/ingest_tests.rs`、`tests/cli_tests.rs`（共享夹具 `tests/common/mod.rs`）。
