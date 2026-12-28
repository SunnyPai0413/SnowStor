# SnowStor

纯本地内容寻址冷数据归档与数据湖 CLI（单一 Rust crate `snowstor`，二进制 `snow`）：**本地入库引擎 + NVMe 单 SQLite + 同盘增量硬链接只读视图**。

- **内容寻址**：SHA-256 去重，不可变只读 Blob（`chmod 444`），物理路径与分类解耦。
- **单一元数据**：实体、版本、关系、多目录树、入库线索、镜像状态与 AI 语义/外部向量存于单个 SQLite（WAL + `synchronous=FULL` + `foreign_keys=ON` + FTS5 + `ai_semantics_embeddings`，Schema v2）。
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
├── .snowstor-store-id                            # 仓库身份文件（与 SQLite store_meta 双向绑定）
├── blobs/{hex[0..2]}/{hex[2..4]}/sha256-{hex}   # 只读 Blob (0444)
├── staging/                                      # 同盘暂存，校验后原子 rename
├── views/{tree_name}/...                         # 同盘硬链接投影视图（程序专属只读，可重建）
└── snowstor.sqlite                               # 默认 sqlite_path（可指向 NVMe）
```

> `blobs/`、`staging/`、`views/` 必须位于同一文件系统；`views/` 的同盘 `st_dev` 校验在投影时（`ensure_views_root`）执行，跨盘（`EXDEV`）fail-closed，绝不降级复制。

## 仓库身份与并发锁

- **身份绑定（Schema v2）**：`<data_root>/.snowstor-store-id` 与 SQLite `store_meta(key, value)` 中的 `store_id` 双向绑定；仅 `snow migrate` 可初始化/迁移 schema 并成对写入 `store_id`（v1 -> v2 首次升级时补齐）。其余读写/只读命令强制校验 `store_id` 与 WAL/FULL/FK，拒绝缺失库、未迁移库、错配库与未来 schema。
- **协作锁**：所有仓库读写/GC/导出操作经 `data_root` dirfd 协作 `flock` 串行化；`watch` 每轮持排他锁、休眠时释放，只读命令持共享锁。

## 快速开始

```bash
nix develop .                       # 严禁 nix develop path:.
cargo build --release
./target/release/snow --help

snow migrate                        # 初始化/迁移 SQLite schema 并成对写入 store_id
snow tree create main               # 创建只读树（每个 [[sources]].tree 需先建树）
snow ingest                         # 单次扫描本地源并自动增量投影
snow watch                          # 持续轮询（默认 5s，Ctrl+C 优雅退出）
snow materialize [--tree main] [--dry-run]
snow tree ls main [path]
snow export --tree main --dest /srv/restore/main   # 目标必须是不存在的新目录
snow gc [--prune-orphans] [--dry-run]
snow search "receipt 2025" --limit 20
snow ai set-vec --entity <id> --model m1 --vec '[0.1,0.2,0.3]'
snow ai vec-search --vec '[0.1,0.2,0.3]' --limit 10
```

- **联动**：`ingest`/`watch` 在单批 `syncfs`（作用于 `blobs/` 所在文件系统）+ SQLite 提交后，立即复核并删除本批 dropzone 源文件；扫描结束后统一执行一次 `materialize_tree`。已提交批次的数据已安全落盘并入库，投影失败仅报错而不回滚已提交批次，可重跑 `snow materialize` 补建视图；`gc` 删 Blob 前先全树投影，投影失败中止 GC。

## 配置示例（`snowstor.toml`）

优先级：**CLI > `SNOWSTOR_*` 环境变量 > TOML > 默认值**（无凭据、密钥或网络监听字段）。所有 TOML 配置严格拒绝未知字段（`deny_unknown_fields`）；启动前校验源目录互不重叠且不与 `data_root`/`blobs`/`staging`/`views`/`sqlite_path` 重叠。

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
# embedding_dim = 3                               # 可选；强制向量维度校验

[[sources]]
id = "dropzone-main"
mode = "dropzone"                               # 省略默认安全只读 mirror；删源必须显式写 dropzone
tree = "main"
path = "/srv/snowstor-dropzone"
source_host = "az1"
cooldown_secs = 10
batch_max_files = 500
batch_max_bytes = 134217728
```

环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_EMBEDDING_DIM`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`。

## 核心安全与运维边界

- **入库不污染源**：dropzone 与 mirror 均用 `reflink`（`FICLONE`）或流式复制写入 `staging/`，**永不 hardlink 源文件**；dropzone 删源前在源 inode 复核 `(dev, ino, size, mtime)`，变化即保留并告警；mirror 绝不改删源。Dropzone 去重命中已有 Blob 时，删源前对目标 Blob 校验 SHA-256（同批同哈希只验一次），防止坏 Blob 导致唯一健康副本被删；mirror 保持零二次哈希快速路径。
- **强制忽略**：跳过前缀 `.syncthing.` / `~syncthing~` / `._`、精确名 `.stfolder` / `.stignore` / `.stversions` / `.DS_Store`（大小写敏感）与 `Thumbs.db`（ASCII 大小写不敏感）。
- **拓扑与投影安全**：`tree_entries` 写事务与读取强制校验树拓扑（文件/软链接绝不可有子节点）与树名合法性，多树共享实体更新自动刷新全部受影响树；投影全程基于 dirfd（`O_DIRECTORY|O_NOFOLLOW`、`fstatat`/`unlinkat`/`renameat`），不跟随 symlink；symlink 父路径与非空未托管目录冲突一律 fail-closed。`views/` 定位为程序专属只读投影目录。
- **导出与 GC**：`snow export` 仅允许导出到不存在的新目录，经同父目录私有 staging 完成后单次原子 rename 发布，保证零部分写入、零越界；`snow gc --dry-run --prune-orphans` 与真实执行共用同一计划，精确反映拟删除孤儿实体释放的孤儿 Blob，物理删除中途失败对已删项即时 DB 对账。
- **纯同步二进制**：无 `tokio`、无 `tracing`（警告直接输出到 stderr）、无 `test-util` 后门。
- **备份**：SQLite 用一致快照（`.backup` / `VACUUM INTO` 或停服连同 `-wal`/`-shm` 复制）并与 `blobs/` 成对备份；`views/` 可随时用 `snow materialize` 重建。
- **已知限制**：不兼容 v0.1；协作 `flock` 仅约束遵守协议的本工具进程，不阻止非协作外部进程并发改写；`snow export` 守卫不防 root `bind mount`；dropzone 删除依赖生产者协作（提交到删源间被改写/替换的源文件会被保留并告警，且不在监听目录生成隔离/临时文件）。

## 开发与测试

```bash
nix develop . -c cargo fmt -- --check
nix develop . -c cargo clippy --all-targets -- -D warnings
nix develop . -c cargo test
```

集成测试对齐 `flake.nix` 的 `cargoTestFlags`：`tests/fs_gc_tests.rs`、`tests/db_tests.rs`、`tests/ingest_tests.rs`、`tests/cli_tests.rs`（共享夹具 `tests/common/mod.rs`）。
