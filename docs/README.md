# SnowStor 文档索引

本目录是 SnowStor 当前架构的文档入口。SnowStor 的定位是：**纯本地入库引擎/守护进程 + NVMe 单 SQLite + 本地增量硬链接投影的只读视图**（`<data_root>/views/{tree_name}/`，由外部 Caddy/dufs/rclone 只读暴露），远程导入由 **Syncthing** 完成，SnowStor 自身不监听网络端口。`blobs/`、`staging/` 与 `views/` 必须同盘；`views/` 的同盘 `st_dev` 校验发生在投影时（`ensure_views_root`），而非所有 CLI 命令启动时。

## 文档导航

| 文档 | 内容 |
| --- | --- |
| [`../README.md`](../README.md) | 项目定位、架构概览、快速开始、TOML 配置示例、Syncthing dropzone/mirror 用法、`materialize` 投影与只读暴露、安全边界、运维与外部备份、测试命令。 |
| [`SPEC.md`](SPEC.md) | 权威技术规格：BlobStore 4 原语与 `LocalFsBlobStore` 布局、SQLite 全部表与约束、入库语义、`materialize` 投影规格、CLI 全部命令与参数、GC 规则、安全边界与测试目标。 |
| `.obsidian/` | 个人 Obsidian 配置，保持原样，不属于架构文档内容。 |

## 版本与兼容性

- 当前架构是相对 v0.1 的极简重构：纯本地入库引擎/守护进程 + NVMe 单 SQLite + 本地物化只读视图，无网络写入协议、无内置 HTTP API/WebDAV、无远程 CLI 客户端，远程导入完全外包给 Syncthing。
- **全新部署不兼容旧 v0.1 归档**：不读取、不迁移、不转换旧数据；旧版实现仅通过 Git 标签 **`v0.1.0`** 保留。
- 全新部署请从空数据目录开始：准备 TOML 配置 → `snow migrate` → 为每个 `[[sources]].tree` 执行 `snow tree create <tree>` → `snow ingest` / `snow watch` → `snow materialize`（或依赖 `ingest`/`watch`/`gc` 的自动联动投影）→ 由外部组件只读挂载 `views/{tree_name}/`。
- 旧版文档（v0.1 规格与旧部署模板）已从 `docs/` 移除，需要查阅时请检出 Git 标签 `v0.1.0`。
- 强制忽略规则：前缀 `.syncthing.`、`~syncthing~`、`._` 与精确名 `.stfolder`、`.stignore`、`.stversions`、`.DS_Store` 均为**大小写敏感**；仅精确名 `Thumbs.db` 为 ASCII 大小写不敏感匹配。详见 [`SPEC.md`](SPEC.md) 第 4.3 节与 [`../README.md`](../README.md) 第 4.3 节。

## 已知非阻断后置项

当前版本明确记录以下不阻断验收的后置项与边界：

- 与旧 v0.1 归档**不兼容**，不做数据迁移，仅通过 Git 标签 **`v0.1.0`** 保留旧实现与旧文档。
- 未在本地实测真实 `sqlite-vec` `.so` 端到端；测试覆盖无效扩展路径告警、精确余弦回退，以及 `vec0` stand-in 验证归一化与 tie-aware 重排与精确余弦一致。
- `export_to_path` 不防 root `bind mount` 等挂载命名空间绕过（导出守卫仅基于路径解析拒绝写入 `blobs/`）。

## 快速校验入口

```bash
nix develop . -c cargo test --workspace
```

测试目标与 `flake.nix` 的 `cargoTestFlags` 对齐：`--workspace --lib` 以及 `--test blobstore_tests`、`--test db_tests`、`--test ingest_tests`、`--test cli_tests`。对应集成测试文件为 `crates/snowstor-storage/tests/blobstore_tests.rs`、`crates/snowstor-db/tests/db_tests.rs`、`crates/snowstor-cli/tests/ingest_tests.rs` 与 `crates/snowstor-cli/tests/cli_tests.rs`。完整验收范围见 [`SPEC.md`](SPEC.md) 第 10 节，后置项见 [`SPEC.md`](SPEC.md) 第 11 节。
