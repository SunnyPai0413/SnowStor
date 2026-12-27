# SnowStor 文档索引

SnowStor 是纯本地单 crate（`snowstor` / `snow`）冷数据归档系统：**本地入库 + NVMe 单 SQLite + 同盘增量硬链接投影视图**（`<data_root>/views/{tree_name}/`）。远程投递由 Syncthing 负责，只读暴露由外部 Caddy / dufs / rclone 负责，自身不监听网络端口。

## 文档导航

| 文档 | 内容 |
| --- | --- |
| [`../README.md`](../README.md) | 架构概览、快速开始、TOML 配置、核心边界与测试命令。 |
| [`SPEC.md`](SPEC.md) | 权威技术规格：存储与 `fs.rs`、SQLite schema、入库、增量投影、GC、导出、CLI 与已知限制。 |

## 全新部署步骤

与旧 v0.1 不兼容且不做迁移（旧版见 Git 标签 `v0.1.0`）。从空目录开始：

1. 准备 `snowstor.toml`（确保 `blobs/`、`staging/`、`views/` 同盘）。
2. `snow migrate` 初始化 SQLite。
3. 为每个 `[[sources]].tree` 执行 `snow tree create <tree>`。
4. `snow ingest` / `snow watch` 入库并自动增量投影（或手动 `snow materialize`）。
5. 外部组件以只读方式挂载 `views/{tree_name}/`。

## 校验入口

```bash
nix develop . -c cargo fmt -- --check
nix develop . -c cargo clippy --all-targets -- -D warnings
nix develop . -c cargo test
```

集成测试：`tests/fs_gc_tests.rs`、`tests/db_tests.rs`、`tests/ingest_tests.rs`、`tests/cli_tests.rs`（公共夹具 `tests/common/mod.rs`，对齐 `flake.nix` `cargoTestFlags`）。
