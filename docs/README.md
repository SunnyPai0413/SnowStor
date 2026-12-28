# SnowStor 文档索引

SnowStor 是纯本地单 crate（`snowstor` / `snow`）冷数据归档系统：**本地入库 + NVMe 单 SQLite（Schema v2）+ 同盘增量硬链接投影视图**（`<data_root>/views/{tree_name}/`）。远程投递由 Syncthing 负责，只读暴露由外部 Caddy / dufs / rclone 负责，自身不监听网络端口。

## 文档导航

| 文档 | 内容 |
| --- | --- |
| [`../README.md`](../README.md) | 架构概览、快速开始、TOML 配置、核心安全边界与测试命令。 |
| [`SPEC.md`](SPEC.md) | 权威技术规格：存储与 `fs.rs`、仓库身份绑定与协作锁、SQLite Schema v2、入库、增量投影、GC、导出、CLI 与已知限制。 |

## 全新部署步骤

与旧 v0.1 不兼容且不做迁移（旧版见 Git 标签 `v0.1.0`）。从空目录开始：

1. 准备 `snowstor.toml`（所有字段严格校验、拒绝未知字段；`blobs/`、`staging/`、`views/` 同盘；源目录不得与受管理路径重叠；`[[sources]].mode` 省略默认安全只读 `mirror`，需要删源时显式写 `mode = "dropzone"`）。
2. `snow migrate` 初始化 SQLite Schema v2，并成对写入 `<data_root>/.snowstor-store-id` 与 SQLite `store_meta.store_id`（仅此命令可初始化/迁移；其余命令强制校验 `store_id`、WAL/FULL/FK 与 schema 版本）。
3. 为每个 `[[sources]].tree` 执行 `snow tree create <tree>`。
4. `snow ingest` / `snow watch` 入库并自动增量投影（或手动 `snow materialize`）。
5. 外部组件以只读方式挂载 `views/{tree_name}/`（`views/` 为程序专属只读投影目录）。
6. 需要还原时执行 `snow export --tree <tree> --dest <不存在的新目录>`（同父目录私有 staging 完成后原子发布）。

> 所有仓库读写/GC/导出操作经 `data_root` dirfd 协作 `flock` 串行化；`watch` 每轮持排他锁、休眠时释放。

## 校验入口

```bash
nix develop . -c cargo fmt -- --check
nix develop . -c cargo clippy --all-targets -- -D warnings
nix develop . -c cargo test
```

集成测试：`tests/fs_gc_tests.rs`、`tests/db_tests.rs`、`tests/ingest_tests.rs`、`tests/cli_tests.rs`（公共夹具 `tests/common/mod.rs`，对齐 `flake.nix` `cargoTestFlags`）。
