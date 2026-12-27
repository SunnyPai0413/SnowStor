# SnowStor

SnowStor 是一个**纯本地入库引擎/守护进程 + NVMe 单 SQLite + 本地增量硬链接投影只读视图**的个人冷数据归档与数据湖系统。

- **内容寻址**：文件内容按 SHA-256 哈希去重后存为不可变 Blob，物理路径不表达分类。
- **多树视图**：同一批 Blob/实体可挂入多套只读目录树，无需复制数据。
- **单一权威元数据**：所有实体、版本、关系、树条目、入库线索、镜像状态与 AI 语义都存放在 NVMe 上的单个 SQLite 数据库。
- **远程导入外包给 Syncthing**：SnowStor 只扫描本地目录源（dropzone / mirror），不内置任何网络写入协议、HTTP API、WebDAV 服务或远程客户端，**自身不监听任何网络端口**。
- **本地物化只读视图**：`snow materialize` 将树增量投影到 `<data_root>/views/{tree_name}/`，文件以同盘硬链接指向 `blobs/`；只读暴露由外部组件（Caddy / dufs / rclone 等）挂载 `views/{tree_name}/` 负责，鉴权、TLS 与访问控制由外部组件承担。

> **兼容性声明**：本架构与旧 v0.1 归档**完全不兼容**，全新部署不会读取、迁移或转换旧 v0.1 数据。旧版实现仅通过 Git 标签 **`v0.1.0`** 保留；本版本**不做数据迁移**。请从空数据目录开始部署。

权威技术规格见 [`docs/SPEC.md`](docs/SPEC.md)，文档索引见 [`docs/README.md`](docs/README.md)。

---

## 1. 架构概览

```mermaid
flowchart TB
    SYNC["Syncthing（远程导入 / 跨站同步）"]
    DROP["本地 dropzone 目录<br/>Send & Receive"]
    MIRROR["本地 mirror 目录<br/>Receive Only"]
    CLI["Snow CLI<br/>migrate / ingest / watch / materialize / tree / entity / export / gc / search / ai"]
    INGEST["本地目录吞吐器<br/>snow ingest / snow watch"]
    MAT["增量硬链接投影<br/>snow materialize / ingest / watch / gc 联动"]

    subgraph STORE["crates/snowstor-storage"]
        BS["BlobStore 4 原语<br/>put / get / exists / delete"]
        LFS["LocalFsBlobStore<br/>staging → 校验 → chmod 444 → 原子 rename"]
        GC["GC（Mark-and-Sweep）<br/>仅显式触发；删 Blob 前先投影"]
    end

    subgraph NVME["NVMe 本地存储"]
        SQL[("单一权威 SQLite<br/>WAL + synchronous=FULL + foreign_keys=ON<br/>FTS5 + 可选 sqlite-vec")]
        BLOBS["data_root/blobs/{ab}/{cd}/{alg}-{hex}<br/>只读 Blob 文件"]
        STAGING["data_root/staging/<br/>同盘暂存"]
        VIEWS["data_root/views/{tree_name}/...<br/>同盘硬链接投影只读视图"]
    end

    EXT["外部只读暴露<br/>Caddy / dufs / rclone 挂载 views/{tree_name}/<br/>鉴权 / TLS / 访问控制由外部负责"]

    SYNC --> DROP
    SYNC --> MIRROR
    DROP --> INGEST
    MIRROR --> INGEST
    INGEST --> LFS
    LFS --> STAGING
    LFS --> BLOBS
    INGEST --> SQL
    INGEST --> MAT
    CLI --> INGEST
    CLI --> MAT
    CLI --> GC
    CLI --> SQL
    CLI --> LFS
    MAT --> SQL
    MAT --> BLOBS
    MAT --> VIEWS
    GC --> MAT
    GC --> SQL
    GC --> BLOBS
    EXT --> VIEWS
```

| 组件 | Crate | 职责 |
| --- | --- | --- |
| 核心模型 | `snowstor-core` | Blob 哈希解析、实体/元数据模型、路径与树名校验、忽略规则、TOML 配置与错误类型。 |
| 存储与 GC | `snowstor-storage` | `BlobStore` 异步 4 原语、`LocalFsBlobStore`、测试用 `MemBlobStore`、Mark-and-Sweep GC。 |
| 权威数据库 | `snowstor-db` | 单 SQLite 数据库的 schema 迁移、实体/版本/关系/树/线索/镜像状态/AI 语义读写与 FTS5/向量检索。 |
| 命令行 | `snowstor-cli` | `snow` 二进制：迁移、树管理、入库/监听、增量投影、导出、GC、搜索、AI 标注与外部向量检索。 |

### 数据目录布局

```text
<data_root>/
├── blobs/
│   └── {hex[0..2]}/{hex[2..4]}/{alg}-{hex}   # 只读 Blob（chmod 444）
├── staging/                                   # 同文件系统暂存，校验后原子 rename
├── views/
│   └── {tree_name}/...                        # 增量硬链接投影的只读视图（可重建）
└── snowstor.sqlite                            # 默认 sqlite_path（另有 -wal / -shm）
```

- `paths.sqlite_path` 可单独指向 NVMe 路径（例如 `/nvme/snowstor/catalog.sqlite`）；未配置时默认 `<data_root>/snowstor.sqlite`。
- `blobs/`、`staging/` 与 `views/` 必须位于同一文件系统，以保证原子 `rename`、reflink 与硬链接投影生效。`views/` 的同盘 `st_dev` 校验发生在投影时（`ensure_views_root`），而不是所有 CLI 命令启动时。

---

## 2. 快速开始

> 仓库通过 Nix flake 提供 Rust 工具链与 SQLite（含内置 FTS5）。进入开发环境后运行 `cargo` 命令，**不要**使用 `nix develop path:.`（会把 `target/` 复制进 Nix store）。

```bash
nix develop .
cargo build --release
./target/release/snow --help
```

准备配置文件 `snowstor.toml`（或通过 `SNOWSTOR_CONFIG` / `--config` 指定），示例见下一节。随后按需执行：

```bash
# 1. 初始化/迁移 SQLite schema（新部署从空目录开始）
snow migrate

# 2. 创建只读目录树（需为配置中每个 [[sources]].tree 创建对应树）
snow tree create main
snow tree create photos
snow tree list

# 3. 单次扫描本地源目录入库（dropzone / mirror；每批提交后自动增量投影该树）
snow ingest

# 4. 持续轮询监听（默认每 5s 一轮，Ctrl+C 优雅退出）
snow watch

# 5. 显式增量投影只读视图到 <data_root>/views/（--dry-run 零写入）
snow materialize --dry-run
snow materialize --tree main
snow materialize            # 投影全部树并清理已删除树的 views 目录

# 6. 查看树内容
snow tree ls main
snow tree ls main photos/2026

# 7. 导出整树或子树到本地目录（优先 reflink 零拷贝，还原 symlink 与空目录）
snow export --tree main --dest /srv/restore/main
snow export --tree main --virtual-path photos/2026 --dest /srv/restore/photos

# 8. 显式执行 GC（默认不删除孤儿实体；删 Blob 前先重新投影所有树）
snow gc
snow gc --prune-orphans --dry-run

# 9. 全文检索与 AI 语义（向量由外部计算后导入）
snow search "receipt 2025" --limit 20
snow ai pending
snow ai set <entity_id> --description "..." --tags "archive,receipt"
snow ai set-vec --entity <entity_id> --model text-embed-001 --vec '[0.1,0.2,0.3]'
snow ai vec-search --vec '[0.1,0.2,0.3]' --limit 10
```

`ingest` / `watch` / `gc` 与投影的联动：

- `snow ingest` 在每个批次 SQLite 提交后、删除 dropzone 源文件前，调用 `materialize_tree` 增量投影该源对应的树；投影失败时源文件保留供下轮重试。
- `snow watch` 每轮重复上述入库与投影流程；mirror 源在每轮末尾都会重新投影其树，以重试上一轮可能失败的投影。
- `snow gc` 在删除任何 Blob 之前先执行 `materialize_all` 投影全部树并清理已删除树的视图；投影失败则中止 GC，不删除任何 Blob 或孤儿实体。
- `snow materialize --tree <name>` 只投影指定树；不带 `--tree` 时投影全部树并清理 `views/` 中已不存在于 SQLite 的树目录。`--dry-run` 仅统计，不创建/删除/改写任何文件。

只读浏览由外部组件挂载 `views/{tree_name}/`，例如用 Caddy、dufs 或 rclone 以只读方式暴露该目录；SnowStor 自身不监听网络端口。

---

## 3. TOML 配置示例

配置优先级为 **CLI 覆盖 > 环境变量（`SNOWSTOR_*`）> TOML > 默认值**。配置模型中**没有凭据、密钥、认证、网络服务或远程端点字段**。

```toml
[paths]
# 数据根目录：包含 blobs/、staging/、views/，默认数据库也落在这里
data_root = "/srv/snowstor-data"
# 权威 SQLite 路径；省略时默认 <data_root>/snowstor.sqlite
sqlite_path = "/nvme/snowstor/catalog.sqlite"

[gc]
# 是否允许 GC；默认 true。GC 只由显式 CLI 命令触发，无后台任务
enabled = true
# 孤儿实体/孤儿 Blob 宽限期（秒），默认 7 天 = 604800
orphan_grace_secs = 604800
# staging 暂存保护宽限期（秒），默认 7 天 = 604800
staging_grace_secs = 604800

[ingest]
# snow watch 轮询间隔（秒），默认 5，必须 >= 1
poll_interval_secs = 5

[ai]
# 可选：本地 sqlite-vec 可执行扩展（.so）路径；不配置时使用精确余弦检索
# sqlite_vec_path = "/opt/sqlite-vec/vec0.so"

[[sources]]
# 唯一源标识：^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$
id = "dropzone-main"
# "dropzone"（Syncthing Send & Receive）或 "mirror"（Syncthing Receive Only）
mode = "dropzone"
# 目标只读树名：^[a-z0-9][a-z0-9._-]{0,63}$
tree = "main"
path = "/srv/snowstor-dropzone"
# 记入 ingest_clues.source_host 的主机标签，默认 "local"
source_host = "az1"
# dropzone 文件/符号链接 mtime 静默冷却期（秒），默认 10，可为 0
cooldown_secs = 10
# 单批最多文件数，默认 500，必须 >= 1
batch_max_files = 500
# 单批最大字节数，默认 128 MiB，必须 >= 1
batch_max_bytes = 134217728

[[sources]]
id = "mirror-photos"
mode = "mirror"
tree = "photos"
path = "/srv/snowstor-mirror/photos"
source_host = "az1"
cooldown_secs = 10
batch_max_files = 500
batch_max_bytes = 134217728
```

常用环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`、`SNOWSTOR_SQLITE_VEC_PATH`。

---

## 4. 本地目录入库与 Syncthing

SnowStor 本身不做网络接收；跨机/跨站文件投递完全由 **Syncthing** 完成。

### 4.1 dropzone 模式（Syncthing `Send & Receive`）

1. 扫描源目录，跳过垃圾文件与忽略规则命中的路径。
2. 仅处理文件/符号链接的 `mtime` 静默超过 `cooldown_secs`（默认 `10s`）的稳定条目（不跟随 symlink）。
3. 流式计算 SHA-256；若 `blobs/` 已存在则直接去重。
4. 在 `staging/` 创建同盘临时文件：优先尝试 `reflink`（`FICLONE` / `copy_file_range`），不支持时退化为流式复制；**入库永不 hardlink 源文件**（`dropzone_auto` 等价于 `reflink_or_copy`），因此源文件内容与权限不被修改。校验哈希后 `chmod 444` 并原子 `rename` 到 `blobs/{ab}/{cd}/{alg}-{hex}`。
5. 整批执行一次 `syncfs` 刷盘，随后**单事务**写入 SQLite。
6. **确认 SQLite 提交成功后**先调用 `materialize_tree` 增量投影目标树；投影失败时不删除任何源文件，源文件保留供下轮重试。
7. 投影成功后，删除源文件/符号链接前在隔离的源 inode 上复核 `(dev, ino, size, mtime)` 指纹；仅当指纹与扫描时一致才删除，否则保留源文件并告警，随后顺手清理空子目录。任何失败路径都不会丢失源文件。

### 4.2 mirror 模式（Syncthing `Receive Only`）

1. 通过 `mirror_state` 跳过 `(size, mtime)` 未变的文件；目录/符号链接在树条目已存在且元数据未变时同样跳过。
2. 新增/变更文件优先 `reflink`（`FICLONE` / `copy_file_range`）零拷贝到 `staging/`，校验哈希后 `chmod 444` 并原子落入 `blobs/`；不支持 reflink 时退化流式复制（禁止 hardlink）。
3. 单事务更新 SQLite 与 `mirror_state`，提交后增量投影目标树；每轮扫描末尾还会再次投影该树，以重试上一轮可能失败的投影。
4. **绝不修改或删除源目录中的任何文件**（因此不会对源文件执行 chmod、hardlink 或删除）。

### 4.3 强制忽略规则与批量提交

- 任意路径段命中以下规则即跳过。**仅 `Thumbs.db` 使用 ASCII 大小写不敏感匹配**（如 `thumbs.db`、`THUMBS.DB` 也会跳过）；其余前缀/精确名均为**大小写敏感**：
  - 前缀：`.syncthing.`、`~syncthing~`、`._`
  - 精确名：`.stfolder`、`.stignore`、`.stversions`、`.DS_Store`
  - 精确名：`Thumbs.db`（ASCII 大小写不敏感）
- 被忽略的条目不会被入库，也不会被删除（dropzone 模式下保持原样）。
- 单次扫描按批次聚合：默认 `max_files = 500` 或 `max_bytes = 128 MiB` 先到者触发提交；每批只做一次 `syncfs` 与一次 SQLite 事务。

### 4.4 AZ2 与跨站

AZ2 仅被动运行 **Syncthing** 作为同步接收节点，**不运行 SnowStor ingest / watch**。所有离线暂存与跨站重传都由 Syncthing 负责，SnowStor 侧没有 AZ2 应急暂存队列或节点角色切换机制。

---

## 5. 本地物化只读视图：`snow materialize`

`snow materialize` 把 SQLite 中的树增量投影为 `<data_root>/views/{tree_name}/...`：

- **投影规则**：`file` 实体以硬链接指向 `blobs/` 中的只读 Blob（同一 `(dev, ino)`）；`group` 实体、显式空目录（`entity_id = NULL`）与隐式父目录创建为真实目录；`symlink` 实体按 `meta_json.symlink_target` 还原为 symlink，支持悬空链接，**绝不跟随或穿透 symlink 写入**。
- **同盘约束**：`views/` 与 `blobs/` 必须位于同一文件系统。投影时 `ensure_views_root` 校验 `st_dev`，硬链接返回 `EXDEV` 时 fail-closed 报错，**绝不退化为复制**。
- **增量 Diff**：未变化的硬链接（同 `(dev, ino)`）保持不变、不产生 inode churn；变化条目先在同目录创建临时名再原子 `renameat` 替换；过期条目自底向上 unlink/rmdir；已删除树的 `views/` 目录在 `snow materialize`（不带 `--tree`）时安全清理。
- **类型替换与冲突**：磁盘上为普通文件/其他非目录的父路径，若期望为目录，会通过 dirfd 上的 `unlinkat + mkdirat` 安全替换；**symlink 父路径始终 fail-closed**；期望为文件或 symlink 但磁盘上存在非空目录时 fail-closed 报错（不删除目录内容）；空目录可被替换。
- **安全边界**：所有路径经 `validate_virtual_path` 防穿越校验；扫描、替换与清理均基于目录描述符（`O_DIRECTORY|O_NOFOLLOW`、`AT_SYMLINK_NOFOLLOW`、`renameat`/`unlinkat`/`mkdirat`），不跟随 symlink，不越出树根目录。
- **统计**：输出 `materialize dry_run=... linked=... unchanged=... unlinked=... dirs_created=... dirs_removed=... symlinks_updated=...`。`--dry-run` 仅计算统计并校验预检条件，零文件系统写入（不创建 `views/` 或任何条目）。
- **外部只读暴露**：`views/{tree_name}/` 可直接由外部 Caddy、dufs、rclone 等以只读方式挂载/暴露；SnowStor 不监听网络端口，鉴权/TLS/访问控制由外部组件负责。

---

## 6. 安全边界

- **无网络监听**：SnowStor 是纯本地 CLI/守护进程，不提供 HTTP API、WebDAV 或任何网络服务，也不监听端口。
- **只读暴露外包**：如需跨机/只读访问，由外部组件（Caddy / dufs / rclone 等）挂载 `views/{tree_name}/`，并由该组件负责鉴权、TLS 与访问控制；不要无保护地直接暴露 `views/`。
- **无凭据配置**：配置文件与环境变量中不存在认证/密钥字段。
- **本地可执行扩展**：`sqlite-vec` 的 `.so` 是本地可执行扩展，仅在 `[ai] sqlite_vec_path` 显式配置时加载；只允许使用来自可信来源、经过校验的扩展文件，不要加载不可信二进制。
- **GC 仅显式触发**：没有后台 GC 或清理任务；`snow gc` 默认不删除孤儿实体，`--prune-orphans` 才按宽限期清理；删除 Blob 前会先投影全部树，投影失败即中止。
- **只读导出**：`snow export` 仅读取 Blob 并写入目标目录，不修改源数据；导出守卫会拒绝写入 `data_root/blobs/`（包括经 symlink 或 `--dest` 指向 `blobs/` 的路径），并在创建任何目标路径前校验全部条目。
- **symlink 与投影安全**：入库、导出与投影均不跟随 symlink；投影要求 `views/` 与 `blobs/` 同盘（投影时校验 `st_dev`），遇 symlink 父路径、非空目录冲突或 `EXDEV` 一律 fail-closed。

---

## 7. 运维与外部备份

- **SQLite WAL 一致性备份**：数据库使用 WAL + `synchronous=FULL` + `foreign_keys=ON`。直接复制运行中的 `snowstor.sqlite` 可能得到不一致快照；必须使用 SQLite 一致快照（例如 `sqlite3 snowstor.sqlite ".backup '/backup/snowstor.sqlite'"` 或 `VACUUM INTO`），或先停止 `snow watch` / `snow ingest` / `snow materialize` 再复制数据库及 `-wal`/`-shm` 文件。
- **Blob 备份**：`blobs/` 随 `data_root` 一起备份；数据库与 Blob 应尽量成对快照，避免恢复后出现悬空引用。
- **`views/` 可重建**：`views/` 是从 SQLite 与 `blobs/` 派生的只读投影，不属于权威数据，可不纳入备份；恢复后运行 `snow materialize`（或 `snow materialize --dry-run` 预检）即可重建。
- **外部备份**：SnowStor 不内置备份调度；由外部工具（快照、rsync/Syncthing、离线备份介质等）按站点策略完成。
- **GC 宽限**：默认 `orphan_grace_secs` 与 `staging_grace_secs` 均为 7 天，保护刚入库或暂存中的文件。`snow gc` 仅删除 `blobs/` 中未被 `entities` / `entity_versions` 引用且 `mtime` 超出宽限期的孤儿文件；对 `staging/` 中超出 `staging_grace_secs` 的普通暂存文件也会清理，未超宽限期的暂存文件受保护（`--dry-run` 仅报告）。删除 Blob 前会先执行全树投影，投影失败则中止 GC。
- **健康检查**：没有 HTTP health 端点；可通过 `snow migrate` 输出的 `schema_version` 确认数据库可打开，通过 `snow materialize --dry-run` 预检视图与存储一致性。

---

## 8. 测试

对齐 `flake.nix` 的 `cargoTestFlags`（`--workspace --lib` 加 `--test blobstore_tests`、`--test db_tests`、`--test ingest_tests`、`--test cli_tests`），测试目标包括：

| 测试目标 | 覆盖范围 |
| --- | --- |
| `--workspace --lib` | 各 crate 单元测试（core 契约、配置、忽略规则、storage、db、cli 等） |
| `blobstore_tests` | `LocalFsBlobStore` / `MemBlobStore`、staging → 校验 → `chmod 444` → 原子 rename、去重、reflink/copy 回退、入库永不 hardlink 源、`syncfs`、导出守卫、GC |
| `db_tests` | SQLite WAL / `synchronous=FULL` / `foreign_keys`、迁移、约束、判环、版本、空目录、symlink、FTS5、外部向量 L2 归一化与零/NaN/Inf 拒绝、精确余弦与 `vec0` stand-in 一致性、GC 活跃集合 |
| `ingest_tests` | dropzone 冷却期/提交与投影成功后才删源/指纹复核防 TOCTOU/失败保留源、mirror `mirror_state` 且绝不改删源、忽略规则大小写、批量阈值单次 `syncfs` + 单事务、`snow watch` 轮询与 `Ctrl+C` 优雅退出、入库联动投影与失败重试 |
| `cli_tests` | 全部子命令（`migrate`、`tree`、`entity`、`ingest`、`watch`、`materialize`、`export`、`gc`、`search`、`ai`）、配置优先级、GC 开关/宽限/孤儿清理、export reflink/symlink/空目录/防写入 `blobs/`、materialize 增量投影/类型替换/非空目录冲突 fail-closed/已删树清理/`--dry-run`、GC 前置投影与失败中止、拒绝 `serve` 与 `--http-bind` |

```bash
# 工作区全量测试
nix develop . -c cargo test --workspace

# 常用静态/单元检查
nix develop . -c cargo check --workspace
nix develop . -c cargo clippy --workspace --all-targets
```

> 运行 `cargo` 时使用 `nix develop . -c ...`，不要使用 `--target-dir /tmp/...`，也不要运行 `nix develop path:.`。

---

## 9. 已知非阻断后置项

以下为当前版本已明确记录、**不阻断验收**的后置项与已知边界：

- **旧 v0.1 归档不兼容**：本架构不做任何数据迁移，不读取、迁移或转换旧 v0.1 数据；旧实现与旧文档仅通过 Git 标签 **`v0.1.0`** 保留。
- **未在本地实测真实 `sqlite-vec` `.so` 端到端**：当前测试覆盖未配置/无效 `sqlite_vec_path` 时的告警与精确余弦回退，并通过 `vec0` stand-in 验证归一化与 tie-aware 重排结果与精确余弦一致；真实 `sqlite-vec` 可执行扩展的加载与查询尚未在本仓库本地测试环境完成端到端实测。
- **`export_to_path` 不防 root `bind mount`**：`snow export` 的导出守卫会拒绝写入 `data_root/blobs/`（含经 symlink 或 `--dest` 指向 `blobs/`），但它基于路径解析与规范化，不防御 root 级别的 `bind mount` 等挂载命名空间绕过。

---

## 10. 文档

- [`docs/SPEC.md`](docs/SPEC.md)：权威技术规格（数据模型、SQLite schema、BlobStore、入库、物化投影、CLI、GC、安全、后置项与测试目标）。
- [`docs/README.md`](docs/README.md)：文档索引、版本兼容说明与已知后置项。
- 旧 v0.1 文档已移除；旧实现仅通过 Git 标签 `v0.1.0` 保留，且不做数据迁移。
