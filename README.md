# SnowStor

SnowStor 是一个**纯本地入库引擎 + NVMe 单 SQLite + 纯只读 WebDAV** 的个人冷数据归档与数据湖系统。

- **内容寻址**：文件内容按 SHA-256 哈希去重后存为不可变 Blob，物理路径不表达分类。
- **多树视图**：同一批 Blob/实体可挂入多套只读目录树，无需复制数据。
- **单一权威元数据**：所有实体、版本、关系、树条目、入库线索、镜像状态与 AI 语义都存放在 NVMe 上的单个 SQLite 数据库。
- **远程导入外包给 Syncthing**：SnowStor 只扫描本地目录源（dropzone / mirror），不内置任何网络写入协议、HTTP 上传接口或远程客户端。
- **只读出口**：WebDAV 100% 纯只读，支持 `OPTIONS` / `PROPFIND` / `GET`（含 HTTP `Range`）/ `HEAD`，所有写方法统一返回 `405`。

> **兼容性声明**：本架构与旧 v0.1 归档**完全不兼容**，全新部署不会读取、迁移或转换旧 v0.1 数据。旧版实现仅通过 Git 标签 **`v0.1.0`** 保留；本版本**不做数据迁移**。请从空数据目录开始部署。

权威技术规格见 [`docs/SPEC.md`](docs/SPEC.md)，文档索引见 [`docs/README.md`](docs/README.md)。

---

## 1. 架构概览

```mermaid
flowchart TB
    SYNC["Syncthing（远程导入 / 跨站同步）"]
    DROP["本地 dropzone 目录<br/>Send & Receive"]
    MIRROR["本地 mirror 目录<br/>Receive Only"]
    CLI["Snow CLI<br/>serve / migrate / ingest / watch / tree / entity / export / gc / search / ai"]
    INGEST["本地目录吞吐器<br/>snow ingest / snow watch"]

    subgraph STORE["crates/snowstor-storage"]
        BS["BlobStore 4 原语<br/>put / get / exists / delete"]
        LFS["LocalFsBlobStore<br/>staging → 校验 → chmod 444 → 原子 rename"]
        GC["GC（Mark-and-Sweep）<br/>仅显式触发"]
    end

    subgraph NVME["NVMe 本地存储"]
        SQL[("单一权威 SQLite<br/>WAL + synchronous=FULL + foreign_keys=ON<br/>FTS5 + 可选 sqlite-vec")]
        BLOBS["data_root/blobs/{ab}/{cd}/{alg}-{hex}<br/>只读 Blob 文件"]
        STAGING["data_root/staging/<br/>同盘暂存"]
    end

    API["只读 HTTP / WebDAV<br/>默认 127.0.0.1:8080"]
    READER["外部只读客户端<br/>浏览器 / curl / rclone / WebDAV 客户端"]

    SYNC --> DROP
    SYNC --> MIRROR
    DROP --> INGEST
    MIRROR --> INGEST
    INGEST --> LFS
    LFS --> STAGING
    LFS --> BLOBS
    INGEST --> SQL
    CLI --> INGEST
    CLI --> GC
    CLI --> SQL
    CLI --> LFS
    GC --> SQL
    GC --> BLOBS
    API --> SQL
    API --> BLOBS
    READER --> API
```

| 组件 | Crate | 职责 |
| --- | --- | --- |
| 核心模型 | `snowstor-core` | Blob 哈希解析、实体/元数据模型、路径与树名校验、忽略规则、TOML 配置与错误类型。 |
| 存储与 GC | `snowstor-storage` | `BlobStore` 异步 4 原语、`LocalFsBlobStore`、测试用 `MemBlobStore`、Mark-and-Sweep GC。 |
| 权威数据库 | `snowstor-sidecar` | 单 SQLite 数据库的 schema 迁移、实体/版本/关系/树/线索/镜像状态/AI 语义读写与 FTS5/向量检索。 |
| 只读服务 | `snowstor-api` | 纯 HTTP 只读 WebDAV、健康检查、只读 AI 检索端点。 |
| 命令行 | `snowstor-cli` | `snow` 二进制：迁移、树管理、入库/监听、导出、GC、搜索、AI 标注与向量检索。 |

### 数据目录布局

```text
<data_root>/
├── blobs/
│   └── {hex[0..2]}/{hex[2..4]}/{alg}-{hex}   # 只读 Blob（chmod 444）
├── staging/                                   # 同文件系统暂存，校验后原子 rename
└── snowstor.sqlite                            # 默认 sqlite_path（另有 -wal / -shm）
```

`paths.sqlite_path` 可单独指向 NVMe 路径；`blobs/` 与 `staging/` 必须位于同一文件系统，以保证原子 `rename` 与 reflink/hardlink 生效。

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

# 3. 单次扫描本地源目录入库（dropzone / mirror）
snow ingest

# 4. 持续轮询监听（默认每 5s 一轮，Ctrl+C 优雅退出）
snow watch

# 5. 查看树内容
snow tree ls main
snow tree ls main photos/2026

# 6. 导出整树或子树到本地目录（优先 reflink 零拷贝，还原 symlink 与空目录）
snow export --tree main --dest /srv/restore/main
snow export --tree main --virtual-path photos/2026 --dest /srv/restore/photos

# 7. 启动纯只读 WebDAV / 检索服务（默认 127.0.0.1:8080 纯 HTTP）
snow serve

# 8. 显式执行 GC（默认不删除孤儿实体）
snow gc
snow gc --prune-orphans --dry-run

# 9. 全文检索与 AI 语义
snow search "receipt 2025" --limit 20
snow ai pending
snow ai set <entity_id> --description "..." --tags "archive,receipt"
snow ai embed
snow ai vec-search "发票" --limit 10
```

健康检查与只读检索：

```bash
curl http://127.0.0.1:8080/v1/health
curl 'http://127.0.0.1:8080/v1/ai/search?q=receipt&limit=20'
curl -X POST http://127.0.0.1:8080/v1/ai/search/vector \
  -H 'content-type: application/json' \
  -d '{"vector":[0.1,0.2,0.3],"limit":10}'

# WebDAV 只读浏览与 Range 下载
curl -X PROPFIND -H 'Depth: 1' http://127.0.0.1:8080/main/
curl -H 'Range: bytes=0-1023' http://127.0.0.1:8080/main/path/to/file.bin
```

---

## 3. TOML 配置示例

配置优先级为 **CLI 覆盖 > 环境变量（`SNOWSTOR_*`）> TOML > 默认值**。配置模型中**没有凭据、密钥、认证或远程端点字段**。

```toml
[server]
# 默认仅监听本机回环；纯 HTTP，无 TLS/H3/内置认证
http_bind = "127.0.0.1:8080"

[paths]
# 数据根目录：包含 blobs/、staging/，默认数据库也落在这里
data_root = "/srv/snowstor-data"
# 权威 SQLite 路径；省略时默认 <data_root>/snowstor.sqlite
sqlite_path = "/nvme/snowstor/snowstor.sqlite"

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
# 可选：本地 sqlite-vec 可执行扩展（.so）路径；不配置时使用确定性余弦回退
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

常用环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_HTTP_BIND`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`、`SNOWSTOR_SQLITE_VEC_PATH`。

---

## 4. 本地目录入库与 Syncthing

SnowStor 本身不做网络接收；跨机/跨站文件投递完全由 **Syncthing** 完成。

### 4.1 dropzone 模式（Syncthing `Send & Receive`）

1. 扫描源目录，跳过垃圾文件与忽略规则命中的路径。
2. 仅处理文件/符号链接的 `mtime` 静默超过 `cooldown_secs`（默认 `10s`）的稳定条目（不跟随 symlink）。
3. 流式计算 SHA-256；若 `blobs/` 已存在则直接去重。
4. 在 `staging/` 创建同盘临时文件：优先尝试 `reflink`（`FICLONE` / `copy_file_range`），其次 `hardlink`（dropzone 源随后会删源，故允许），均失败时退化为流式复制；校验哈希后 `chmod 444` 并原子 `rename` 到 `blobs/{ab}/{cd}/{alg}-{hex}`。
5. 整批执行一次 `syncfs` 刷盘，随后**单事务**写入 SQLite。
6. **确认 SQLite 提交成功后**才删除源文件/符号链接并顺手清理空子目录；任何失败路径都不会丢失源文件。

### 4.2 mirror 模式（Syncthing `Receive Only`）

1. 通过 `mirror_state` 跳过 `(size, mtime)` 未变的文件；目录/符号链接在树条目已存在且元数据未变时同样跳过。
2. 新增/变更文件优先 `reflink`（`FICLONE` / `copy_file_range`）零拷贝到 `staging/`，校验哈希后 `chmod 444` 并原子落入 `blobs/`；不支持 reflink 时退化流式复制（禁止 hardlink）。
3. 单事务更新 SQLite 与 `mirror_state`。
4. **绝不修改或删除源目录中的任何文件**（因此不会对源文件执行 chmod 或 hardlink）。

### 4.3 强制忽略规则与批量提交

- 任意路径段命中以下规则即跳过。**仅 `Thumbs.db` 使用 ASCII 大小写不敏感匹配**（如 `thumbs.db`、`THUMBS.DB` 也会跳过）；其余前缀/精确名均为**大小写敏感**：
  - 前缀：`.syncthing.`、`~syncthing~`、`._`
  - 精确名：`.stfolder`、`.stignore`、`.stversions`、`.DS_Store`
  - 精确名：`Thumbs.db`（ASCII 大小写不敏感）
- 被忽略的条目不会被入库、不会被删除（dropzone 模式下保持原样），WebDAV 侧同样隐藏这些名字及其子树。
- 单次扫描按批次聚合：默认 `max_files = 500` 或 `max_bytes = 128 MiB` 先到者触发提交；每批只做一次 `syncfs` 与一次 SQLite 事务。

### 4.4 AZ2 与跨站

AZ2 仅被动运行 **Syncthing** 作为同步接收节点，**不运行 SnowStor ingest / WebDAV**。所有离线暂存与跨站重传都由 Syncthing 负责，SnowStor 侧没有 AZ2 应急暂存队列或节点角色切换机制。

---

## 5. 只读 WebDAV 与只读 API

服务默认绑定 `127.0.0.1:8080` 纯 HTTP：

- `GET /v1/health`：返回 `status`（`data_root`/`blobs`/`staging` 全部可访问时为 `ok`，否则为 `degraded`，探测本身不会创建缺失目录）、`storage`（三个路径的 `path` 与 `accessible`）、`schema_version` 与 `vec_backend`；数据库查询失败返回 `500` 与统一错误体 `{"error":{"code":"...","message":"..."}}`。
- `GET /v1/ai/search?q=...&limit=...`：FTS5 全文检索；`limit` 默认 `50`，钳制到 `1..=200`（非整数 `limit` 返回 `400`）；结果项含 `entity_id`、`description`、`tags`、`status`、`model`、`updated_at`。
- `POST /v1/ai/search/vector`：请求体 `{"vector":[f32...],"limit":<可选>}`；非空有限向量校验失败返回 `400`；响应含 `limit`、`backend` 与按相似度排序的 `results`（每项含 `entity_id`、`description`、`tags`、`status`、`model`、`embedding_model`、`score`）。
- WebDAV 路由 `/{tree_name}/...`：

| 方法 | 行为 |
| --- | --- |
| `OPTIONS` | 返回 `200`、`Allow: GET, HEAD, PROPFIND, OPTIONS` 与 `DAV: 1` |
| `PROPFIND` | 必须携带 `Depth` 且仅接受 `0` 或 `1`（缺失/非法返回 `400`），成功返回 `207 Multi-Status` `application/xml` |
| `GET` | 读取 Blob；**支持 HTTP `Range`** 单段范围，返回 `206 Partial Content`、`Accept-Ranges: bytes`、`Content-Range`；非法/多段/不可满足范围返回 `416`（带 `Content-Range: bytes */<size>`） |
| `HEAD` | 与 `GET` 相同的状态码和响应头，无响应体 |
| 其他所有方法 | `PUT`/`POST`/`MKCOL`/`DELETE`/`MOVE`/`COPY`/`LOCK`/`UNLOCK`/`PROPPATCH`/`PATCH` 等统一返回 `405 Method Not Allowed` 与 `Allow: GET, HEAD, PROPFIND, OPTIONS` |

路径经过严格防穿越校验（拒绝 `..`、编码斜杠/反斜杠、NUL、空段等），并跳过忽略规则命中的垃圾文件名及其子树；查询 SQLite `tree_entries` 后直接读取本地 `blobs/`。目录（含空目录与 group）、symlink 与缺失 Blob 的 `GET`/`HEAD` 返回 `404`。WebDAV 树全部只读（`trees.mode` 仅允许 `ro`）。

---

## 6. 安全边界

- **仅本机回环**：默认绑定 `127.0.0.1:8080` 纯 HTTP；**无内置认证、无 TLS、无 HTTP/3/QUIC**，不得直接暴露公网。
- **跨机访问**：由外部反向代理（终止 TLS、鉴权、访问控制）或 Tailscale 等私有网络承载。
- **无凭据配置**：配置文件与环境变量中不存在认证/密钥字段。
- **本地可执行扩展**：`sqlite-vec` 的 `.so` 是本地可执行扩展，仅在 `[ai] sqlite_vec_path` 显式配置时加载；只允许使用来自可信来源、经过校验的扩展文件，不要加载不可信二进制。
- **GC 仅显式触发**：没有后台 GC 或清理任务；`snow gc` 默认不删除孤儿实体，`--prune-orphans` 才按宽限期清理。
- **只读导出**：`snow export` 仅读取 Blob 并写入目标目录，不修改源数据；导出守卫会拒绝写入 `data_root/blobs/`（包括经 symlink 或 `--dest` 指向 `blobs/` 的路径），并在创建任何目标路径前校验全部条目。

---

## 7. 运维与外部备份

- **SQLite WAL 一致性备份**：数据库使用 WAL + `synchronous=FULL` + `foreign_keys=ON`。直接复制运行中的 `snowstor.sqlite` 可能得到不一致快照；必须使用 SQLite 一致快照（例如 `sqlite3 snowstor.sqlite ".backup '/backup/snowstor.sqlite'"` 或 `VACUUM INTO`），或先停止 `snow serve` / `snow watch` 再复制数据库及 `-wal`/`-shm` 文件。
- **Blob 备份**：`blobs/` 随 `data_root` 一起备份；数据库与 Blob 应尽量成对快照，避免恢复后出现悬空引用。
- **外部备份**：SnowStor 不内置备份调度；由外部工具（快照、rsync/Syncthing、离线备份介质等）按站点策略完成。
- **GC 宽限**：默认 `orphan_grace_secs` 与 `staging_grace_secs` 均为 7 天，保护刚入库或暂存中的文件。`snow gc` 仅删除 `blobs/` 中未被 `entities` / `entity_versions` 引用且 `mtime` 超出宽限期的孤儿文件；对 `staging/` 中超出 `staging_grace_secs` 的普通暂存文件也会清理，未超宽限期的暂存文件受保护（`--dry-run` 仅报告）。
- **健康检查**：通过 `GET /v1/health` 检查存储路径状态、schema 版本与向量后端。

---

## 8. 测试

对齐 `flake.nix` 的 `cargoTestFlags`（`--workspace --lib` 加 `--test blobstore_tests`、`--test sidecar_tests`、`--test webdav_tests`、`--test ingest_tests`、`--test cli_tests`），测试目标包括：

| 测试目标 | 覆盖范围 |
| --- | --- |
| `--workspace --lib` | 各 crate 单元测试（core 契约、配置、忽略规则、storage、sidecar 等） |
| `blobstore_tests` | `LocalFsBlobStore` / `MemBlobStore`、staging → 校验 → `chmod 444` → 原子 rename、去重、reflink/hardlink 回退、`syncfs`、GC |
| `sidecar_tests` | SQLite WAL / `synchronous=FULL` / `foreign_keys`、迁移、判环、版本、空目录、symlink、FTS5、向量回退 |
| `webdav_tests` | 只读 WebDAV / API：health `ok`/`degraded`/`500`、FTS5/vector 只读检索、`OPTIONS`、`PROPFIND` `Depth: 0/1`、`GET`/`HEAD`/`Range`（`206`/`416`）、全部写方法 `405` + `Allow`、路径防穿越与垃圾文件隐藏 |
| `ingest_tests` | dropzone 冷却期/提交成功后才删源/失败保留源、mirror `mirror_state` 且绝不改删源、忽略规则大小写、批量阈值单次 `syncfs` + 单事务、`snow watch` 轮询与 `Ctrl+C` 优雅退出 |
| `cli_tests` | 全部子命令（`migrate`、`tree`、`entity`、`ingest`、`watch`、`export`、`serve`、`gc`、`search`、`ai`）、配置优先级、GC 开关/宽限/孤儿清理、export reflink/symlink/空目录/防写入 `blobs/`、`serve` 启停 |

```bash
# 工作区全量测试（含本地回环集成测试）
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
- **`with_raw_connection` 测试入口**：`snowstor-sidecar` 保留 `SidecarDb::with_raw_connection` 测试辅助入口，供集成测试注入原始 SQLite 连接以验证失败路径（如强制 SQLite 提交失败不丢源文件、health 查询失败返回 `500`）；它不是生产公开契约，后续可评估收紧为仅测试可见。
- **未在本地实测真实 `sqlite-vec` `.so` 端到端**：当前测试覆盖未配置/无效 `sqlite_vec_path` 时的告警与确定性余弦回退；真实 `sqlite-vec` 可执行扩展的加载与 `vec0` 查询尚未在本仓库本地测试环境完成端到端实测。
- **`vec0` L2-vs-cosine 排序差异**：`sqlite-vec` `vec0` 索引默认按 L2 距离排序，而确定性回退与只读 API 的语义/评分基于余弦相似度；当使用真实扩展时，同一批向量的排序可能与余弦回退存在差异。
- **`export_to_path` 不防 root `bind mount`**：`snow export` 的导出守卫会拒绝写入 `data_root/blobs/`（含经 symlink 或 `--dest` 指向 `blobs/`），但它基于路径解析与规范化，不防御 root 级别的 `bind mount` 等挂载命名空间绕过。

---

## 10. 文档

- [`docs/SPEC.md`](docs/SPEC.md)：权威技术规格（数据模型、SQLite schema、BlobStore、入库、WebDAV、CLI、GC、安全、后置项与测试目标）。
- [`docs/README.md`](docs/README.md)：文档索引、版本兼容说明与已知后置项。
- 旧 v0.1 文档已移除；旧实现仅通过 Git 标签 `v0.1.0` 保留，且不做数据迁移。
