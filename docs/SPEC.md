# SnowStor 技术规格（当前架构）

> 状态：**当前冻结规格**。本文档是 SnowStor 极简重构后的权威技术规格，与旧 v0.1 规格不兼容。旧版实现仅通过 Git 标签 `v0.1.0` 保留；全新部署不读取、不迁移、不转换旧 v0.1 归档。

## 1. 范围与架构边界

SnowStor 是**纯本地入库引擎 + NVMe 单 SQLite + 纯只读 WebDAV**：

- 本地目录源由 `snow ingest` / `snow watch` 扫描入库；远程/跨站文件投递由 **Syncthing** 完成。
- 所有元数据、版本、关系、树视图、入库线索、镜像状态与 AI 语义存放在 NVMe 上的单个 SQLite 数据库。
- Blob 为不可变、内容寻址的本地文件，按哈希分片存放于 `data_root/blobs/`。
- 唯一网络服务是默认绑定 `127.0.0.1:8080` 的纯 HTTP 只读服务（WebDAV + 只读检索端点）。
- 不提供任何网络写入协议、HTTP 上传/查重/批量接口、远程 CLI 客户端、TLS/H3 监听或内置认证。
- 不做级联派生、不做拆分/重组、不做跨树反查缓存、不做后台清理任务、不做节点角色切换或离线暂存队列。
- 不支持 xattr、ACL、硬链接组；symlink 不跟随，仅保存链接目标并在导出时还原。

### 1.1 全新部署与旧归档

- 全新部署与旧 v0.1 归档**不兼容**，且**不做数据迁移**。
- 旧版仅通过 Git 标签 `v0.1.0` 保留与查阅。
- 部署必须从空数据目录开始；不要把旧归档目录直接指向新版本。

### 1.2 Crate 边界

| Crate | 职责 |
| --- | --- |
| `snowstor-core` | Blob 哈希与算法前缀、实体与 `meta_json` 模型、虚拟路径/树名校验、忽略规则、TOML/环境变量配置、错误类型。 |
| `snowstor-storage` | `BlobStore` 异步 4 原语、`LocalFsBlobStore`、测试用 `MemBlobStore`、Mark-and-Sweep GC。 |
| `snowstor-sidecar` | 单一权威 SQLite 的 schema 迁移、CRUD、关系判环、FTS5 与向量检索。 |
| `snowstor-api` | 纯只读 HTTP/WebDAV 路由、健康检查、只读 AI 检索端点。 |
| `snowstor-cli` | `snow` 二进制与全部本地运维命令。 |

---

## 2. 存储层：`BlobStore` 与 `LocalFsBlobStore`

### 2.1 `BlobStore` 4 原语

`BlobStore` trait 只暴露 4 个异步原语，不污染本地扩展方法：

| 原语 | 语义 |
| --- | --- |
| `put(hash, stream)` | 流式写入 Blob，校验内容哈希与 `hash` 一致；已存在时去重并丢弃临时文件。 |
| `get(hash)` | 返回 Blob 字节流。 |
| `exists(hash)` | 判断 Blob 是否已存在。 |
| `delete(hash)` | 删除 Blob（由 GC 调用）。 |

实现：

- `LocalFsBlobStore`：生产用本地文件系统实现。
- `MemBlobStore`：纯内存实现，仅供单元测试使用。
- 本期不实现任何对象存储后端。

### 2.2 Blob 哈希与落盘布局

- 哈希字符串格式：`<algorithm>-<64 位小写十六进制>`，支持 `sha256-` 与 `blake3-` 前缀解析与分片。
- 落盘路径：`data_root/blobs/{hex[0..2]}/{hex[2..4]}/{alg}-{hex}`。
- 流式哈希校验真实实现 `sha256`；对尚未引入依赖的流式 `blake3` 校验诚实返回 `UnsupportedAlgorithm`（不伪造通过）。
- `LocalFsBlobStore` 另提供不污染 4 原语 trait 的便捷本地方法：解析物理路径、同盘优先 `reflink`（`FICLONE` / `copy_file_range`）或 `hardlink` 入库/导出、批量 `syncfs`（Linux `libc::syncfs`，不可用时回退目录 `fsync`）。

### 2.3 写入、staging、chmod 444 与原子去重

1. 写入流先落到**同一文件系统**的 `data_root/staging/` 临时文件。
2. 流式校验实际字节哈希与目标哈希一致；不匹配则失败并清理临时文件。
3. 校验通过后对临时文件 `chmod 444`，再原子 `rename` 到目标分片路径。
4. 若目标 Blob 已存在，直接去重并丢弃临时文件，不覆盖既有只读 Blob。
5. 任何失败路径不得破坏既有 Blob，也不得留下可被误认作正式 Blob 的临时文件。

### 2.4 GC（Mark-and-Sweep）

活跃 Blob 集合定义为：

```text
SELECT DISTINCT blob_hash FROM entities WHERE blob_hash IS NOT NULL
UNION
SELECT DISTINCT blob_hash FROM entity_versions WHERE blob_hash IS NOT NULL
```

- **孤儿实体**：未出现在任何 `tree_entries` 且未出现在 `entity_relations` 中的 `entities` 行。
- **默认 GC 不删除孤儿实体**；只有显式 `snow gc --prune-orphans` 且孤儿超过宽限期（默认 7 天，可配置）时才删除孤儿实体。
- 随后按活跃 Blob 差集删除 `blobs/` 中 `mtime` 超出宽限期（默认 7 天，可配置）的孤儿文件；只扫描结构合法的分片路径，意外/畸形条目仅报告为 `skipped` 而不删除。
- 对 `staging/` 根下的普通暂存文件：`mtime` 未超 `[gc].staging_grace_secs`（默认 7 天，可配置）的受保护保留（`protected`），超出宽限期的删除；非普通文件/意外条目跳过不动。
- 宽限期内的孤儿 Blob 与暂存文件均列在 `protected` 中受保护。
- GC 只由显式 CLI 触发，没有后台 GC/清理任务；`[gc].enabled = false` 或 `--gc-enabled false` 时 `snow gc` 直接跳过并打印 `gc skipped: ...`。
- 支持 `--dry-run` 仅报告不删除。

---

## 3. 单一权威数据库：NVMe SQLite

SQLite 连接必须启用：

- `journal_mode = WAL`
- `synchronous = FULL`
- `foreign_keys = ON`

`nix develop .` 提供的 SQLite（3.54.1）内置 FTS5。

### 3.1 表与约束

#### `schema_migrations`

| 列 | 约束 |
| --- | --- |
| `version` | `PRIMARY KEY` |
| `applied_at` | 迁移应用时间 |

#### `blobs`

| 列 | 约束 |
| --- | --- |
| `hash` | `PRIMARY KEY`，`<algorithm>-<64 hex>` |
| `size` | 字节数 |
| `created_at` | 创建时间 |
| `verified_at` | 最近校验时间 |

#### `entities`

| 列 | 约束 |
| --- | --- |
| `id` | `PRIMARY KEY` |
| `kind` | `CHECK(kind IN ('file','group','symlink'))` |
| `blob_hash` | 可空，`REFERENCES blobs(hash)` |
| `meta_json` | JSON 元数据 |
| `created_at` | 创建时间 |
| `updated_at` | 更新时间 |

`meta_json` 只保留：

- `mtime`（RFC 3339 时间戳）
- 基础 Unix `mode`（`0o0000..=0o7777`）
- 可选 `uid` / `gid`
- 符号链接使用 `kind = 'symlink'`、`blob_hash = NULL`、`meta_json.symlink_target`；非 symlink 禁止携带 `symlink_target`。
- 不跟随 symlink；导出时按 `symlink_target` 还原 symlink。
- 拒绝 `xattr`、`acl`、`hardlink` 等未知/禁止字段；放弃硬链接组。

#### `entity_versions`

| 列 | 约束 |
| --- | --- |
| `entity_id` | 引用 `entities(id)` |
| `version` | 版本号 |
| `blob_hash` | 该版本 Blob 哈希 |
| `created_at` | 创建时间 |
| 主键 | `PRIMARY KEY(entity_id, version)` |

版本语义：每次 Blob 内容替换（`replace_entity_blob`）在**同一事务**内追加一个新的 `entity_versions` 行（每实体版本号单调递增）并更新 `entities`；仅更新元数据（`update_entity_meta`）不追加版本。历史版本记录保留，其 `blob_hash` 计入 GC 活跃集合。

#### `entity_relations`

| 列 | 约束 |
| --- | --- |
| `parent_id` | 引用 `entities(id)` |
| `child_id` | 引用 `entities(id)` |
| `rel_name` | 关系名 |
| 主键 | `PRIMARY KEY(parent_id, child_id)` |

**判环**：每次写入/更新关系前，在**同一事务**内使用 `WITH RECURSIVE` 检查新增 `parent_id -> child_id` 是否成环；成环直接拒绝并回滚。

#### `trees`

| 列 | 约束 |
| --- | --- |
| `id` | `PRIMARY KEY` |
| `name` | `UNIQUE`，`^[a-z0-9][a-z0-9._-]{0,63}$` |
| `mode` | `CHECK(mode IN ('ro')) DEFAULT 'ro'` |
| `created_at` | 创建时间 |

所有树均为只读；不预置可写树。

#### `tree_entries`

| 列 | 约束 |
| --- | --- |
| `tree_id` | 引用 `trees(id)` |
| `virtual_path` | 规范化 POSIX 相对路径（无前导/尾随 `/`、无空段、无 `.`/`..`、无 NUL、无反斜杠） |
| `entity_id` | 可空，引用 `entities(id)`；**`NULL` 表示空目录** |
| `updated_at` | 更新时间 |
| 主键 | `PRIMARY KEY(tree_id, virtual_path)` |

#### `ingest_clues`

| 列 | 约束 |
| --- | --- |
| `id` | `PRIMARY KEY` |
| `entity_id` | 引用 `entities(id)` |
| `source_host` | 来源主机标签（默认 `local`） |
| `orig_path` | 入库前原始相对/绝对路径线索 |
| `mtime` | 源文件 mtime |
| `ingested_at` | 入库时间 |

#### `mirror_state`

| 列 | 约束 |
| --- | --- |
| `source_id` | 源标识 |
| `rel_path` | 源内相对路径 |
| `size` | 文件大小 |
| `mtime` | 文件 mtime |
| `blob_hash` | 已入库 Blob 哈希 |
| `updated_at` | 更新时间 |
| 主键 | `PRIMARY KEY(source_id, rel_path)` |

#### `ai_semantics`

| 列 | 约束 |
| --- | --- |
| `entity_id` | `PRIMARY KEY`，引用 `entities(id)` |
| `description` | 语义描述文本 |
| `tags_json` | JSON 标签数组 |
| `status` | `CHECK(status IN ('pending','done','ignored'))` |
| `model` | 生成模型标识 |
| `updated_at` | 更新时间 |

配套 **FTS5 虚表**：对 `description` 与标签建立全文索引，由触发器在 `ai_semantics` 的 `INSERT` / `UPDATE` / `DELETE` 时自动同步。

#### `ai_semantics_embeddings`

| 列 | 约束 |
| --- | --- |
| `entity_id` | `PRIMARY KEY`，引用 `entities(id)` |
| `model` | 嵌入模型标识 |
| `dim` | 向量维度 |
| `embedding_f32` | `BLOB`（f32 小端数组） |
| `updated_at` | 更新时间 |

向量检索：

- 未配置 `sqlite-vec` 时使用**确定性余弦回退**（基于 `embedding_f32` 计算余弦相似度）。
- 可选通过 `rusqlite` 的 `load_extension` 加载 `[ai] sqlite_vec_path` 指定的 `sqlite-vec` `.so`，建立 `vec0` 虚表以加速检索；零新增外部 crate 依赖。

---

## 4. 本地目录入库：`snow ingest` / `snow watch`

通过 TOML 的 `[[sources]]` 配置多个本地目录源，每个源绑定一个目标只读树。

### 4.1 dropzone 模式（Syncthing `Send & Receive`）

1. 扫描源目录文件/符号链接（不跟随 symlink），跳过忽略规则命中的路径。
2. 仅当文件/符号链接的 `mtime` 静默超过冷却期（默认 `10s`，可配置 `cooldown_secs`，允许 0）后触发入库。
3. 流式计算 SHA-256 哈希。
4. 若 `blobs/` 已存在目标 Blob 则直接去重。
5. 否则在 `staging/` 创建同盘临时文件：优先尝试 `reflink`（`FICLONE` / `copy_file_range`），其次 `hardlink`（仅 dropzone 允许，因源文件随后会删除），均失败时退化为流式复制；校验哈希后 `chmod 444` 并原子 `rename` 到 `blobs/{ab}/{cd}/{alg}-{hex}`。
6. 整批执行一次 `syncfs` 刷盘。
7. 单事务写入 SQLite（Blob、实体、版本、树条目、`ingest_clues` 等）。
8. **确认 SQLite 提交成功后**才删除源投递箱文件/符号链接，并顺手清理空子目录。
9. 任何失败路径均不得丢失源文件（先落盘与提交，后删源）；dropzone 允许 hardlink 时源文件与 Blob 共享 inode，Blob 发布前失败会尽力恢复源权限，发布后源权限可能与只读 Blob 同为 `0444`，但源文件仍不会被删除。

### 4.2 mirror 模式（Syncthing `Receive Only`）

1. 维护 `mirror_state`，跳过 `(size, mtime)` 未变化的文件；目录/符号链接在树条目已存在且 `kind` 与元数据未变时同样跳过。
2. 对新增/变更文件，在 `staging/` 创建同盘临时文件并优先 `reflink`（`FICLONE` / `copy_file_range`）零拷贝，不支持时退化为流式复制（禁止 hardlink）；校验哈希后 `chmod 444` 并原子落入 `blobs/`。
3. 单事务更新 SQLite 与 `mirror_state`。
4. **绝不修改或删除源目录文件**：不 chmod 源文件、不 hardlink 源文件、不删除源文件。

### 4.3 强制忽略规则

任意路径段命中以下模式即跳过。**仅 `Thumbs.db` 使用 ASCII 大小写不敏感匹配**（如 `thumbs.db`、`THUMBS.DB`、`tHuMbS.Db` 也会跳过）；其余前缀与精确名均为**大小写敏感**匹配：

- 前缀 `.syncthing.`（如 `.syncthing.foo`）
- 前缀 `~syncthing~`（如 `~syncthing~file.tmp`）
- 前缀 `._`（如 `._resource`）
- 精确名 `.stfolder`
- 精确名 `.stignore`
- 精确名 `.stversions`
- 精确名 `.DS_Store`
- 精确名 `Thumbs.db`（ASCII 大小写不敏感）

被忽略的条目不会被入库，也不会被删除（dropzone 模式保持原样）；WebDAV 侧同样隐藏忽略名条目及其子树（见 5.2）。

### 4.4 批量提交

- 单次扫描按批次聚合，默认阈值：`batch_max_files = 500` 或 `batch_max_bytes = 128 MiB`（先到者触发）。
- 每个批次聚合执行**一次**文件系统 `syncfs` 与**一次** SQLite 事务提交。
- 源配置的 `batch_max_files` / `batch_max_bytes` 必须 `>= 1`。

### 4.5 `snow watch`

- 按 `[ingest].poll_interval_secs`（默认 `5s`，必须 `>= 1`）循环扫描并入库。
- 支持 `Ctrl+C` 优雅退出（完成当前批次/事务，不丢源文件）。

### 4.6 AZ2 与 Syncthing 分工

- AZ2 仅被动运行 Syncthing 作为同步节点，不运行 SnowStor ingest。
- 跨站离线暂存、重传与冲突处理完全交给 Syncthing。
- SnowStor 不维护 AZ2 暂存队列、不提供跨站入库同步命令、不切换节点角色。

---

## 5. 只读 HTTP 服务与 WebDAV

服务默认仅绑定 `127.0.0.1:8080` 纯 HTTP。无内置认证、TLS 或 H3/QUIC。

### 5.1 只读端点

| 端点 | 说明 |
| --- | --- |
| `GET /v1/health` | 健康状态、存储路径状态、SQLite schema 版本、`vec_backend`。 |
| `GET /v1/ai/search?q=...&limit=...` | 基于 FTS5 的只读语义/描述检索；`limit` 默认 `50`，钳制到 `1..=200`。 |
| `POST /v1/ai/search/vector` | 只读向量检索；请求体携带查询向量与可选 `limit`，`limit` 默认 `50`，钳制到 `1..=200`。 |

`GET /v1/health` 响应字段：

| 字段 | 含义 |
| --- | --- |
| `status` | 当 `data_root`、`blobs`、`staging` 全部存在且可读时为 `"ok"`，否则为 `"degraded"`；健康探测不创建缺失目录 |
| `storage` | 嵌套对象 `{data_root:{path,accessible}, blobs:{path,accessible}, staging:{path,accessible}}` |
| `schema_version` | SQLite 当前 schema 迁移版本 |
| `vec_backend` | 向量后端：`sqlite-vec` 或 `deterministic-cosine` |

当 `data_root` 尚未初始化时 `status` 为 `"degraded"`（HTTP 仍为 `200`）；数据库 schema 查询失败返回 `500`。所有错误响应统一为 `{"error":{"code":"...","message":"..."}}` JSON 体。

AI 检索响应字段：

- `GET /v1/ai/search`：返回 `{"limit":<生效值>,"results":[...]}`；每项包含 `entity_id`、`description`、`tags`（由 `tags_json` 解析，缺失/非法时为空数组）、`status`、`model`、`updated_at`。`limit` 默认 `50` 并钳制到 `1..=200`，非整数 `limit` 返回 `400`；缺少 `q` 或 `q` 为空返回空结果。
- `POST /v1/ai/search/vector`：请求体为 `{"vector":[f32...],"limit":<可选>}`；`vector` 必须非空且全部为有限值，否则返回 `400`；请求体上限 2 MiB。响应返回 `{"limit":<生效值>,"backend":"...","results":[...]}`，每项包含 `entity_id`、`description`、`tags`、`status`、`model`、`embedding_model`、`score`（余弦相似度），`limit` 默认 `50` 并钳制到 `1..=200`。

### 5.2 WebDAV 路由 `/{tree_name}/...`

100% 严格只读：

| 方法 | 要求 |
| --- | --- |
| `OPTIONS` | 返回 `200`，带 `Allow: GET, HEAD, PROPFIND, OPTIONS` 与 `DAV: 1`。 |
| `PROPFIND` | 必须携带 `Depth` 头且仅接受 `0` 或 `1`（缺失或非法值返回 `400`）；成功返回 `207 Multi-Status`、`Content-Type: application/xml; charset=utf-8` 的 RFC 4918 XML（`D:` 命名空间，XML 转义与 href 百分号编码）。支持隐式中间目录与 `entity_id = NULL` 空目录。 |
| `GET` | 读取 Blob；**必须支持 HTTP `Range`** 单段范围：`Accept-Ranges: bytes`，合法范围返回 `206 Partial Content` 与 `Content-Range`；不可满足、非法、空、多段范围或零长度文件带 Range 时返回 `416 Range Not Satisfiable` 与 `Content-Range: bytes */<size>`。 |
| `HEAD` | 返回与 `GET` 一致的状态码与元数据响应头，无响应体。 |
| `PUT` / `POST` / `MKCOL` / `DELETE` / `MOVE` / `COPY` / `LOCK` / `UNLOCK` / `PROPPATCH` / `PATCH` 等所有非读方法 | 统一返回 `405 Method Not Allowed`，带 `Allow: GET, HEAD, PROPFIND, OPTIONS` 与统一 JSON 错误体（错误码 `method_not_allowed`）；写方法在路径校验之前即被拒绝。 |

路径与数据规则：

- 严格防路径穿越：拒绝 `..`、`%2e%2e`、编码斜杠 `%2f`/`%2F`、编码反斜杠 `%5c`、NUL `%00`、空段 `//`、非法树名等（返回 `400` 或 `404`）；双重编码的斜杠保持为字面段并因查无条目返回 `404`。
- 跳过垃圾文件名及其子树：命中 4.3 忽略规则（大小写语义相同）的条目即使存在于数据库也不暴露，`GET`/`PROPFIND` 返回 `404`。
- 通过 `tree_entries` 解析 `virtual_path` 到 `entity_id` 与 `blob_hash`，再直接读取本地 `blobs/`；`entity_id = NULL` 表达空目录。
- `GET`/`HEAD` 仅对存在且 Blob 文件存在的 `file` 实体返回内容；目录、空目录、`group`、`symlink`、缺失 Blob、带尾随 `/` 的路径、不存在的树或条目均返回 `404`。
- 不提供任何写操作，不预置可写树；`trees.mode` 恒为 `ro`。
- symlink 不跟随；WebDAV 读取仅访问 Blob 内容或目录元数据。

---

## 6. Snow CLI

二进制名为 `snow`。全局参数可出现在任意子命令前后（`global = true`）：

- `--config <PATH>`：TOML 配置文件路径（显式路径优先于 `SNOWSTOR_CONFIG`）。
- `--data-root <PATH>`、`--sqlite-path <PATH>`、`--http-bind <ADDR>`、`--sqlite-vec-path <PATH>`。
- `--gc-enabled <BOOL>`（`true/1/yes/on` 或 `false/0/no/off`）、`--orphan-grace-secs <SECS>`、`--staging-grace-secs <SECS>`。

配置优先级为 `CLI > 环境变量 > TOML > 默认值`；配置模型不含凭据、密钥、认证或远程端点字段。

### 6.1 服务与迁移

| 命令 | 说明 |
| --- | --- |
| `snow serve` | 启动纯只读 HTTP/WebDAV 服务，监听 `[server].http_bind`（默认 `127.0.0.1:8080`）；启动后打印 `snow serve listening on http://<addr>`，绑定非回环地址时向 stderr 输出安全警告；收到 `Ctrl+C` 后优雅关闭。该命令只打开 SQLite，不创建 `blobs/` 或 `staging/`（缺失时 health 报 `degraded`）。 |
| `snow migrate` | 初始化/迁移权威 SQLite schema 到当前版本并打印 `schema_version: <n>`；若配置的 `sqlite_vec_path` 无效/加载失败则输出 warning 并回退到确定性余弦后端。 |

### 6.2 本地入库

| 命令 | 说明 |
| --- | --- |
| `snow ingest` | 单次扫描所有已配置 `[[sources]]` 并入库（dropzone / mirror），逐源打印计数（`files`、`symlinks`、`directories`、`batches`、`syncfs`、`transactions`、`skipped_cooldown`、`skipped_unchanged`、`skipped_unchanged_entries`、`skipped_ignored`）；未配置任何源时打印 `no sources configured`。 |
| `snow watch` | 按 `[ingest].poll_interval_secs`（默认 5s）循环执行入库；收到 `Ctrl+C` 后在当前批次提交完成后优雅退出，不丢源文件。 |

### 6.3 树与实体

| 命令 | 说明 |
| --- | --- |
| `snow tree create <name>` | 创建只读树（名称匹配 `^[a-z0-9][a-z0-9._-]{0,63}$`）。 |
| `snow tree list` | 列出全部树（name、mode、id、created_at）。 |
| `snow tree ls <name> [virtual-path]` | 列出指定树或子树前缀的条目；空目录条目由 `entity_id = NULL` 表达。 |
| `snow tree mount <tree> <virtual-path> [entity-id]` | 将实体挂载到指定树的虚拟路径；省略 `entity-id` 或传 `-` / `null` / `none` / `empty` / 空字符串时写入空目录条目（`entity_id = NULL`）。 |
| `snow tree rm-entry <tree> <virtual-path>` | 从树中移除一个条目（不删除实体或 Blob）；未找到时打印 `not found: ...`。 |
| `snow entity get <id>` | 查看实体详情（id、kind、blob_hash、meta_json、versions、时间戳）。 |
| `snow entity update <id> [--mode <octal>] [--mtime <rfc3339>] [--uid <n>] [--gid <n>] [--symlink-target <target>]` | 更新实体元数据并校验（`mode` 支持 `644` 或 `0o644`，上限 `0o7777`；`mtime` 必须为 RFC 3339；`--symlink-target` 仅允许 symlink 实体）。 |
| `snow entity replace <id> <source-file>` | 用新普通文件内容替换文件实体的 Blob，`syncfs` 后追加新版本并更新 `entity_versions`；源文件必须为普通文件（不跟随 symlink），且**绝不修改、chmod 或删除源文件**。 |
| `snow entity versions <id>` | 列出实体历史版本（version、blob_hash、created_at）。 |
| `snow entity link <parent-id> <child-id> [rel-name]` | 建立实体关系（`rel-name` 默认 `link`；同事务判环，成环拒绝）。 |
| `snow entity unlink <parent-id> <child-id>` | 移除实体关系。 |
| `snow entity relations <id>` | 查看实体相关的父子关系。 |

### 6.4 导出

```bash
snow export --tree <name> [--virtual-path <path>] --dest <dir>
```

- 导出整树或指定子树到 `--dest`；子树导出会剥离 `--virtual-path` 前缀，单个文件导出会把该文件以 basename 放入 `--dest` 目录；不存在的 `--virtual-path` 失败。
- 文件优先使用 `reflink` 零拷贝，不支持时退化流式复制；导出时恢复文件 `mode` 与 `mtime`。
- 还原 symlink（按 `meta_json.symlink_target` 创建，不跟随，支持悬空链接）与空目录（`tree_entries.entity_id IS NULL`）。
- 导出守卫在创建任何目标路径前逐条校验目标路径（含逐段解析 symlink），拒绝写入 `data_root/blobs/`（包括 `--dest` 位于或指向 `blobs/`、树条目路径落在 `blobs/`、或经目标目录内 symlink 进入 `blobs/`）；失败时不产生部分写入。
- 导出为只读操作，不修改源 Blob 或数据库。

### 6.5 GC

```bash
snow gc [--prune-orphans] [--grace-secs <n>] [--orphan-grace-secs <n>] [--dry-run]
```

| 参数 | 语义 |
| --- | --- |
| 无参数 | 仅清理超出宽限期的孤儿 Blob 文件；**不删除孤儿实体**。 |
| `--prune-orphans` | 同时删除超过孤儿宽限期的孤儿实体（未在 `tree_entries` 且未在 `entity_relations` 出现）。 |
| `--grace-secs <n>` | Blob 孤儿文件宽限期（秒）；默认取 `[gc].orphan_grace_secs`（7 天 = 604800）。 |
| `--orphan-grace-secs <n>` | 孤儿实体宽限期（秒）；默认取 `[gc].orphan_grace_secs`（7 天 = 604800）。 |
| `--dry-run` | 只计算并报告，不执行删除（孤儿实体仅报告 `eligible`，`pruned=0`）。 |

- 当 `[gc].enabled = false` 或全局 `--gc-enabled false` 时，`snow gc` 不执行任何删除，打印 `gc skipped: ...` 并成功退出。
- 对 `staging/` 根下普通暂存文件：未超 `[gc].staging_grace_secs`（默认 7 天，可经全局 `--staging-grace-secs` 覆盖）的受保护保留，超出的清理。
- 输出包含汇总行 `gc dry_run=... active_blobs=... deleted=... would_delete=... protected=... skipped=...`、逐项路径（`deleted:` / `would_delete:` / `protected:`；`skipped` 仅输出汇总计数）以及（启用 `--prune-orphans` 时）`orphans: total=... eligible=... pruned=...`。
- GC 仅显式触发，无后台任务。

### 6.6 搜索与 AI

| 命令 | 说明 |
| --- | --- |
| `snow search <query> [--limit <n>]` | FTS5 全文检索；`limit` 默认 `50`，钳制到 `1..=200`；输出 `limit:` 与命中实体行。 |
| `snow ai pending` | 列出 `ai_semantics.status = 'pending'` 的实体。 |
| `snow ai set <entity-id> [--description <text>] [--tags <csv-or-json>] [--tag <tag>]... [--status <pending|done|ignored>] [--model <model>]` | 写入/更新描述、标签、状态与模型；省略字段时保留已有记录值，`--tags` 支持逗号分隔或 JSON 字符串数组，`--tag` 可重复追加；触发器同步 FTS5。 |
| `snow ai clear <entity-id>` | 清除实体的 AI 语义记录。 |
| `snow ai embed [ENTITY_ID]... [--entity <id>]... [--all]` | 为指定实体（位置参数或 `--entity`）或默认的 `pending` 语义记录生成并写入 `ai_semantics_embeddings`（`f32` BLOB）；`--all` 处理全部语义记录；输出 `embedded_count:`。 |
| `snow ai vec-search <query> [--limit <n>]` | 向量检索；`limit` 默认 `50`，钳制到 `1..=200`；输出 `limit:`、`backend:`（`sqlite-vec` 或 `deterministic-cosine`）与结果行。 |

---

## 7. 配置模型

TOML 顶层结构：`[server]`、`[paths]`、`[gc]`、`[ingest]`、`[ai]` 与 `[[sources]]`。

### 7.1 字段与默认值

| 段 / 字段 | 默认值 | 约束 |
| --- | --- | --- |
| `[server].http_bind` | `"127.0.0.1:8080"` | 非空；默认仅回环纯 HTTP |
| `[paths].data_root` | `"./snowstor-data"` | 非空 |
| `[paths].sqlite_path` | `<data_root>/snowstor.sqlite` | 非空；显式配置时保留 |
| `[gc].enabled` | `true` | 布尔；关闭时 GC 不执行 |
| `[gc].orphan_grace_secs` | `604800`（7 天） | 秒 |
| `[gc].staging_grace_secs` | `604800`（7 天） | 秒 |
| `[ingest].poll_interval_secs` | `5` | `>= 1` |
| `[ai].sqlite_vec_path` | 未配置 | 可选本地 `.so` 路径；空值视为未配置 |
| `[[sources]].id` | 必填 | `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`，全局唯一 |
| `[[sources]].mode` | `"dropzone"` | `dropzone` 或 `mirror` |
| `[[sources]].tree` | 必填 | 合法树名 |
| `[[sources]].path` | 必填 | 非空本地目录 |
| `[[sources]].source_host` | `"local"` | 写入 `ingest_clues.source_host` |
| `[[sources]].cooldown_secs` | `10` | 秒，可为 `0` |
| `[[sources]].batch_max_files` | `500` | `>= 1` |
| `[[sources]].batch_max_bytes` | `134217728`（128 MiB） | `>= 1` |

### 7.2 环境变量与优先级

- 优先级：`CLI > 环境变量 > TOML > 默认值`。
- 环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_HTTP_BIND`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`、`SNOWSTOR_SQLITE_VEC_PATH`。
- `SNOWSTOR_CONFIG` 用于在未显式传入配置路径时选择 TOML 文件；显式配置路径优先。
- 配置模型**不包含任何凭据、令牌、密钥、认证或远程服务端点字段**。

---

## 8. 安全边界

- **仅本机回环**：默认监听 `127.0.0.1:8080` 纯 HTTP；无内置认证、无 TLS、无 H3/QUIC，不得直接暴露公网。
- **跨机访问**：必须通过外部反向代理（负责 TLS 终止、认证与访问控制）或 Tailscale 等私有网络接入。
- **配置无凭据**：配置/环境变量中不存在认证或密钥字段；不读取、不输出任何凭据文件或敏感环境变量。
- **`sqlite-vec` 扩展安全**：`sqlite-vec` 的 `.so` 是**本地可执行扩展**，配置后会被进程加载执行；仅使用来自可信来源并经过校验的文件，不加载不可信路径或可写目录中的二进制。
- **只读服务面**：WebDAV 与 AI/health 端点均为只读；所有写方法统一 `405`；路径严格防穿越；忽略规则命中的垃圾条目不会暴露。
- **导出防写入 Blob**：`snow export` 的导出守卫在创建任何目标路径前解析并校验全部目标路径，拒绝写入 `data_root/blobs/`（含 symlink 逃逸与 `--dest` 指向 `blobs/`）。该守卫基于路径/符号链接解析，**不防 root 级别 `bind mount` 等挂载命名空间绕过**（见第 11 节）。
- **GC 仅显式触发**：无后台 GC 或清理任务；默认不删孤儿实体，`--prune-orphans` 才按宽限期清理；`--dry-run` 可预演；`[gc].enabled = false` 时完全跳过。
- **SQLite WAL 备份**：WAL 模式下直接复制运行中的数据库文件可能不一致；必须使用 SQLite 一致快照（如 `.backup` / `VACUUM INTO`）或停服后连同 `-wal`/`-shm` 一起复制。
- **Blob 备份**：`blobs/` 随 `data_root` 一起备份；数据库与 Blob 应成对快照，恢复后避免悬空引用。
- **symlink 安全**：入库与导出均不跟随 symlink，只保存/还原链接目标，避免越界读取或写入；`snow entity replace` 要求源文件为普通文件且不修改源文件，mirror 模式绝不修改/删除/chmod/hardlink 源文件。

---

## 9. 运维与外部备份

- 服务与入库进程（`snow serve`、`snow watch`）可并行运行，但需注意 SQLite 写事务由单批提交；备份时遵循一致快照。
- 数据库与 `blobs/` 均应位于可靠存储上，并按站点策略由**外部工具**执行备份；SnowStor 不内置备份调度。
- 推荐备份流程：使用 SQLite 一致快照导出数据库 → 对 `data_root`（至少 `blobs/`）做文件系统快照或同步 → 校验 `GET /v1/health` 与 schema 版本。
- 升级/重建：从空数据目录开始部署当前版本；旧 v0.1 归档不做迁移，如需旧数据请使用 Git 标签 `v0.1.0` 对应实现。
- 远程同步/异地副本交给 Syncthing 或外部备份系统；SnowStor 自身不提供跨站写入或复制协议。

---

## 10. 测试目标与验收

### 10.1 Flake 测试配置

`flake.nix` 的 `cargoTestFlags` 精确包含以下目标：

```text
--workspace --lib
--test blobstore_tests
--test sidecar_tests
--test webdav_tests
--test ingest_tests
--test cli_tests
```

对应集成测试文件：

- `crates/snowstor-storage/tests/blobstore_tests.rs`
- `crates/snowstor-sidecar/tests/sidecar_tests.rs`
- `crates/snowstor-api/tests/webdav_tests.rs`
- `crates/snowstor-cli/tests/ingest_tests.rs`
- `crates/snowstor-cli/tests/cli_tests.rs`

工作区全量测试命令：

```bash
nix develop . -c cargo test --workspace
```

其他检查：

```bash
nix develop . -c cargo check --workspace
nix develop . -c cargo clippy --workspace --all-targets
```

### 10.2 必须覆盖的核心契约

- **核心契约**：Blob 哈希解析与分片、路径/树名校验、`meta_json` 校验（拒绝 xattr/ACL/hardlink，symlink 规则）、忽略规则（`Thumbs.db` ASCII 大小写不敏感，其余大小写敏感）、配置加载/覆盖/校验。
- **Storage / GC**：`BlobStore` 4 原语、`LocalFsBlobStore` staging → 校验 → `chmod 444` → 原子 rename、已存在去重、`MemBlobStore`、reflink/hardlink 回退、`syncfs`、Mark-and-Sweep 活跃集合、孤儿实体默认保留与 `--prune-orphans`、宽限期、staging 保护/清理、`--dry-run`。
- **SQLite Sidecar**：WAL、`synchronous=FULL`、`foreign_keys=ON`、schema 迁移、`WITH RECURSIVE` 判环、空目录 `NULL` 行、symlink 不跟随、实体版本语义、FTS5 触发器同步、向量存储与确定性余弦回退（以及可选 `sqlite-vec`）。
- **Ingest**：dropzone 冷却期/提交成功后才删源/失败保留源、mirror 不修改源与 `mirror_state` 跳过未变文件、忽略规则、批次 500 / 128 MiB 聚合单次 syncfs 与单事务、`snow watch` 轮询与优雅退出。
- **Export**：整树/子树/单文件导出、reflink 优先与复制回退、文件 `mode`/`mtime` 恢复、symlink 与空目录还原、拒绝写入 `blobs/`（含 symlink 逃逸与 `--dest` 指向 `blobs/`）且失败不产生部分写入。
- **WebDAV / API**：纯只读、`OPTIONS`（`Allow` + `DAV: 1`）、`PROPFIND` `Depth: 0/1` 的 `207` XML、`GET`/`HEAD` 与单段 `Range`（`206` / `Accept-Ranges: bytes` / `Content-Range` / `416`）、所有写方法 `405` 与 `Allow` 头、路径防穿越、忽略垃圾隐藏、`/v1/health` 的 `ok`/`degraded`/`500`、AI 检索 `limit` 默认 `50` 钳制 `1..=200` 与向量请求校验。
- **CLI**：`migrate`、`tree`、`entity`、`ingest`、`watch`、`export`、`serve`、`gc`、`search`、`ai` 子命令行为与参数、配置优先级、`serve` 启停与 health。

### 10.3 运行注意

- 使用 `nix develop . -c cargo ...`；不要使用 `nix develop path:.`（会把 `target/` 复制进 Nix store）。
- 不要使用 `--target-dir /tmp/...` 或 `CARGO_TARGET_DIR=` 前缀。

---

## 11. 已知非阻断后置项

以下为当前版本已明确记录、**不阻断验收**的后置项与已知边界（`README.md` 与 `docs/README.md` 同步记录）：

1. **与旧 v0.1 归档不兼容**：本架构不做数据迁移，不读取、迁移或转换旧 v0.1 归档；旧实现与旧文档仅通过 Git 标签 **`v0.1.0`** 保留。
2. **`with_raw_connection` 测试入口**：`snowstor-sidecar` 的 `SidecarDb::with_raw_connection` 保留为测试辅助入口，供集成测试注入原始 SQLite 连接（如强制提交失败验证源文件保留、health 查询失败返回 `500`）；不属于生产公开契约，后续可评估收紧可见性。
3. **未在本地实测真实 `sqlite-vec` `.so` 端到端**：自动化测试覆盖未配置/无效 `sqlite_vec_path` 的告警与确定性余弦回退；真实 `sqlite-vec` 可执行扩展的加载与 `vec0` 查询未在当前本地测试环境完成端到端实测。
4. **`vec0` L2-vs-cosine 排序差异**：`sqlite-vec` `vec0` 索引默认使用 L2 距离排序，而确定性余弦回退与只读 API 的评分语义为余弦相似度；使用真实扩展时同一组向量的排序可能与余弦回退存在差异。
5. **`export_to_path` 不防 root `bind mount`**：`snow export` 的导出守卫基于路径解析/规范化拒绝写入 `blobs/`，不防御 root 级别的 `bind mount` 等挂载命名空间绕过。
