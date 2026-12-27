# SnowStor 技术规格（当前架构）

> 状态：**当前冻结规格**。本文档是 SnowStor 极简重构后的权威技术规格，与旧 v0.1 规格不兼容。旧版实现仅通过 Git 标签 `v0.1.0` 保留；全新部署不读取、不迁移、不转换旧 v0.1 归档。

## 1. 范围与架构边界

SnowStor 是**纯本地入库引擎/守护进程 + NVMe 单 SQLite + 本地增量硬链接投影的只读视图**：

- 本地目录源由 `snow ingest` / `snow watch` 扫描入库；远程/跨站文件投递由 **Syncthing** 完成。
- 所有元数据、版本、关系、树视图、入库线索、镜像状态与 AI 语义存放在 NVMe 上的单个 SQLite 数据库（`paths.sqlite_path`，示例 `/nvme/snowstor/catalog.sqlite`；未配置时默认 `<data_root>/snowstor.sqlite`）。
- Blob 为不可变、内容寻址的本地文件，按哈希分片存放于 `data_root/blobs/`。
- 只读目录视图由 `snow materialize` 增量硬链接投影到 `data_root/views/{tree_name}/`，与 `blobs/`、`staging/` 同盘。
- **SnowStor 自身不提供任何网络监听、HTTP API、WebDAV 服务或远程 CLI 客户端**；如需只读暴露 `views/{tree_name}/`，由外部组件（Caddy / dufs / rclone 等）负责，鉴权、TLS 与访问控制由外部组件承担。
- 不做级联派生、不做拆分/重组、不做跨树反查缓存、不做后台清理任务、不做节点角色切换或离线暂存队列。
- 不支持 xattr、ACL、硬链接组；symlink 不跟随，仅保存链接目标并在导出与投影时还原。

### 1.1 全新部署与旧归档

- 全新部署与旧 v0.1 归档**不兼容**，且**不做数据迁移**。
- 旧版仅通过 Git 标签 `v0.1.0` 保留与查阅。
- 部署必须从空数据目录开始；不要把旧归档目录直接指向新版本。

### 1.2 Crate 边界

| Crate | 职责 |
| --- | --- |
| `snowstor-core` | Blob 哈希与算法前缀、实体与 `meta_json` 模型、虚拟路径/树名校验、忽略规则、TOML/环境变量配置、错误类型。 |
| `snowstor-storage` | `BlobStore` 异步 4 原语、`LocalFsBlobStore`、测试用 `MemBlobStore`、Mark-and-Sweep GC。 |
| `snowstor-db` | 单一权威 SQLite 的 schema 迁移、CRUD、关系判环、FTS5 与向量检索。 |
| `snowstor-cli` | `snow` 二进制与全部本地运维命令（含 `materialize` 投影）。 |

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
- `LocalFsBlobStore` 另提供不污染 4 原语 trait 的便捷本地方法：解析物理路径、同盘优先 `reflink`（`FICLONE` / `copy_file_range`）或流式复制入库/导出、批量 `syncfs`（Linux `libc::syncfs`，不可用时回退目录 `fsync`）。
- **入库永不 hardlink 源文件**：dropzone 与 mirror 均使用 `reflink_or_copy`（`dropzone_auto` 与其严格等价），staging 始终是独立副本；hardlink 仅由 `materialize` 用于把只读 Blob 投影到 `views/`。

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
- **删除 Blob 前先投影**：`snow gc` 在删除任何 Blob 或清理孤儿实体之前调用 `materialize_all` 投影全部树并清理已删除树的视图；投影失败则中止 GC，不删除任何 Blob 或孤儿实体。
- 随后按活跃 Blob 差集删除 `blobs/` 中 `mtime` 超出宽限期（默认 7 天，可配置）的孤儿文件；只扫描结构合法的分片路径，意外/畸形条目仅报告为 `skipped` 而不删除。
- 对 `staging/` 根下的普通暂存文件：`mtime` 未超 `[gc].staging_grace_secs`（默认 7 天，可配置）的受保护保留（`protected`），超出宽限期的删除；非普通文件/意外条目跳过不动。
- 宽限期内的孤儿 Blob 与暂存文件均列在 `protected` 中受保护。
- GC 只由显式 CLI 触发，没有后台 GC/清理任务；`[gc].enabled = false` 或 `--gc-enabled false` 时 `snow gc` 直接跳过并打印 `gc skipped: ...`。
- 支持 `--dry-run` 仅报告不删除（前置投影同样以 dry-run 方式只统计不写入）。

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
- 不跟随 symlink；导出与投影时按 `symlink_target` 还原 symlink。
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
| `id` | `INTEGER PRIMARY KEY AUTOINCREMENT` |
| `name` | `UNIQUE`，`^[a-z0-9][a-z0-9._-]{0,63}$` |
| `created_at` | 创建时间 |

所有树均为只读语义，**没有 `mode` 列**；不预置可写树，也不存在 `trees.mode` 字段。

#### `tree_entries`

| 列 | 约束 |
| --- | --- |
| `tree_id` | `INTEGER`，引用 `trees(id)` |
| `virtual_path` | 规范化 POSIX 相对路径（无前导/尾随 `/`、无空段、无 `.`/`..`、无 NUL、无反斜杠） |
| `entity_id` | 可空，引用 `entities(id)`；**`NULL` 表示空目录** |
| `updated_at` | 更新时间 |
| 主键 | `PRIMARY KEY(tree_id, virtual_path)` |

对应记录类型：

- `TreeRecord { id: i64, name: String, created_at: DateTime<Utc> }`（无 `mode`）。
- `TreeEntryRecord { tree_id: i64, virtual_path: String, entity_id: Option<String>, updated_at: DateTime<Utc> }`（无 `mode`）。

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
| `dim` | 向量维度（`> 0`） |
| `embedding_f32` | `BLOB`（f32 小端数组，长度 = `dim * 4`） |
| `updated_at` | 更新时间 |

外部向量与检索语义：

- SnowStor **不生成嵌入**；调用方通过 `snow ai set-vec` 导入外部计算的向量。
- 导入与查询向量均先校验并做 **L2 归一化**后存储/检索；拒绝空向量、零范数向量以及包含 `NaN` / `Inf` 的非有限值。
- 未配置 `sqlite-vec` 时使用**精确余弦回退**（`exact-cosine`，基于 `embedding_f32` 计算余弦相似度）。
- 可选通过 `rusqlite` 的 `load_extension` 加载 `[ai] sqlite_vec_path` 指定的 `sqlite-vec` `.so`，建立 `vec0` 虚表（固定维度 128）以加速检索；零新增外部 crate 依赖。非 128 维向量仍走精确余弦。
- `vec0` 路径使用归一化向量、tie-aware 候选窗口扩展与确定性 `entity_id` 排序，使 `sqlite-vec` 结果与精确余弦在 Top-K 边界上保持一致；扩展无效或加载失败时输出告警并回退到 `exact-cosine`。

---

## 4. 本地目录入库：`snow ingest` / `snow watch`

通过 TOML 的 `[[sources]]` 配置多个本地目录源，每个源绑定一个目标只读树。

### 4.1 dropzone 模式（Syncthing `Send & Receive`）

1. 扫描源目录文件/符号链接（不跟随 symlink），跳过忽略规则命中的路径。
2. 仅当文件/符号链接的 `mtime` 静默超过冷却期（默认 `10s`，可配置 `cooldown_secs`，允许 0）后触发入库。
3. 流式计算 SHA-256 哈希。
4. 若 `blobs/` 已存在目标 Blob 则直接去重。
5. 否则在 `staging/` 创建同盘临时文件：优先尝试 `reflink`（`FICLONE` / `copy_file_range`），均失败时退化为流式复制；**永不 hardlink 源文件**（`dropzone_auto` 等价于 `reflink_or_copy`），源文件内容与权限不被修改。校验哈希后 `chmod 444` 并原子 `rename` 到 `blobs/{ab}/{cd}/{alg}-{hex}`。
6. 整批执行一次 `syncfs` 刷盘。
7. 单事务写入 SQLite（Blob、实体、版本、树条目、`ingest_clues` 等）。
8. **确认 SQLite 提交成功后**先调用 `materialize_tree` 增量投影目标树；投影失败时返回错误，且**不删除任何源文件**（保留供下轮扫描重试）。
9. 投影成功后，在隔离的源 inode 上复核 `(dev, ino, size, mtime)` 指纹；仅当指纹未变才删除源投递箱文件/符号链接，指纹变化则告警并保留，随后顺手清理空子目录。
10. 任何失败路径均不得丢失源文件（先落盘与提交、再投影、最后复核删源）；由于永不 hardlink 源文件，不存在源文件权限被 Blob `0444` 影响的问题。

### 4.2 mirror 模式（Syncthing `Receive Only`）

1. 维护 `mirror_state`，跳过 `(size, mtime)` 未变化的文件；目录/符号链接在树条目已存在且 `kind` 与元数据未变时同样跳过。
2. 对新增/变更文件，在 `staging/` 创建同盘临时文件并优先 `reflink`（`FICLONE` / `copy_file_range`）零拷贝，不支持时退化为流式复制（禁止 hardlink）；校验哈希后 `chmod 444` 并原子落入 `blobs/`。
3. 单事务更新 SQLite 与 `mirror_state`，提交后增量投影目标树；每轮扫描末尾还会再次投影该树，以重试上一轮可能失败的投影。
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

被忽略的条目不会被入库，也不会被删除（dropzone 模式保持原样）；它们不会生成树条目，因此也不会出现在投影视图或导出结果中。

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

## 5. 本地物化只读视图：`snow materialize`

`snow materialize` 将 SQLite 树增量投影到 `<data_root>/views/{tree_name}/`，供外部 Caddy/dufs/rclone 以只读方式暴露。

### 5.1 投影规则

- `file` 实体：以硬链接指向 `blobs/` 中对应只读 Blob（同 `(dev, ino)`）。
- `group` 实体、显式空目录（`tree_entries.entity_id IS NULL`）以及由子条目推导出的隐式父目录：创建为真实目录。
- `symlink` 实体：按 `meta_json.symlink_target` 创建 symlink（支持悬空链接），**绝不跟随或穿透 symlink 读写**。
- 树条目虚拟路径必须先通过 `validate_virtual_path`；条目引用的实体必须存在，`file` 必须有 `blob_hash`，`symlink` 必须有非空 `symlink_target`。
- 输出布局固定为 `views/{tree_name}/<virtual_path>`；`--tree <name>` 仅投影该树且要求树存在（否则报 `tree not found: ...`）。

### 5.2 同盘约束与 `EXDEV` fail-closed

- `blobs/`、`staging/` 与 `views/` 必须位于同一文件系统。
- `ensure_views_root` 在**投影时**校验 `blobs/` 与 `views/` 的 `st_dev` 相同（`views/` 不存在时校验 `data_root` 与 `blobs/` 同盘后再创建）；不一致直接 fail-closed 报错。
- 硬链接返回 `EXDEV` 时映射为显式同盘错误并 fail-closed，**绝不退化为复制**。
- 注意：该 `st_dev` 校验发生在 `materialize`/`ensure_views_root` 投影时，而不是所有 CLI 命令启动时。

### 5.3 增量 Diff、原子替换与统计

- 扫描当前磁盘视图（基于 `views/` 根目录描述符，逐段 `O_DIRECTORY|O_NOFOLLOW`）并与期望集合比较：
  - 文件条目若磁盘上已是同一 `(dev, ino)` 的硬链接则记为 `unchanged`，不做 unlink/relink churn。
  - 新增或变更的文件先在同目录创建临时硬链接并校验 `(dev, ino)`，再原子 `renameat` 覆盖目标；临时名冲突重试，失败清理临时项。
  - symlink 目标一致则 `unchanged`；新增或改目标先在同目录创建临时 symlink 再原子 `renameat`。
  - 期望目录若已存在为真实目录则 `unchanged`；否则创建或安全替换。
  - 期望集合之外的磁盘条目：文件/symlink 记为 `unlinked` 并删除；目录自底向上记为 `dirs_removed` 并移除。
- `materialize --tree <name>` 只处理该树；不带 `--tree` 时投影 `list_trees()` 的全部树，并清理 `views/` 中树名合法但已不存在于 SQLite 的树目录（含其中残留条目与目录）。
- `MaterializeReport` 统计字段：`linked`、`unchanged`、`unlinked`、`dirs_created`、`dirs_removed`、`symlinks_updated`。
- CLI 输出：`materialize dry_run=<bool> linked=<n> unchanged=<n> unlinked=<n> dirs_created=<n> dirs_removed=<n> symlinks_updated=<n>`。

### 5.4 类型替换与冲突 fail-closed

- **普通文件/其他非目录 -> 目录**：若磁盘父路径为 `file` 或 `other`，但期望树计划该路径为目录，预检允许进入后续 `ensure_directory_at` 流程，通过 dirfd 上的 `unlinkat`（不跟随 symlink）+ `mkdirat` 安全替换为目录，再投影其子条目；`--dry-run` 统计正确且零写入，实际投影成功，再次运行幂等（`unchanged`）。
- **symlink 父路径**：若任何期望路径的父路径在磁盘上是 symlink，预检一律 fail-closed，绝不跟随或替换。
- **非空目录冲突**：期望为文件或 symlink 但磁盘上是**非空目录**时 fail-closed（不删除目录内容，保留其中 sentinel 文件）；空目录可被安全替换。`apply_file_at` / `apply_symlink_at` 直接调用时同样对非空目录 fail-closed（`ENOTEMPTY` / `EEXIST` / `EISDIR` 映射为明确错误）。
- **symlink 叶替换**：磁盘上的 symlink 可被替换为文件/symlink，替换只操作链接本身，不触碰其指向目标。

### 5.5 安全边界：防穿越、不跟随 symlink 与 dirfd 安全清理

- 所有路径基于 `views/` 与树根目录的已打开目录描述符（dirfd）操作：`openat` 使用 `O_DIRECTORY|O_NOFOLLOW`，检查使用 `fstatat(AT_SYMLINK_NOFOLLOW)` / `readlinkat`，创建/替换/删除使用 `mkdirat` / `renameat` / `symlinkat` / `hardlinkat` / `unlinkat`。
- 防路径穿越：期望路径经 `validate_virtual_path` 校验；磁盘残留条目的清理只允许普通组件，拒绝空段、`.`、`..` 与 NUL；所有目标路径再经 `ensure_within_tree` 校验不越出树根。
- 打开 Blob 时逐段 `openat(O_DIRECTORY|O_NOFOLLOW)` 且 `O_NOFOLLOW` 打开文件、校验为普通文件；Blob 父路径或叶为 symlink 时 fail-closed。
- 扫描到删除全程防 TOCTOU：删除前以 dirfd 重新 `fstatat` 确认类型；stale 目录清理与已删除树清理均递归使用锚定目录描述符，遇到 symlink 或类型变化 fail-closed，绝不越出 `views/` 删除外部文件。
- `views/` 根或树根为 symlink/非目录时拒绝投影与清理；`cleanup_deleted_trees` 对 `views/` 下树名合法的已删除树目录递归清理，对 symlink 树目录仅 unlink 链接本身不跟随，对非目录意外条目仅告警保留。

### 5.6 `--dry-run`

- `--dry-run` 执行完整预检、Blob 校验与增量 Diff 统计，但不创建 `views/`、不创建/替换/删除任何文件或目录。
- 对普通文件转目录等类型替换，`--dry-run` 报告与实际执行一致的统计（如 `dirs_created=1`），且不改动磁盘文件。

### 5.7 与 `ingest` / `watch` / `gc` 的联动与失败语义

- **ingest**：每个批次 SQLite 事务提交后、删除 dropzone 源文件前调用 `materialize_tree` 投影该源对应树；投影失败时批次返回错误，dropzone 源文件不删除（保留供下轮重试），mirror 源文件本就永不删除。
- **watch**：每轮重复 ingest 流程；mirror 源在每轮末尾（未提前停止时）再次投影其树，使上一轮失败或跳过未变条目的投影得以重试。
- **gc**：`snow gc` 在删除任何 Blob 或清理孤儿实体之前调用 `materialize_all` 投影全部树并清理已删除树视图；投影失败则中止 GC，不删除任何 Blob 或孤儿实体。`--dry-run` 时前置投影也以 dry-run 执行，不写磁盘。

---

## 6. Snow CLI

二进制名为 `snow`。全局参数可出现在任意子命令前后（`global = true`）：

- `--config <PATH>`：TOML 配置文件路径（显式路径优先于 `SNOWSTOR_CONFIG`）。
- `--data-root <PATH>`、`--sqlite-path <PATH>`、`--sqlite-vec-path <PATH>`。
- `--gc-enabled <BOOL>`（`true/1/yes/on` 或 `false/0/no/off`）、`--orphan-grace-secs <SECS>`、`--staging-grace-secs <SECS>`。

配置优先级为 `CLI > 环境变量 > TOML > 默认值`；配置模型不含凭据、密钥、认证或远程端点字段。已移除 `serve` 子命令与 `--http-bind` 参数。

### 6.1 迁移与投影

| 命令 | 说明 |
| --- | --- |
| `snow migrate` | 初始化/迁移权威 SQLite schema 到当前版本并打印 `schema_version: <n>`；若配置的 `sqlite_vec_path` 无效/加载失败则输出 warning 并回退到精确余弦后端。 |
| `snow materialize [--tree <NAME>] [--dry-run]` | 增量硬链接投影树到 `<data_root>/views/{tree_name}/`。省略 `--tree` 时投影全部树并清理已删除树的视图目录；`--dry-run` 仅统计不写文件。输出 `materialize dry_run=... linked=... unchanged=... unlinked=... dirs_created=... dirs_removed=... symlinks_updated=...`。 |

### 6.2 本地入库

| 命令 | 说明 |
| --- | --- |
| `snow ingest` | 单次扫描所有已配置 `[[sources]]` 并入库（dropzone / mirror），逐源打印计数（`files`、`symlinks`、`directories`、`batches`、`syncfs`、`transactions`、`skipped_cooldown`、`skipped_unchanged`、`skipped_unchanged_entries`、`skipped_ignored`）；未配置任何源时打印 `no sources configured`。每批提交后自动增量投影对应树。 |
| `snow watch` | 按 `[ingest].poll_interval_secs`（默认 5s）循环执行入库；收到 `Ctrl+C` 后在当前批次提交完成后优雅退出，不丢源文件。 |

### 6.3 树与实体

| 命令 | 说明 |
| --- | --- |
| `snow tree create <name>` | 创建只读树（名称匹配 `^[a-z0-9][a-z0-9._-]{0,63}$`）。 |
| `snow tree list` | 列出全部树（name、id、created_at；无 `mode` 列）。 |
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
| 无参数 | 先 `materialize_all` 投影全部树并清理已删除树视图，再清理超出宽限期的孤儿 Blob 文件；**不删除孤儿实体**。 |
| `--prune-orphans` | 同时删除超过孤儿宽限期的孤儿实体（未在 `tree_entries` 且未在 `entity_relations` 出现）。 |
| `--grace-secs <n>` | Blob 孤儿文件宽限期（秒）；默认取 `[gc].orphan_grace_secs`（7 天 = 604800）。 |
| `--orphan-grace-secs <n>` | 孤儿实体宽限期（秒）；默认取 `[gc].orphan_grace_secs`（7 天 = 604800）。 |
| `--dry-run` | 只计算并报告，不执行删除（孤儿实体仅报告 `eligible`，`pruned=0`；前置投影也不写文件）。 |

- 当 `[gc].enabled = false` 或全局 `--gc-enabled false` 时，`snow gc` 不执行任何删除，打印 `gc skipped: ...` 并成功退出。
- 前置 `materialize_all` 失败时中止 GC，不删除任何 Blob 或孤儿实体。
- 对 `staging/` 根下普通暂存文件：未超 `[gc].staging_grace_secs`（默认 7 天，可经全局 `--staging-grace-secs` 覆盖）的受保护保留，超出的清理。
- 输出先打印 `materialize ...` 汇总，再包含 `gc dry_run=... active_blobs=... deleted=... would_delete=... protected=... skipped=...`、逐项路径（`deleted:` / `would_delete:` / `protected:`；`skipped` 仅输出汇总计数）以及（启用 `--prune-orphans` 时）`orphans: total=... eligible=... pruned=...`。
- GC 仅显式触发，无后台任务。

### 6.6 搜索与 AI

| 命令 | 说明 |
| --- | --- |
| `snow search <query> [--limit <n>]` | FTS5 全文检索；`limit` 默认 `50`，钳制到 `1..=200`；输出 `limit:` 与命中实体行。 |
| `snow ai pending` | 列出 `ai_semantics.status = 'pending'` 的实体。 |
| `snow ai set <entity-id> [--description <text>] [--tags <csv-or-json>] [--tag <tag>]... [--status <pending\|done\|ignored>] [--model <model>]` | 写入/更新描述、标签、状态与模型；省略字段时保留已有记录值，`--tags` 支持逗号分隔或 JSON 字符串数组，`--tag` 可重复追加；触发器同步 FTS5。 |
| `snow ai clear <entity-id>` | 清除实体的 AI 语义记录。 |
| `snow ai set-vec --entity <ENTITY_ID> --model <MODEL> (--vec <JSON> \| --file <PATH>)` | 导入外部计算的嵌入向量并写入 `ai_semantics_embeddings`；向量必须非空、全为有限值且 L2 范数非零，否则拒绝；存储前做 L2 归一化；输出 `set-vec <entity>: model=<model> dim=<dim>`。 |
| `snow ai vec-search (--vec <JSON> \| --file <PATH>) [--limit <n>]` | 用外部查询向量检索；查询向量同样校验并 L2 归一化；`limit` 默认 `50`，钳制到 `1..=200`；输出 `limit:`、`backend:`（`sqlite-vec` 或 `exact-cosine`）与结果行。 |

> 已移除 `snow ai embed`：SnowStor 不内置嵌入模型生成，向量一律由外部计算后经 `set-vec` 导入。

---

## 7. 配置模型

TOML 顶层结构：`[paths]`、`[gc]`、`[ingest]`、`[ai]` 与 `[[sources]]`（无 `[server]` 段）。

### 7.1 字段与默认值

| 段 / 字段 | 默认值 | 约束 |
| --- | --- | --- |
| `[paths].data_root` | `"./snowstor-data"` | 非空 |
| `[paths].sqlite_path` | `<data_root>/snowstor.sqlite` | 非空；显式配置时保留（示例 `/nvme/snowstor/catalog.sqlite`） |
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
- 环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`、`SNOWSTOR_SQLITE_VEC_PATH`。
- 已移除 `SNOWSTOR_HTTP_BIND`：不再存在网络监听配置。
- `SNOWSTOR_CONFIG` 用于在未显式传入配置路径时选择 TOML 文件；显式配置路径优先。
- 配置模型**不包含任何凭据、令牌、密钥、认证或远程服务端点字段**。

---

## 8. 安全边界

- **无网络监听**：SnowStor 是纯本地 CLI/守护进程，不提供 HTTP API、WebDAV 或任何网络服务；不得将 SnowStor 视为网络服务。
- **外部只读暴露**：`views/{tree_name}/` 的只读暴露由外部组件（Caddy / dufs / rclone 等）负责，鉴权、TLS 与访问控制必须由该外部组件实现；不要无保护地直接暴露 `views/`。
- **配置无凭据**：配置/环境变量中不存在认证或密钥字段；不读取、不输出任何凭据文件或敏感环境变量。
- **`sqlite-vec` 扩展安全**：`sqlite-vec` 的 `.so` 是**本地可执行扩展**，配置后会被进程加载执行；仅使用来自可信来源并经过校验的文件，不加载不可信路径或可写目录中的二进制。
- **只读投影与视图**：投影只创建只读 Blob 硬链接、真实目录与 symlink，不修改 Blob 内容；所有路径防穿越，不跟随 symlink，`views/` 与 `blobs/` 同盘（投影时校验 `st_dev`），symlink 父路径、非空目录冲突与 `EXDEV` 一律 fail-closed。
- **导出防写入 Blob**：`snow export` 的导出守卫在创建任何目标路径前解析并校验全部目标路径，拒绝写入 `data_root/blobs/`（含 symlink 逃逸与 `--dest` 指向 `blobs/`）。该守卫基于路径/符号链接解析，**不防 root 级别 `bind mount` 等挂载命名空间绕过**（见第 11 节）。
- **GC 仅显式触发**：无后台 GC 或清理任务；默认不删孤儿实体，`--prune-orphans` 才按宽限期清理；`--dry-run` 可预演；`[gc].enabled = false` 时完全跳过；删 Blob 前先全树投影，失败即中止。
- **SQLite WAL 备份**：WAL 模式下直接复制运行中的数据库文件可能不一致；必须使用 SQLite 一致快照（如 `.backup` / `VACUUM INTO`）或停服后连同 `-wal`/`-shm` 一起复制。
- **Blob 备份**：`blobs/` 随 `data_root` 一起备份；数据库与 Blob 应成对快照，恢复后避免悬空引用。`views/` 为可重建派生视图。
- **symlink 安全**：入库、导出与投影均不跟随 symlink，只保存/还原链接目标，避免越界读取或写入；`snow entity replace` 要求源文件为普通文件且不修改源文件，dropzone/mirror 均绝不 hardlink、chmod 或删除 mirror 源文件。

---

## 9. 运维与外部备份

- 入库/投影进程（`snow watch`、`snow ingest`、`snow materialize`）可并行运行，但需注意 SQLite 写事务由单批提交；备份时遵循一致快照。
- 数据库与 `blobs/` 均应位于可靠存储上，并按站点策略由**外部工具**执行备份；SnowStor 不内置备份调度。
- 推荐备份流程：使用 SQLite 一致快照导出数据库 → 对 `data_root`（至少 `blobs/`）做文件系统快照或同步 → 恢复后运行 `snow materialize` 重建 `views/`，并用 `snow migrate` 输出的 `schema_version` 校验数据库可打开。
- `views/` 是 SQLite + `blobs/` 的派生物，可随时删除后用 `snow materialize` 重建，不纳入权威备份。
- 升级/重建：从空数据目录开始部署当前版本；旧 v0.1 归档不做迁移，如需旧数据请使用 Git 标签 `v0.1.0` 对应实现。
- 远程同步/异地副本交给 Syncthing 或外部备份系统；SnowStor 自身不提供跨站写入或复制协议，也不提供 HTTP health 端点。

---

## 10. 测试目标与验收

### 10.1 Flake 测试配置

`flake.nix` 的 `cargoTestFlags` 精确包含以下目标：

```text
--workspace --lib
--test blobstore_tests
--test db_tests
--test ingest_tests
--test cli_tests
```

对应集成测试文件：

- `crates/snowstor-storage/tests/blobstore_tests.rs`
- `crates/snowstor-db/tests/db_tests.rs`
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
- **Storage / GC**：`BlobStore` 4 原语、`LocalFsBlobStore` staging → 校验 → `chmod 444` → 原子 rename、已存在去重、`MemBlobStore`、reflink/copy 回退、入库永不 hardlink 源、`syncfs`、Mark-and-Sweep 活跃集合、孤儿实体默认保留与 `--prune-orphans`、宽限期、staging 保护/清理、`--dry-run`。
- **SQLite DB**：WAL、`synchronous=FULL`、`foreign_keys=ON`、schema 迁移、`WITH RECURSIVE` 判环、空目录 `NULL` 行、symlink 不跟随、实体版本语义、FTS5 触发器同步、外部向量 L2 归一化与空/零/NaN/Inf 拒绝、精确余弦回退、可选 `sqlite-vec`（`vec0` stand-in 验证归一化与 tie-aware 重排与精确余弦一致）。
- **Ingest**：dropzone 冷却期/提交与投影成功后才删源/指纹 `(dev, ino, size, mtime)` 复核防 TOCTOU/失败保留源、mirror 不修改源与 `mirror_state` 跳过未变文件、忽略规则、批次 500 / 128 MiB 聚合单次 syncfs 与单事务、`snow watch` 轮询与优雅退出、入库联动投影与失败重试。
- **Materialize**：增量硬链接投影（文件同 `(dev, ino)`、目录/空目录/隐式父目录、symlink 还原不跟随）、`unchanged` 幂等、内容/symlink 目标变化原子替换、过期条目与目录清理、已删除树清理、普通文件转目录替换（预检允许、`ensure_directory_at` 安全替换、dry-run 零写入）、symlink 父路径 fail-closed、非空目录冲突 fail-closed（`apply_file_at`/`apply_symlink_at` 直接单测）、路径穿越拒绝、dirfd 安全清理防 TOCTOU、`views/` 根 symlink 拒绝、同 `st_dev` 校验与 `EXDEV` fail-closed、`--dry-run` 零写入、`MaterializeReport` 统计。
- **Export**：整树/子树/单文件导出、reflink 优先与复制回退、文件 `mode`/`mtime` 恢复、symlink 与空目录还原、拒绝写入 `blobs/`（含 symlink 逃逸与 `--dest` 指向 `blobs/`）且失败不产生部分写入。
- **CLI**：`migrate`、`tree`、`entity`、`ingest`、`watch`、`materialize`、`export`、`gc`、`search`、`ai`（含 `ai set-vec` / `vec-search`，无 `serve` / `ai embed`）子命令行为与参数、配置优先级、GC 前置投影与失败中止、拒绝 `serve` 与 `--http-bind`、`SNOWSTOR_HTTP_BIND` 不再生效。

### 10.3 运行注意

- 使用 `nix develop . -c cargo ...`；不要使用 `nix develop path:.`（会把 `target/` 复制进 Nix store）。
- 不要使用 `--target-dir /tmp/...` 或 `CARGO_TARGET_DIR=` 前缀。

---

## 11. 已知非阻断后置项

以下为当前版本已明确记录、**不阻断验收**的后置项与已知边界（`README.md` 与 `docs/README.md` 同步记录）：

1. **与旧 v0.1 归档不兼容**：本架构不做数据迁移，不读取、迁移或转换旧 v0.1 归档；旧实现与旧文档仅通过 Git 标签 **`v0.1.0`** 保留。
2. **未在本地实测真实 `sqlite-vec` `.so` 端到端**：自动化测试覆盖未配置/无效 `sqlite_vec_path` 的告警、精确余弦回退，以及 `vec0` stand-in 验证归一化与 tie-aware 重排结果与精确余弦一致；真实 `sqlite-vec` 可执行扩展的加载与 `vec0` 查询未在当前本地测试环境完成端到端实测。
3. **`export_to_path` 不防 root `bind mount`**：`snow export` 的导出守卫基于路径解析/规范化拒绝写入 `blobs/`，不防御 root 级别的 `bind mount` 等挂载命名空间绕过。
