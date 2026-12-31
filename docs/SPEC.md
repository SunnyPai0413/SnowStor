# SnowStor 技术规格

> 当前冻结契约（单一 crate `snowstor`，二进制 `snow`）。与旧 v0.1 归档不兼容且不做迁移，旧实现仅保留于 Git 标签 `v0.1.0`。

## 1. 范围与硬边界

- **纯本地**：无网络监听、无 HTTP API / WebDAV、无远程客户端、无凭据配置字段。远程投递交给 Syncthing，只读暴露由外部 Caddy / dufs / rclone 挂载 `<data_root>/views/{tree_name}/` 负责。
- **单一权威元数据**：NVMe SQLite（`paths.sqlite_path`，未配置默认 `<data_root>/snowstor.sqlite`），必须启用并校验 `journal_mode=WAL`、`synchronous=FULL`、`foreign_keys=ON`（Schema v4）。
- **同盘约束**：`data_root/blobs/`、`staging/`、`views/` 必须同盘；`views/` 的 `st_dev` 校验发生在投影时（`ensure_views_root`），跨盘（`EXDEV`）fail-closed，绝不降级复制。
- **模块布局（19 个 `src/` 文件）**：`main.rs`（纯同步 `fn main()`）、`lib.rs`（模块声明、最小 pub 导出、`warn_log()`）、`model.rs`（领域模型、严格校验、随机 ULID/UUID/store_id、记录类型）、`config.rs`（严格配置、默认 Mirror、边界与路径重叠检查）、`fs.rs`（固定 dirfd POSIX 原语、RAII StagingFile、`BlobStore`）、`store.rs`（`OpenMode`、`store_id` 双向绑定、`data_root` dirfd `flock`）、`db.rs`（`MetaDb`、PRAGMA 强校验、Schema v4、事务辅助）、`db/{entities,trees,ai,business,sync}.rs`、`sync.rs`（JSONL 与 Blob 接收）、`ingest.rs`、`ingest/scan.rs`、`materialize.rs`、`export.rs`、`gc.rs`、`cli.rs`（单文件 CLI，纯同步 `watch`）。
- **运行时约束**：纯同步二进制，无 `tokio`、无 `tracing`（警告经 `crate::warn_log` 直接输出 `[WARN] ...` 到 stderr）、无 `test-util` 后门、无 `sqlite-vec` 动态扩展加载。
- **不做项**：不支持 xattr/ACL/硬链接组；不跟随 symlink；无后台 GC/清理任务；无跨站节点角色切换。

## 2. 存储与底层文件层（`src/fs.rs`）

- **Blob 哈希与路径**：`<alg>-<64 位小写 hex>`（支持 `sha256-`/`blake3-` 解析；落盘哈希校验仅支持 `sha256`，其他算法报错）；路径 `blobs/{hex[0..2]}/{hex[2..4]}/{alg}-{hex}`。
- **原子落盘**：`ingest_open_file` / `ingest_local_file` 先经 `lstat` 快速去重（目标已是普通文件直接返回 `Deduplicated`，默认零拷贝零二次哈希）；新文件在 `staging/` 以 `O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC`（`0600`）创建同盘临时文件 → 优先 `FICLONE` reflink 或单趟流式拷贝边写边算 SHA-256 → `chmod 444` → `renameat2(RENAME_NOREPLACE)` 到目标分片。
  - 目标已存在且为普通文件：去重不覆盖只读 Blob；目标非普通文件则报错。
  - **Dropzone 去重校验**：Dropzone 去重命中已有 Blob 时，通过 `verify_blob_sha256` 在删源前完整校验目标 Blob 的 SHA-256（同一批次内同哈希只验一次，校验通过后更新 `blobs.verified_at`）；校验失败即报错，绝不删除源文件。Mirror 保持零二次哈希快速路径。
  - **入库永不 hardlink 源文件**：源文件内容与权限不被修改。
  - 本地入库不逐文件或逐目录 `fsync`，入库持久化统一由批次末尾单次 `syncfs`（直接作用于 `blobs/` 所在文件系统 fd）兜底。
- **POSIX 安全原语**：统一基于目录描述符（`open_dir_nofollow` / `openat_dir_nofollow` / `openat_file_nofollow` / `fstatat_nofollow` / `unlinkat` / `mkdirat` / `renameat` / `renameat2_noreplace` / `hardlinkat` / `symlinkat` / `readlinkat` / `read_dir_names` / `flock_fd` 等），单组件名严格校验，防路径穿越与 TOCTOU。

## 3. 仓库会话、SQLite Schema 与数据契约

### 3.1 仓库身份绑定与协作锁（`src/store.rs`）

- **双向绑定**：`<data_root>/.snowstor-store-id`（32 位小写 hex 的 `store_id`）与 SQLite `store_meta(key, value)` 中的 `store_id` 必须同时存在且完全相等。
- **`OpenMode`**：
  - `Init`（仅 `snow migrate`）：对 `data_root` dirfd 持排他 `flock`，创建/初始化或迁移到 Schema v4；两边 `store_id` 皆无时生成并原子成对写入（先写 `.snowstor-store-id`，再写 `store_meta`，失败回滚删除文件）；两者皆有则必须相等；仅一方存在一律报错拒绝。
  - `Existing`：对 `data_root` dirfd 持排他 `flock`，要求目录、`blobs/`、`staging/` 已存在且 SQLite 为最新 Schema v4；两边 `store_id` 必须存在且相等。
  - `ReadOnly`：对 `data_root` dirfd 持共享 `flock`，要求仓库已初始化且 `store_id` 匹配。
- **强制校验**：仅 `snow migrate` 可初始化/迁移并成对写入 `store_id`；其余读写/只读命令强制校验 `store_id` 与 WAL/FULL/FK，拒绝缺失库、未迁移库、错配库与未来 schema（`version > LATEST_SCHEMA_VERSION`）。绝不回退内存空库。
- **协作锁**：所有仓库读写/GC/导出操作经 `data_root` dirfd 协作 `flock` 串行化；`watch` 每轮持排他锁、休眠时释放。

### 3.2 Schema v4

| 表 | 关键列与约束 |
| --- | --- |
| `schema_migrations` | `version PRIMARY KEY`, `applied_at` |
| `store_meta` | `key PRIMARY KEY`, `value`（存本机 `store_id` 与 `sync_seq`） |
| `blobs` | `hash PRIMARY KEY`, `size >= 0`, `created_at`, `verified_at`, `sync_seq` |
| `entities` | `id PRIMARY KEY`, `kind CHECK IN ('file','group','symlink')`, `blob_hash REFERENCES blobs(hash)`, `meta_json`, `created_at`, `updated_at`, `sync_seq`, `detached_at`, `peer_meta`, `peer_ai`, `peer_vector` |
| `entity_versions` | `PRIMARY KEY(entity_id, version)`, `blob_hash`, `created_at` |
| `entity_relations` | `PRIMARY KEY(parent_id, child_id)`, `rel_name`, `updated_at`, `sync_seq`, `peer_label`, `active`（本机派生） |
| `trees` | `id INTEGER PRIMARY KEY AUTOINCREMENT`, `name UNIQUE`, `created_at`, `sync_seq` |
| `tree_entries` | `PRIMARY KEY(tree_id, virtual_path)`, `entity_id`（**`NULL` 表示空目录**）, `updated_at`, `sync_seq` |
| `recyclebin` | `PRIMARY KEY(tree_name, virtual_path)`, `deleted_at`, `source_store_id`, `sync_seq`, `removed_id`, `removed_version`, `removed_hash` |
| `ingest_clues` | `id PRIMARY KEY`, `entity_id`, `source_host`, `orig_path`, `mtime`, `ingested_at`, `version`（归属不明时为空） |
| `business_tombstones` | `PRIMARY KEY(kind,first_id,second_id)`, `deleted_at`, `observed`, `sync_seq` |
| `entity_supplements` | `PRIMARY KEY(entity_id,digest)`, `data_json` |
| `mirror_state` | `PRIMARY KEY(source_id, rel_path)`, `size`, `mtime`, `blob_hash`, `updated_at`；索引 `idx_mirror_state_blob_hash(blob_hash)` |
| `ai_semantics` | `entity_id PRIMARY KEY`, `description`, `tags_json`, `status CHECK IN ('pending','done','ignored')`, `model`, `updated_at` + 触发器同步 FTS5 虚表 `ai_semantics_fts` |
| `ai_semantics_embeddings` | `entity_id PRIMARY KEY`, `model`, `dim > 0`, `embedding_f32 BLOB (dim*4 LE)`, `updated_at` |

- **校验**：树名 `^[a-z0-9][a-z0-9._-]{0,63}$`（读取与写入均校验）；源 ID `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`；`virtual_path` 规范化相对 POSIX 路径（禁前导/尾随 `/`、空段、`.`、`..`、NUL、`\`）。
- **`meta_json`**：仅允许 `mtime`（RFC 3339）、`mode`（`0o0000..=0o7777`）、可选 `uid`/`gid`、`symlink_target`（仅 `kind='symlink'` 允许）；拒绝 `xattr`/`acl`/`hardlink` 等未知字段。
- **树拓扑**：`tree_entries` 写事务与读取（`load_tree_plan` / `set_tree_entry_tx`）强制校验树拓扑——任意严格祖先若已挂载为文件/软链接则拒绝写入，文件/软链接绝不可有子节点；自动补齐隐式父目录并区分 `NULL` 空目录与悬空引用（报错）。多树共享实体更新时自动刷新全部受影响树；替换/摘除引用时刷新实体的本地 `detached_at`，保证孤儿宽限期从摘除时刻起算。
- **版本**：替换实体 Blob 在同事务内单调递增追加 `entity_versions`；仅更新元数据不追加版本；历史版本 `blob_hash` 计入 GC 活跃集合。
- **判环**：本机写入关系前在同事务内以 `WITH RECURSIVE` 检测 `parent_id -> child_id` 是否成环，成环拒绝并回滚。
- **AI 与向量**：保留 FTS5 语义检索（`ai_semantics` + `ai_semantics_fts`）与 `ai_semantics_embeddings` 存储；不内置假向量/嵌入生成，向量由外部经 `snow ai set-vec` 导入。写入与查询均校验非空、全有限值、非零 L2 范数并做 **L2 归一化**；支持可选 `[ai].embedding_dim` 强制维度校验。`snow ai vec-search` 使用纯 Rust 有界 `O(N log K)` Top-K 精确余弦检索（分数降序 + `entity_id` 升序确定性排序），损坏/零范数/错维条目经 `warn_log` 跳过；已移除 `sqlite-vec` 动态扩展加载与 `snow ai rebuild-vec`，为下一阶段独立外部向量数据库预留干净数据接口。`snow ai clear` 在同事务内一并清理 `ai_semantics` 与 `ai_semantics_embeddings`。

## 4. 入库与监听（`snow ingest` / `snow watch`）

- **dropzone**（Syncthing `Send & Receive`）：
  1. 扫描文件、symlink 与空目录（不跟随），跳过忽略规则与 `mtime` 未满 `cooldown_secs`（默认 10，可为 0）的条目，记录 `SourceFingerprint(dev, ino, size, mtime)`。
  2. 计算 SHA-256，去重命中已有 Blob 时按第 2 节校验目标 Blob SHA-256（同批同哈希一次）；新文件 reflink 或单趟复制写入 `staging/` → `chmod 444` → 原子落盘 `blobs/`。
  3. 达批次阈值（默认 `500` 文件或 `128 MiB`，均 `>= 1`）执行一次 `syncfs`（`blobs/` 所在文件系统）+ 单事务写 SQLite。
  4. 批次提交持久化后，立即在源父目录 fd 上经 `openat(O_RDONLY|O_NOFOLLOW)` + `fstat` 复核 `(dev, ino, size, mtime)`，完全一致直接 `unlinkat` 删除本批源文件（不在监听目录生成任何临时/隔离文件）；源文件变化/消失则保留并告警，避免误删；扫描结束用 dirfd 安全清理空子目录（不跟随 symlink、不删忽略目录）。
  5. 扫描结束后，对受影响树统一执行一次 `materialize_tree`（单次 `LEFT JOIN` 查询，零 N+1）。已提交批次的数据已安全落盘并入库；投影失败仅报错而不回滚已提交批次，可重跑 `snow materialize` 补建视图。
- **mirror**（Syncthing `Receive Only`）：以 `mirror_state` 跳过 `(size, mtime)` 未变且 Blob/树条目一致的条目（零二次哈希），reflink/copy 入库，仅在本轮存在实际入库变更时于扫描末尾触发一次 `materialize_tree`（零变更轮询不触碰 `views/`）；**绝不修改、chmod、hardlink 或删除源文件**。
- **忽略规则**：任意路径段命中前缀 `.syncthing.` / `~syncthing~` / `._` 或精确名 `.stfolder` / `.stignore` / `.stversions` / `.DS_Store`（大小写敏感）或 `Thumbs.db`（ASCII 大小写不敏感）即跳过且不删除。
- **`snow watch`**：纯同步实现（`libc` `sigaction` + self-pipe），按 `poll_interval_secs`（默认 5，`>= 1`）轮询；每轮持 `data_root` 排他 `flock`，休眠时释放；收到 `Ctrl+C` 完成当前批次后优雅退出。

## 5. 本地增量投影（`snow materialize`）

- **定位**：`views/` 为程序专属只读投影目录，外部只读挂载；保留非空未托管目录保护（fail-closed）。
- **规则**：单次 SQL `LEFT JOIN` 查出整树条目与实体；`file` 硬链接到 `blobs/`（同 `(dev, ino)` 记 `unchanged`）；`group`/空目录（`entity_id IS NULL`）/隐式父目录建真实目录；`symlink` 还原 `symlink_target`（不跟随，支持悬空链接）。全量预检（Blob 存在/普通文件/同盘）先于任何文件系统变更。
- **替换与冲突**：
  - 阶段顺序：先自底向上清理不在期望树中的失效文件/symlink 与空目录，再自顶向下创建目录，最后原子替换文件硬链接与 symlink，避免旧目录因残留已删除投影子项导致目录变文件假死锁。
  - 变更条目在同父目录创建临时硬链接/软链接后 `renameat` 原子替换。
  - 磁盘父路径为普通文件/其他非目录且期望为目录时，经 dirfd `unlinkat + mkdirat` 安全替换；**symlink 父路径始终 fail-closed**。
  - 期望为文件或 symlink 但磁盘上是含未托管文件（`nlink <= 1`）的非空目录时 fail-closed 并保留目录内容；空目录或仅含旧投影硬链接/symlink 的目录可安全清理并替换。
  - 不带 `--tree` 时先预检所有活动树和已删除树的视图，再统一应用。已删除树的目录按空树清理，遇到独立文件会报错并保留文件。树根软链只删除链接本身。
- **`--dry-run`**：完整预检与 diff 统计，零文件系统写入。输出：`materialize dry_run=... linked=... unchanged=... unlinked=... dirs_created=... dirs_removed=... symlinks_updated=...`。

## 6. GC 与导出

- **GC（`snow gc`）**：仅显式触发；`[gc].enabled = false` 时跳过。开启时先执行 `materialize_all`（`--dry-run` 同步 dry-run），投影失败即中止 GC。统一 `plan_gc` + `apply_gc`：`--dry-run --prune-orphans` 与真实执行共用同一计划，通过排除拟删除孤儿实体（当前与历史版本）引用精确计算拟释放的孤儿 Blob。按需（`--prune-orphans`）清理孤儿实体（无挂载、关系或 `entity_supplements` 记录，宽限期 `orphan_grace_secs` 默认 7 天，以 `updated_at` 和 `detached_at` 的较晚者判定），再删除未被 `entities ∪ entity_versions` 引用且 `mtime` 超宽限期的孤儿 Blob 与超 `staging_grace_secs`（默认 7 天）的 `staging/` 普通文件，并同步删除 SQLite 中对应已清盘失效 Blob 的 `blobs` 与 `mirror_state` 记录（防止 Mirror 跳过重入库）；物理删除中途失败对已删项即时 DB 对账后再返回错误。
- **导出（`snow export --tree <t> [--virtual-path <p>] --dest <dir>`）** 只读访问仓库，**仅允许导出到不存在的新目录**，拒绝落入 `data_root`、`blobs/`、`staging/` 或 `views/`（含软链解析后的路径）。计划与 Blob 预检通过后，在目标父目录下创建私有临时目录（`0700`）。全部完成后用 `renameat2(RENAME_NOREPLACE)` 原子发布，失败时清理临时目录。应以 root 运行，属主还原失败会中止导出并报错。
  1. 从浅到深建目录，临时使用 `0755`。
  2. 普通文件优先 reflink，不逐文件 `fsync`。写完后依次恢复已记录的 UID/GID、`mode & 0o0777` 和纳秒级 mtime，剥离 setuid、setgid 和 sticky 位。软链按原始目标创建，用 `AT_SYMLINK_NOFOLLOW` 恢复链接自身的 UID/GID 和 mtime，不改权限。
  3. 从深到浅按普通文件的顺序恢复目录元数据。`--virtual-path` 选中目录时，最后将其元数据应用到 `--dest` 本身。没有关联实体的目录使用 `0755`。

## 7. CLI 与配置

- 全局参数：`--config`、`--data-root`、`--sqlite-path`、`--embedding-dim`、`--gc-enabled`、`--orphan-grace-secs`、`--staging-grace-secs`。已移除 `serve`、`--http-bind`、`SNOWSTOR_HTTP_BIND`、`ai embed` 与 `sqlite-vec` 相关配置/扩展加载。
- 子命令：`migrate`、`ingest`、`watch`、`materialize`、`tree (create|delete|list|ls|mount|rm-entry)`、`entity (get|update|replace|versions|link|unlink|relations)`、`sync (export|plan|apply)`、`export`、`gc`、`search`、`ai (pending|set|clear|set-vec|vec-search)`。`search`/`vec-search` 的 `limit` 默认 50，钳制到 `1..=200`。
- 配置优先级：`CLI > 环境变量 > TOML > 默认值`。
- 配置安全：所有 TOML 配置结构体严格 `deny_unknown_fields`；`[[sources]].mode` 省略时默认安全只读 `mirror`（删源必须显式写 `mode = "dropzone"`）；`[ai]` 仅保留 `embedding_dim`；启动前校验源目录互不重叠且不与 `data_root`/`blobs`/`staging`/`views`/`sqlite_path`（含 `-wal`/`-shm`）重叠。
- 环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_EMBEDDING_DIM`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`。

## 8. 双节点增量同步

### 时序和同步范围

`snow migrate` 在单个事务中新建 v4 库，或顺序升级 v1、v2、v3 库。旧数据可能带有序号 0，独立升级的两库须先双向全量同步。旧版未记录的业务删除无法从缺行推断。

- 写入时在事务内递增本库 `store_meta.sync_seq`，回滚也回退序号。树、挂载、实体、Blob、关系和墓碑按本机序号选择。版本、线索、AI 和补充数据变更推进所属实体的序号，随实体全量导出。接收端只在实际变化时分配本机序号。
- 同步树（含空树）、挂载（含空目录）、所有实体（含未挂载实体）、完整版本历史、登记的 SHA-256 Blob 和大小、入库线索、实体关系、AI 描述、标签、状态、模型、向量及显式删除。`store_id`、本机序号和游标、Mirror 缓存、Blob 登记和校验时间、`detached_at` 不由对端覆盖。FTS 由本机触发器维护。
- `tree_entries.updated_at` 只记录挂载或重挂时间。`entities.updated_at` 表示内容或元数据的修改时间。摘除引用时单独刷新本机 `detached_at`。GC 物理回收、远端缺行均不代表业务删除。版本和线索按现有入口追加，实体、Blob、线索没有单独的业务删除命令。

### 本地命令

1. `snow sync export [--after-store-id ID --after-seq N]` 持共享锁，在同一读事务内检查远端传入的游标并向 stdout 写 JSONL。身份不符、序号倒退或未指定游标时全量导出。身份匹配且序号相同时只输出首尾两行。首行含 `schema_version`、`source_store_id`、`export_seq`，末行 `records` 是中间行数。增量包含变更行、受影响挂载和引用依赖。
2. `snow sync plan --bundle FILE [--incoming-dir DIR] --out-missing LIST` 拒绝截断、版本错误、自同步、非法路径或引用不完整的包。查账本并对命中的哈希核对文件类型、设备和大小。清单每行一个 `aa/bb/sha256-…` 路径，空清单跳过 rsync。已有记录或文件大小矛盾时中止。
3. `snow sync apply --bundle FILE --incoming-dir DIR [--print-cursor]` 在共享锁下规划并校验身份。空包不取写锁。释放锁后检查同盘暂存文件，拒绝软链接和硬链接别名，收紧为 0400、fsync 后重读 SHA-256。校验失败删除损坏的暂存文件并报错。成功后改为 0444、更新 mtime、记录指纹。独占锁下复核身份和指纹、原子发布、syncfs 后逐项终检，再以单事务合库。重读不能排除所有内存错误。已有登记且大小匹配的 Blob 不逐个重算。
4. 提交后投影包涉及的树和共享实体所在树，清理被删除树的受管视图。重放也修复投影。只有投影全部成功才输出 `store_id seq`。脚本保留待重试包，成功后原子替换游标。

### 冲突保留

- 按路径保留最大 `(deleted_at, source_store_id)` 的永久墓碑。删除时间不早于挂载时间时移除或跳过该挂载。只对本次被删除或被墓碑挡住的路径比较版本及哈希。重放时使用包内版本，其他路径后续更新同一实体不会触发旧墓碑。遇到新版本、不同内容或未知归属时保留实体和路径线索。整树删除同时写树墓碑和逐路径墓碑，允许删除空树。另一端并发新增的挂载及所在树保留。
- 同 ID 实体的版本按哈希比较公共前缀，同一版本的 `created_at` 取早值。线性历史取长者，相同历史的元数据优先取较新实体更新时间。真实分叉按 `(meta.mtime, updated_at, blob_hash, meta_json, 历史哈希序列)` 选择保留原 ID 的分支。另一条完整历史使用由原 ID、分叉版本号和首个落败哈希派生的 UUID，按该哈希前八位命名副本。入库线索按真实版本归属移动，归属不明的原始数据和分叉侧可见的 AI、关系数据以补充记录保存。同 ID 类型碰撞时使用派生 ID 隔离。
- 按树和路径排序，先处理父路径。目录优先于文件和软链，Group 优先于空目录。同类竞争按 `(tree_entries.updated_at, entity_id)` 取大者。落败文件或软链使用 `stem.conflict-实体ID前八位.ext`。名字被占用时再尝试确定性长标记。两者都不可用时保留实体与路径线索，记录告警，继续处理其他条目。
- 实体元数据、AI 描述及标签等字段、向量、关系名称分别记录最近从对端采纳的值的摘要（`peer_meta`、`peer_ai`、`peer_vector`、`peer_label`）。接收时独立计算摘要，双方用它识别已共享的旧值。关系解除和 AI clear 的墓碑包含清除时的值及已知旧值的摘要。可确认的普通更新不留下候选，也不阻止孤儿 GC。
- 本机关系写入仍拒绝成环。合库时只对新增边检查环路，已存在的关系改名不重算关系图。发现环、或解除关系后可能恢复被禁用的边时，仅按固定端点顺序重算相关连通分量。原始边保留，`active=0` 的边不参与普通查询。
- 无法判定归属或确认已共享时保留原值并告警。原始候选按内容去重后存入 `entity_supplements`。GC 直接检查这些记录，保护相关实体和版本。每项只记录最近一次采纳的摘要，独立旧库首次合并或重放跨多次更新的旧包时仍可能多保留数据。清除当前 AI 不抹掉已保留的冲突候选。

部署、初始化、故障恢复与运维边界见 [双节点操作手册](SYNC.md)。

## 9. 测试目标与已知限制

- 测试目标（对齐 `flake.nix` `cargoTestFlags`）：`--lib` + `tests/{fs_gc_tests,db_tests,ingest_tests,cli_tests,sync_tests}.rs`（共享夹具 `tests/common/mod.rs`）。验证命令：`nix develop . -c cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`（严禁 `nix develop path:.`）。
- **已知限制**：(1) 不兼容旧 v0.1 数据，不做迁移；(2) 协作 `flock` 仅约束遵守协议的本工具进程，不阻止非协作外部进程并发改写；(3) `snow export` 路径守卫不防御 root 级 `bind mount` 挂载绕过；(4) Dropzone 删除依赖生产者协作协议：提交到删源之间被改写/替换/移除的源文件会被保留并告警，且监听目录内不生成隔离/临时文件；Dropzone 去重前校验目标 Blob SHA-256（同批同哈希一次）以防坏 Blob 导致唯一健康副本被删。
