# SnowStor 技术规格

> 当前冻结契约（单一 crate `snowstor`，二进制 `snow`）。与旧 v0.1 归档不兼容且不做迁移，旧实现仅保留于 Git 标签 `v0.1.0`。

## 1. 范围与硬边界

- **纯本地**：无网络监听、无 HTTP API / WebDAV、无远程客户端、无凭据配置字段。远程投递交给 Syncthing，只读暴露由外部 Caddy / dufs / rclone 挂载 `<data_root>/views/{tree_name}/` 负责。
- **单一权威元数据**：NVMe SQLite（`paths.sqlite_path`，未配置默认 `<data_root>/snowstor.sqlite`），必须启用并校验 `journal_mode=WAL`、`synchronous=FULL`、`foreign_keys=ON`（Schema v3）。
- **同盘约束**：`data_root/blobs/`、`staging/`、`views/` 必须同盘；`views/` 的 `st_dev` 校验发生在投影时（`ensure_views_root`），跨盘（`EXDEV`）fail-closed，绝不降级复制。
- **模块布局（18 个 `src/` 文件）**：`main.rs`（纯同步 `fn main()`）、`lib.rs`（模块声明、最小 pub 导出、`warn_log()`）、`model.rs`（领域模型、严格校验、随机 ULID/UUID/store_id、记录类型）、`config.rs`（严格配置、默认 Mirror、边界与路径重叠检查）、`fs.rs`（固定 dirfd POSIX 原语、RAII StagingFile、`BlobStore`）、`store.rs`（`OpenMode`、`store_id` 双向绑定、`data_root` dirfd `flock`）、`db.rs`（`MetaDb`、PRAGMA 强校验、Schema v3、事务辅助）、`db/{entities,trees,ai,sync}.rs`、`sync.rs`（JSONL 与 Blob 接收）、`ingest.rs`、`ingest/scan.rs`、`materialize.rs`、`export.rs`、`gc.rs`、`cli.rs`（单文件 CLI，纯同步 `watch`）。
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
  - `Init`（仅 `snow migrate`）：对 `data_root` dirfd 持排他 `flock`，创建/初始化或迁移到 Schema v3；两边 `store_id` 皆无时生成并原子成对写入（先写 `.snowstor-store-id`，再写 `store_meta`，失败回滚删除文件）；两者皆有则必须相等；仅一方存在一律报错拒绝。
  - `Existing`：对 `data_root` dirfd 持排他 `flock`，要求目录、`blobs/`、`staging/` 已存在且 SQLite 为最新 Schema v3；两边 `store_id` 必须存在且相等。
  - `ReadOnly`：对 `data_root` dirfd 持共享 `flock`，要求仓库已初始化且 `store_id` 匹配。
- **强制校验**：仅 `snow migrate` 可初始化/迁移并成对写入 `store_id`；其余读写/只读命令强制校验 `store_id` 与 WAL/FULL/FK，拒绝缺失库、未迁移库、错配库与未来 schema（`version > LATEST_SCHEMA_VERSION`）。绝不回退内存空库。
- **协作锁**：所有仓库读写/GC/导出操作经 `data_root` dirfd 协作 `flock` 串行化；`watch` 每轮持排他锁、休眠时释放。

### 3.2 Schema v3

| 表 | 关键列与约束 |
| --- | --- |
| `schema_migrations` | `version PRIMARY KEY`, `applied_at` |
| `store_meta` | `key PRIMARY KEY`, `value`（存本机 `store_id` 与 `sync_seq`） |
| `blobs` | `hash PRIMARY KEY`, `size >= 0`, `created_at`, `verified_at` |
| `entities` | `id PRIMARY KEY`, `kind CHECK IN ('file','group','symlink')`, `blob_hash REFERENCES blobs(hash)`, `meta_json`, `created_at`, `updated_at`, `sync_seq`, `detached_at` |
| `entity_versions` | `PRIMARY KEY(entity_id, version)`, `blob_hash`, `created_at` |
| `entity_relations` | `PRIMARY KEY(parent_id, child_id)`, `rel_name` |
| `trees` | `id INTEGER PRIMARY KEY AUTOINCREMENT`, `name UNIQUE`, `created_at`, `sync_seq` |
| `tree_entries` | `PRIMARY KEY(tree_id, virtual_path)`, `entity_id`（**`NULL` 表示空目录**）, `updated_at`, `sync_seq` |
| `recyclebin` | `PRIMARY KEY(tree_name, virtual_path)`, `deleted_at`, `source_store_id`, `sync_seq` |
| `ingest_clues` | `id PRIMARY KEY`, `entity_id`, `source_host`, `orig_path`, `mtime`, `ingested_at` |
| `mirror_state` | `PRIMARY KEY(source_id, rel_path)`, `size`, `mtime`, `blob_hash`, `updated_at`；索引 `idx_mirror_state_blob_hash(blob_hash)` |
| `ai_semantics` | `entity_id PRIMARY KEY`, `description`, `tags_json`, `status CHECK IN ('pending','done','ignored')`, `model`, `updated_at` + 触发器同步 FTS5 虚表 `ai_semantics_fts` |
| `ai_semantics_embeddings` | `entity_id PRIMARY KEY`, `model`, `dim > 0`, `embedding_f32 BLOB (dim*4 LE)`, `updated_at` |

- **校验**：树名 `^[a-z0-9][a-z0-9._-]{0,63}$`（读取与写入均校验）；源 ID `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`；`virtual_path` 规范化相对 POSIX 路径（禁前导/尾随 `/`、空段、`.`、`..`、NUL、`\`）。
- **`meta_json`**：仅允许 `mtime`（RFC 3339）、`mode`（`0o0000..=0o7777`）、可选 `uid`/`gid`、`symlink_target`（仅 `kind='symlink'` 允许）；拒绝 `xattr`/`acl`/`hardlink` 等未知字段。
- **树拓扑**：`tree_entries` 写事务与读取（`load_tree_plan` / `set_tree_entry_tx`）强制校验树拓扑——任意严格祖先若已挂载为文件/软链接则拒绝写入，文件/软链接绝不可有子节点；自动补齐隐式父目录并区分 `NULL` 空目录与悬空引用（报错）。多树共享实体更新时自动刷新全部受影响树；替换/摘除引用时刷新实体的本地 `detached_at`，保证孤儿宽限期从摘除时刻起算。
- **版本**：替换实体 Blob 在同事务内单调递增追加 `entity_versions`；仅更新元数据不追加版本；历史版本 `blob_hash` 计入 GC 活跃集合。
- **判环**：写入关系前在同事务内以 `WITH RECURSIVE` 检测 `parent_id -> child_id` 是否成环，成环拒绝并回滚。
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
  - 不带 `--tree` 时先完成全部活动树的预检与计划再统一应用，并清理已删除树在 `views/` 下的目录（若 `views/{deleted_tree}` 为 symlink 仅 unlink 链接本身不跟随）。
- **`--dry-run`**：完整预检与 diff 统计，零文件系统写入。输出：`materialize dry_run=... linked=... unchanged=... unlinked=... dirs_created=... dirs_removed=... symlinks_updated=...`。

## 6. GC 与导出

- **GC（`snow gc`）**：仅显式触发；`[gc].enabled = false` 时跳过。开启时先执行 `materialize_all`（`--dry-run` 同步 dry-run），投影失败即中止 GC。统一 `plan_gc` + `apply_gc`：`--dry-run --prune-orphans` 与真实执行共用同一计划，通过排除拟删除孤儿实体（当前与历史版本）引用精确计算拟释放的孤儿 Blob。按需（`--prune-orphans`）清理孤儿实体（不在 `tree_entries` 与 `entity_relations`，宽限期 `orphan_grace_secs` 默认 7 天，以 `updated_at` 和 `detached_at` 的较晚者判定），再删除未被 `entities ∪ entity_versions` 引用且 `mtime` 超宽限期的孤儿 Blob 与超 `staging_grace_secs`（默认 7 天）的 `staging/` 普通文件，并同步删除 SQLite 中对应已清盘失效 Blob 的 `blobs` 与 `mirror_state` 记录（防止 Mirror 跳过重入库）；物理删除中途失败对已删项即时 DB 对账后再返回错误。
- **导出（`snow export --tree <t> [--virtual-path <p>] --dest <dir>`）** 只读访问仓库，**仅允许导出到不存在的新目录**，拒绝落入 `data_root`、`blobs/`、`staging/` 或 `views/`（含软链解析后的路径）。计划与 Blob 预检通过后，在目标父目录下创建私有临时目录（`0700`）。全部完成后用 `renameat2(RENAME_NOREPLACE)` 原子发布，失败时清理临时目录。应以 root 运行，属主还原失败会中止导出并报错。
  1. 从浅到深建目录，临时使用 `0755`。
  2. 普通文件优先 reflink，不逐文件 `fsync`。写完后依次恢复已记录的 UID/GID、`mode & 0o0777` 和纳秒级 mtime，剥离 setuid、setgid 和 sticky 位。软链按原始目标创建，用 `AT_SYMLINK_NOFOLLOW` 恢复链接自身的 UID/GID 和 mtime，不改权限。
  3. 从深到浅按普通文件的顺序恢复目录元数据。`--virtual-path` 选中目录时，最后将其元数据应用到 `--dest` 本身。没有关联实体的目录使用 `0755`。

## 7. CLI 与配置

- 全局参数：`--config`、`--data-root`、`--sqlite-path`、`--embedding-dim`、`--gc-enabled`、`--orphan-grace-secs`、`--staging-grace-secs`。已移除 `serve`、`--http-bind`、`SNOWSTOR_HTTP_BIND`、`ai embed` 与 `sqlite-vec` 相关配置/扩展加载。
- 子命令：`migrate`、`ingest`、`watch`、`materialize`、`tree (create|list|ls|mount|rm-entry)`、`entity (get|update|replace|versions|link|unlink|relations)`、`sync (export|plan|apply)`、`export`、`gc`、`search`、`ai (pending|set|clear|set-vec|vec-search)`。`search`/`vec-search` 的 `limit` 默认 50，钳制到 `1..=200`。
- 配置优先级：`CLI > 环境变量 > TOML > 默认值`。
- 配置安全：所有 TOML 配置结构体严格 `deny_unknown_fields`；`[[sources]].mode` 省略时默认安全只读 `mirror`（删源必须显式写 `mode = "dropzone"`）；`[ai]` 仅保留 `embedding_dim`；启动前校验源目录互不重叠且不与 `data_root`/`blobs`/`staging`/`views`/`sqlite_path`（含 `-wal`/`-shm`）重叠。
- 环境变量：`SNOWSTOR_CONFIG`、`SNOWSTOR_DATA_ROOT`、`SNOWSTOR_SQLITE_PATH`、`SNOWSTOR_EMBEDDING_DIM`、`SNOWSTOR_GC_ENABLED`、`SNOWSTOR_ORPHAN_GRACE_SECS`、`SNOWSTOR_STAGING_GRACE_SECS`、`SNOWSTOR_POLL_INTERVAL_SECS`。

## 8. 双节点增量同步

### 本地时序和同步边界

`snow migrate` 在一个 Immediate 事务中建 v3 新库，或从 v1 经 v2、从 v2 原地升级到 v3。既有行的序号为 0。四个 `sync_seq` 列各有独立索引。新增或变更同步行时，在同一写事务中递增 `store_meta.sync_seq`，缺省为 0，回滚时序号随之回滚。接收端分配自己的序号，幂等重放不递增。

`tree_entries.updated_at` 是挂载或重挂时间，原地更新实体不刷新它。`entities.updated_at` 表示实体内容或元数据的修改时间。`entities.detached_at` 只记录本机摘除挂载或关系的时间，不同步，不推进实体序号。

同步范围包括按名称映射的树、挂载、在树上的实体、完整版本历史、关联的 SHA-256 Blob 及其大小、按 ULID 去重的入库线索和永久路径墓碑。Blob 登记和校验时间由接收端记录。迁移记录、仓库身份、序号、Mirror 缓存、关系、AI 语义、FTS 及向量留在各自节点。删除整树会为每个路径写墓碑，对端空树保留。GC 只在本地清理已过宽限期的孤儿，不清理墓碑和外部同步暂存区。

### 本地命令

1. `snow sync export [--after-seq N] [--trees a,b]` 在共享仓库锁和一个只读事务内向 stdout 写 JSONL。首行含 `schema_version`、`source_store_id`、`export_seq`，末行 `records` 为两者之间的行数。每个实体行内含有序版本数组。无游标时全量导出，有游标时选取序号较新的树、墓碑、挂载以及指向新变更实体的挂载，补齐相关树、实体、版本、Blob 与线索。当前序号不大于游标时只写首尾两行，不查业务表。按树筛选时使用独立游标。
2. `snow sync plan --bundle FILE [--incoming-dir DIR] --out-missing LIST` 拒绝截断、版本错误、自同步、非法路径或引用不完整的包。查账本并对命中的哈希按路径核对文件类型、设备和大小。缺失清单每行一个 `aa/bb/sha256-…` 相对路径，空清单跳过 rsync。已有记录或文件大小矛盾时中止。
3. `snow sync apply --bundle FILE --incoming-dir DIR [--no-materialize] [--print-export-seq]` 在共享锁下规划并校验身份。空包不取写锁。释放锁后核对同盘普通文件，拒绝软链接和硬链接别名，收紧为 0400、fsync 并重读 SHA-256，大小或内容错误则删除坏暂存文件并报错。成功后改为 0444、更新 mtime、记录指纹。独占锁下复核身份和指纹，原子发布且不覆盖，syncfs 后逐项终检，再以单事务合库。默认重投包涉及的树及本地共享实体的树，重放时也重投。只有全部成功才按需向 stdout 打印远端序号。

### 合库次序和冲突

1. 先按路径合入最大的 `(deleted_at, source_store_id)`。当删除时间大于或等于挂载时间时删除或拒绝该挂载。重新挂载的老照片按挂载时间判定。
2. 登记已落盘 Blob，按树名查建本机树。比较同 ID 实体的有序版本哈希公共前缀，线性历史取长者，相同历史的元数据和真实分叉的分支头按 `(meta.mtime, updated_at, blob_hash, meta_json)` 取大者。完全同键的分叉再比较历史哈希序列。胜者保留原 ID，败者完整历史使用由原 ID、分叉版本号和首个落败哈希派生的 UUID，按该哈希前八位命名冲突副本。不同类型的同 ID 实体报错。
3. 从浅到深合并挂载，同深度目录优先。隐式或显式目录保留原路径，Group 优先于空目录。不同文件或软链相撞、不同 Group 相撞时按 `(meta.mtime, 挂载时间, entity_id)` 取大者。落败的文件或软链以自身 ID 前八位为标记。同 ID 只接收更新的挂载时间。
4. 将分叉副本挂到原实体各挂载的同级。冲突名为 `stem.conflict-标记.ext`，无扩展名时在末尾追加标记。尊重该路径墓碑，同 ID 幂等，若被其他实体或子树占用则报错并回滚整个账本事务，已发布的 Blob 留在盘上。最后按 ID 合入线索。

部署、初始化、故障恢复与运维边界见 [双节点操作手册](SYNC.md)。

## 9. 测试目标与已知限制

- 测试目标（对齐 `flake.nix` `cargoTestFlags`）：`--lib` + `tests/{fs_gc_tests,db_tests,ingest_tests,cli_tests,sync_tests}.rs`（共享夹具 `tests/common/mod.rs`）。验证命令：`nix develop . -c cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`（严禁 `nix develop path:.`）。
- **已知限制**：(1) 不兼容旧 v0.1 数据，不做迁移；(2) 协作 `flock` 仅约束遵守协议的本工具进程，不阻止非协作外部进程并发改写；(3) `snow export` 路径守卫不防御 root 级 `bind mount` 挂载绕过；(4) Dropzone 删除依赖生产者协作协议：提交到删源之间被改写/替换/移除的源文件会被保留并告警，且监听目录内不生成隔离/临时文件；Dropzone 去重前校验目标 Blob SHA-256（同批同哈希一次）以防坏 Blob 导致唯一健康副本被删。
