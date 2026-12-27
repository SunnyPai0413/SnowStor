# SnowStor 技术规格

> 当前冻结契约（单一 crate `snowstor`，二进制 `snow`）。与旧 v0.1 归档不兼容且不做迁移，旧实现仅保留于 Git 标签 `v0.1.0`。

## 1. 范围与硬边界

- **纯本地**：无网络监听、无 HTTP API / WebDAV、无远程客户端、无凭据配置字段。远程投递交给 Syncthing，只读暴露由外部 Caddy / dufs / rclone 挂载 `<data_root>/views/{tree_name}/` 负责。
- **单一权威元数据**：NVMe SQLite（`paths.sqlite_path`，未配置默认 `<data_root>/snowstor.sqlite`），必须启用 `journal_mode=WAL`、`synchronous=FULL`、`foreign_keys=ON`。
- **同盘约束**：`data_root/blobs/`、`staging/`、`views/` 必须同盘；`views/` 的 `st_dev` 校验发生在投影时（`ensure_views_root`），跨盘（`EXDEV`）fail-closed，绝不降级复制。
- **模块布局**：单 crate `src/` —— `model.rs`（核心模型与校验）、`config.rs`、`ignore.rs`、`fs.rs`（统一 POSIX dirfd 原语与 `BlobStore`）、`db/{mod,entities,trees,batch,records,ai,vec}.rs`、`ingest/`、`materialize.rs`、`export.rs`、`gc.rs`、`cli/`。
- **不做项**：不支持 xattr/ACL/硬链接组；不跟随 symlink；无后台 GC/清理任务；无跨站节点角色切换。

## 2. 存储与底层文件层（`src/fs.rs`）

- **Blob 哈希与路径**：`<alg>-<64 位小写 hex>`（支持 `sha256-`/`blake3-` 解析；落盘哈希校验仅支持 `sha256`，其他算法报错）；路径 `blobs/{hex[0..2]}/{hex[2..4]}/{alg}-{hex}`。
- **原子落盘**：`ingest_local_file` 先经 `lstat` 快速去重（目标已是普通文件直接返回 `Deduplicated`，零拷贝零二次哈希）；新文件在 `staging/` 以 `O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC`（`0600`）创建同盘临时文件 → 优先 `FICLONE` reflink 或单趟流式拷贝边写边算 SHA-256 → `chmod 444` → `renameat2(RENAME_NOREPLACE)` 到目标分片。
  - 目标已存在且为普通文件：去重不覆盖只读 Blob；目标非普通文件则报错。
  - **入库永不 hardlink 源文件**：源文件内容与权限不被修改。
  - 禁止逐文件/逐目录 `fsync`，入库持久化统一由批次末尾单次 `syncfs`（Linux）兜底。
- **POSIX 安全原语**：统一基于目录描述符（`open_dir_nofollow` / `openat_dir_nofollow` / `openat_file_nofollow` / `fstatat_nofollow` / `unlinkat` / `mkdirat` / `renameat` / `hardlinkat` / `symlinkat` / `readlinkat` / `read_dir_names`），防路径穿越与 TOCTOU。

## 3. SQLite Schema 与数据契约

| 表 | 关键列与约束 |
| --- | --- |
| `schema_migrations` | `version PRIMARY KEY`, `applied_at` |
| `blobs` | `hash PRIMARY KEY`, `size`, `created_at`, `verified_at` |
| `entities` | `id PRIMARY KEY`, `kind CHECK IN ('file','group','symlink')`, `blob_hash REFERENCES blobs(hash)`, `meta_json`, `created_at`, `updated_at` |
| `entity_versions` | `PRIMARY KEY(entity_id, version)`, `blob_hash`, `created_at` |
| `entity_relations` | `PRIMARY KEY(parent_id, child_id)`, `rel_name` |
| `trees` | `id INTEGER PRIMARY KEY AUTOINCREMENT`, `name UNIQUE`, `created_at`（**无 `mode` 列**） |
| `tree_entries` | `PRIMARY KEY(tree_id, virtual_path)`, `entity_id`（**`NULL` 表示空目录**）, `updated_at` |
| `ingest_clues` | `id PRIMARY KEY`, `entity_id`, `source_host`, `orig_path`, `mtime`, `ingested_at` |
| `mirror_state` | `PRIMARY KEY(source_id, rel_path)`, `size`, `mtime`, `blob_hash`, `updated_at` |
| `ai_semantics` | `entity_id PRIMARY KEY`, `description`, `tags_json`, `status CHECK IN ('pending','done','ignored')`, `model`, `updated_at` + 触发器同步 FTS5 虚表 `ai_semantics_fts` |
| `ai_semantics_embeddings` | `entity_id PRIMARY KEY`, `model`, `dim > 0`, `embedding_f32 BLOB (dim*4 LE)`, `updated_at` |

- **校验**：树名 `^[a-z0-9][a-z0-9._-]{0,63}$`；源 ID `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`；`virtual_path` 规范化相对 POSIX 路径（禁前导/尾随 `/`、空段、`.`、`..`、NUL、`\`）。
- **`meta_json`**：仅允许 `mtime`（RFC 3339）、`mode`（`0o0000..=0o7777`）、可选 `uid`/`gid`、`symlink_target`（仅 `kind='symlink'` 允许）；拒绝 `xattr`/`acl`/`hardlink` 等未知字段。
- **版本**：替换实体 Blob 在同事务内单调递增追加 `entity_versions`；仅更新元数据不追加版本；历史版本 `blob_hash` 计入 GC 活跃集合。
- **判环**：写入关系前在同事务内以 `WITH RECURSIVE` 检测 `parent_id -> child_id` 是否成环，成环拒绝并回滚。
- **向量与检索**：不内置假向量/嵌入生成，向量由外部经 `snow ai set-vec` 导入。写入与查询均校验非空、全有限值、非零 L2 范数并做 **L2 归一化**。支持可选 `[ai].embedding_dim` 强制维度校验；加载合法 `sqlite-vec` 扩展后按配置维度或首次写入向量维度动态建 `vec0` 虚表；已有 `ai_semantics_vec` 且维度不匹配时直接报错拒绝写入（绝不静默删表），须显式执行 `snow ai rebuild-vec [--dim N]` 重建；`vec0` 异常或数据损坏时记录告警日志；未配置扩展或加载失败时回退精确余弦（`exact-cosine`）；若已存在非虚表 `ai_semantics_vec` 则拒绝使用并告警回退。`snow ai clear` 在同事务内一并清理 `ai_semantics`、`ai_semantics_embeddings` 与 `ai_semantics_vec`。

## 4. 入库与监听（`snow ingest` / `snow watch`）

- **dropzone**（Syncthing `Send & Receive`）：
  1. 扫描文件与 symlink（不跟随），跳过忽略规则与 `mtime` 未满 `cooldown_secs`（默认 10，可为 0）的条目，记录 `SourceFingerprint(dev, ino, size, mtime)`。
  2. 计算 SHA-256，`lstat` 快速去重，新文件 reflink 或单趟复制写入 `staging/` → `chmod 444` → 原子落盘 `blobs/`。
  3. 达批次阈值（默认 `500` 文件或 `128 MiB`，均 `>= 1`）执行一次 `syncfs` + 单事务写 SQLite。
  4. 批次提交持久化后，立即在源父目录 fd 上经 `openat(O_RDONLY|O_NOFOLLOW)` + `fstat` 复核 `(dev, ino, size, mtime)`，完全一致直接 `unlinkat` 删除本批源文件（不在监听目录生成任何临时/隔离文件），避免中途失败导致前几批下轮重复入库；扫描结束用 dirfd 安全清理空子目录（不跟随 symlink、不删忽略目录）。
  5. 本轮扫描有入库变更时，于扫描结束执行一次 `materialize_tree`（单次 `LEFT JOIN` 查询，零 N+1）。
- **mirror**（Syncthing `Receive Only`）：以 `mirror_state` 跳过 `(size, mtime)` 未变文件，reflink/copy 入库，仅在本轮存在实际入库变更时于扫描末尾触发一次 `materialize_tree`（零变更轮询不触碰 `views/`）；**绝不修改、chmod、hardlink 或删除源文件**。
- **忽略规则**：任意路径段命中前缀 `.syncthing.` / `~syncthing~` / `._` 或精确名 `.stfolder` / `.stignore` / `.stversions` / `.DS_Store`（大小写敏感）或 `Thumbs.db`（ASCII 大小写不敏感）即跳过且不删除。
- **`snow watch`**：按 `poll_interval_secs`（默认 5，`>= 1`）轮询，收到 `Ctrl+C` 完成当前批次后优雅退出。

## 5. 本地增量投影（`snow materialize`）

- **规则**：单次 SQL `LEFT JOIN` 查出整树条目与实体；`file` 硬链接到 `blobs/`（同 `(dev, ino)` 记 `unchanged`）；`group`/空目录（`entity_id IS NULL`）/隐式父目录建真实目录；`symlink` 还原 `symlink_target`（不跟随，支持悬空链接）。
- **替换与冲突**：
  - 阶段顺序：先自底向上清理不在期望树中的失效文件/symlink 与空目录，再自顶向下创建目录，最后原子替换文件硬链接与 symlink，避免旧目录因残留已删除投影子项导致目录变文件假死锁。
  - 变更条目在同父目录创建临时硬链接/软链接后 `renameat` 原子替换。
  - 磁盘父路径为普通文件/其他非目录且期望为目录时，经 dirfd `unlinkat + mkdirat` 安全替换；**symlink 父路径始终 fail-closed**。
  - 期望为文件或 symlink 但磁盘上是含未托管文件（`nlink <= 1`）的非空目录时 fail-closed 并保留目录内容；空目录或仅含旧投影硬链接/symlink 的目录可安全清理并替换。
  - 不带 `--tree` 时清理已删除树在 `views/` 下的目录（若 `views/{deleted_tree}` 为 symlink 仅 unlink 链接本身不跟随）。
- **`--dry-run`**：完整预检与 diff 统计，零文件系统写入。输出：`materialize dry_run=... linked=... unchanged=... unlinked=... dirs_created=... dirs_removed=... symlinks_updated=...`。

## 6. GC 与导出

- **GC（`snow gc`）**：仅显式触发；`[gc].enabled = false` 时跳过。开启时先执行 `materialize_all`（`--dry-run` 同步 dry-run），投影失败即中止 GC。随后按需（`--prune-orphans`）清理孤儿实体（不在 `tree_entries` 与 `entity_relations`，宽限期 `orphan_grace_secs` 默认 7 天，以摘除引用时刷新的 `entities.updated_at` 判定，避免老文件刚摘树即被误删），再删除未被 `entities ∪ entity_versions` 引用且 `mtime` 超宽限期的孤儿 Blob 与超 `staging_grace_secs`（默认 7 天）的 `staging/` 普通文件，并同步删除 SQLite 中对应已清盘失效 Blob 的 `blobs` 与 `mirror_state` 记录（防止 Mirror 跳过重入库）。
- **导出（`snow export --tree <t> [--virtual-path <p>] --dest <dir>`）**：只读导出，优先 reflink 零拷贝（不做逐文件 `fsync`），在 `renameat` 前直接对临时文件 fd 调用 `fchmod`（仅还原 `0o0777`，严禁还原 `setuid`/`setgid`/`sticky` 位）与 `futimens`；还原 symlink 与空目录；写入前校验全部目标路径拒绝落入 `data_root/blobs/`（含经 symlink 逃逸），失败不留部分写入。

## 7. CLI 与配置

- 全局参数：`--config`、`--data-root`、`--sqlite-path`、`--sqlite-vec-path`、`--embedding-dim`、`--gc-enabled`、`--orphan-grace-secs`、`--staging-grace-secs`。已移除 `serve`、`--http-bind`、`SNOWSTOR_HTTP_BIND`、`ai embed`。
- 子命令：`migrate`、`ingest`、`watch`、`materialize`、`tree (create|list|ls|mount|rm-entry)`、`entity (get|update|replace|versions|link|unlink|relations)`、`export`、`gc`、`search`、`ai (pending|set|clear|set-vec|vec-search|rebuild-vec)`。`search`/`vec-search` 的 `limit` 默认 50，钳制到 `1..=200`。
- 配置优先级：`CLI > 环境变量 > TOML > 默认值`。

## 8. 测试目标与已知限制

- 测试目标（对齐 `flake.nix` `cargoTestFlags`）：`--lib` + `tests/{fs_gc_tests,db_tests,ingest_tests,cli_tests}.rs`（共享夹具 `tests/common/mod.rs`）。验证命令：`nix develop . -c cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`（严禁 `nix develop path:.`）。
- **已知限制**：(1) 不兼容旧 v0.1 数据，不做迁移；(2) 本地测试未端到端加载真实 `sqlite-vec .so`（覆盖无效路径告警、精确余弦回退及非虚表 `ai_semantics_vec` 拒绝）；(3) `snow export` 路径守卫不防御 root 级 `bind mount` 挂载绕过。
