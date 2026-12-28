# SnowStor 核心代码地图（10 分钟看懂程序怎么动硬盘）

> 不懂 Rust 语法也能直接顺着这张图看懂：SnowStor 的每次硬盘写入和删除都严格卡在固定顺序里，先落盘、再记账、最后才动源文件或视图。

## 1. 硬盘上只有这 5 块地方会被程序碰到

```text
<data_root>/
├── .snowstor-store-id             # 数据盘暗号（与 SQLite 里的 store_meta 成对匹配）
├── staging/                       # 临时暂存区（新文件先写这里、验完 SHA-256 再原子移走）
├── blobs/aa/bb/sha256-...         # 不可变只读正文仓库（权限 0444，只增不改，只由 gc 删除）
├── views/{tree}/...               # 只读硬链接视图（指向 blobs/，随时可删可重建）
└── snowstor.sqlite                # 唯一账本（可单独放在 NVMe 盘；记录实体、版本、树、Mirror 状态）
```

**共同门禁（所有命令先过这里）**
`src/cli.rs::run` → `load_config`（校验配置与目录不重叠）→ `src/store.rs::Store::open_paths`：
1. 锚定 `data_root` 目录句柄并上进程锁 `flock`（写命令独占 `LOCK_EX`，读命令/`--dry-run` 共享 `LOCK_SH`）。
2. 只有 `snow migrate`（`OpenMode::Init`）能建新库并成对写入暗号；普通命令遇到缺库或暗号不匹配直接停手。

---

## 2. 主线一：`ingest` / `watch`（收文件 → 落盘 → 写库 → 删源 → 刷视图）

```text
src/cli.rs::run_ingest / run_watch（watch 每轮拿锁，休眠时释放锁并用 SignalPipe 等 Ctrl+C）
 └─▶ src/ingest.rs::ingest_all_with_stop → ingest_source_inner
      ├─ 1. 扫源目录（不跟软链、跳过忽略文件与未过冷却期的文件）
      │     └─▶ src/ingest/scan.rs::scan_source
      ├─ 2. 逐条入库并攒批
      │     └─▶ src/ingest.rs::IngestRun::process_entry
      │          ├─ Mirror 没变直接跳过（should_skip_mirror：同时确认 Blob 仍在盘上）
      │          ├─ 单次 O_NOFOLLOW 打开源，读前读后复核内核指纹 + 算 SHA-256
      │          └─ 落盘只读正文：src/fs.rs::BlobStore::ingest_open_file → stage_and_publish
      │               ├─ 已存在：直接去重（Dropzone 删源前会重读校验旧 Blob 没坏）
      │               └─ 新内容：staging/ 建 0600 临时文件(挂 StagingGuard) → FICLONE 或流式复制
      │                          → 复核 SHA-256 → fchmod 0444 → renameat2(RENAME_NOREPLACE) 进 blobs/
      ├─ 3. 满批次或扫描结束，原子提交
      │     └─▶ src/ingest.rs::IngestRun::flush_batch
      │          ├─ ① src/fs.rs::BlobStore::syncfs（整盘刷 blobs/ 所在挂载点）
      │          ├─ ② src/db/entities.rs::MetaDb::ingest_batch（单事务写实体/版本/树/线索/Mirror）
      │          └─ ③ 仅 Dropzone：src/ingest.rs::unlink_source_if_unchanged
      │               （再查一次指纹/软链目标完全没变，才用 unlinkat 删源文件；有变化立刻保留告警）
      ├─ 4. 仅 Dropzone 清理本轮确认过的空子目录：src/ingest.rs::cleanup_scanned_dirs
      └─ 5. 本轮有变更时，刷新所有受影响的树（含多树共享实体）：src/materialize.rs::materialize_tree
```

**断电/报错边界**：`syncfs` 或 SQLite 事务失败时源文件一个不删；事务提交后若视图投影失败，数据已安全落盘入库，重跑 `snow materialize` 即可。

---

## 3. 主线二：`materialize`（把数据库目录树投成 `views/` 真实文件夹）

```text
src/cli.rs::run_materialize（--dry-run 走只读共享锁，真跑走排他写锁）
 └─▶ src/materialize.rs::materialize → materialize_tree / materialize_all
      ├─ 1. 单次 LEFT JOIN 读出整棵树蓝图并验拓扑：src/db/trees.rs::MetaDb::load_tree_plan
      ├─ 2. 确认 views/ 与 blobs/ 同盘（跨盘 EXDEV 绝不复制）：ensure_views_root
      ├─ 3. 全量预检 + 差异规划（纯只读，零写入）：plan_tree
      │     ├─ 先把树里每个文件对应的 Blob 全 stat 一遍（绝不先删旧视图再发现缺 Blob）
      │     ├─ 扫磁盘 views/{tree}/：父路径或期望目录是软链立刻报错
      │     └─ 期望文件撞上已有目录时，检查后代只要混有未托管文件（nlink <= 1）立刻报错保护
      ├─ 4. 非 dry-run 时按三阶段落盘：apply_tree
      │     ├─ 阶段 1（自底向上）：删多余旧文件、软链与空目录（遇到权限错绝不吞错）
      │     ├─ 阶段 2（自顶向下）：建缺失目录（原地是非软链普通文件则删后再建）
      │     └─ 阶段 3（原子替换）：replace_leaf → 同父目录建临时 hardlinkat/symlinkat → renameat 瞬间顶掉
      └─ 5. 全量投影末尾清理已从数据库删掉的旧树目录：cleanup_deleted_trees（软链只删链接本身）
```

**断电/报错边界**：预检失败零写入；`apply_tree` 中途断电只影响可重建的 `views/`，绝不伤 `blobs/` 和 SQLite，重跑即可修平。

---

## 4. 主线三：`gc`（先投影 → 算清单 → 删孤儿实体/Blob/暂存 → 对账）

```text
src/cli.rs::run_gc（--dry-run 走只读共享锁，真跑走排他写锁）
 └─▶ src/gc.rs::run_gc_with_db
      ├─ 1. 生成精确计划（dry-run 到这里直接返回）：plan_gc
      │     ├─ ① 先跑全树投影 src/materialize.rs::materialize_all（投影失败立刻中止 GC，什么都不删）
      │     ├─ ② 查活跃集合：开启 --prune-orphans 时先筛超期孤儿实体（list_eligible_orphan_entities），
      │     │    再扣除它们（含历史版本）的引用算出精确活跃 Blob（active_blob_hashes_excluding_entities）
      │     └─ ③ 固定目录句柄扫描 blobs/（scan_blobs）与 staging/（scan_staging），挑出超期孤儿文件
      └─ 2. 非 dry-run 按同一份计划执行：apply_gc → apply_plan
            ├─ ① 删 SQLite 孤儿实体（delete_entities_by_ids，外键级联清版本和 AI 记录）
            ├─ ② 逐个物理删盘：delete_blob_files → delete_one_blob（unlinkat 删文件并顺手清空分片目录）
            │      └─ 若半路报 I/O 错：abort_delete 先把已删盘的 Blob 在 SQLite 销账再抛错
            ├─ ③ 把已删盘的 Blob 在 SQLite 销账（delete_unreferenced_blobs，级联清 mirror_state）
            └─ ④ 删除超期暂存文件：delete_stale_staging
```

**断电/报错边界**：永远保护当前实体与所有历史版本引用的 Blob；若极端断电造成盘上已删但库里还有残余，重跑 `snow gc` 遇 `NotFound` 同样会补完对账。

---

## 5. 按问题速查该翻哪个文件

| 你想搞清楚什么 | 直接看哪里 |
| --- | --- |
| 为什么拒绝启动 / 暗号怎么配对 / 锁怎么加 | `src/store.rs`（`open_paths`、`resolve_store_id`） |
| 为什么绝不跟软链 / Blob 怎么保证只读不覆盖 | `src/fs.rs`（`DIR_FLAGS`/`FILE_FLAGS`、`stage_and_publish`、`StagingGuard`） |
| 为什么 Dropzone 没删某个源文件 | `src/ingest.rs`（`unlink_source_if_unchanged`、`cleanup_scanned_dirs`） |
| 为什么投影报错拒绝覆盖目录或软链 | `src/materialize.rs`（`plan_tree`、`apply_tree`、`is_managed_entry`） |
| 为什么某个老 Blob 没被 GC 删掉 | `src/gc.rs`（`plan_gc`、`apply_plan`）+ `src/db/entities.rs` |
| `snow watch` 按 Ctrl+C 怎么做到不断批优雅退出 | `src/cli.rs`（`SignalPipe`、`run_watch`） |
