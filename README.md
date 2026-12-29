# SnowStor

纯本地冷数据归档 CLI（二进制名 `snow`）。入库文件按 SHA-256 去重存成只读 blob，目录树、版本和元数据全放在一个 SQLite（建议放 NVMe）里，再通过同盘硬链接在 `views/` 下投出普通的只读目录树。

SnowStor 不开任何网络端口，也不做同步和鉴权——远程收文件交给 Syncthing，对外只读浏览直接拿 Caddy、dufs 或 rclone 挂 `views/<tree>/`。不兼容旧版 v0.1（旧实现留在 tag `v0.1.0`），请从空目录开始。

```text
Syncthing (dropzone / mirror) ──▶ snow ingest / watch ──▶ blobs/ + SQLite
                                          │
                                          ▼ (同盘硬链接)
                                   views/<tree>/ ──▶ Caddy / dufs / rclone
```

## 上手

```bash
nix develop .                       # 别用 nix develop path:.
cargo build --release
```

写一份 `snowstor.toml`（用 `--config` 或 `SNOWSTOR_CONFIG` 指定；严格校验字段，拼错直接报错）：

```toml
[paths]
data_root = "/srv/snowstor-data"
sqlite_path = "/nvme/snowstor/catalog.sqlite" # 省略则默认 <data_root>/snowstor.sqlite

[[sources]]
id = "inbox"
tree = "main"
path = "/srv/snowstor-dropzone"
mode = "dropzone" # 省略默认只读 mirror；删源文件必须显式写 dropzone
```

初始化并启动：

```bash
snow --config snowstor.toml migrate          # 建库并绑定仓库身份
snow --config snowstor.toml tree create main # 每个 source 对应的 tree 需先建好
snow --config snowstor.toml ingest           # 扫描入库并刷新 views/
snow --config snowstor.toml watch            # 常驻轮询（默认 5s，Ctrl+C 优雅退出）
```

其他常用命令见 `snow --help`：重投视图用 `snow materialize [--tree main] [--dry-run]`，清理孤儿用 `snow gc [--prune-orphans] [--dry-run]`（默认 7 天宽限期），还原目录用 `snow export --tree main --dest /srv/restore/main`（目标必须是不存在的新目录，属主还原需 root），检索和外部向量导入用 `snow search` / `snow ai`。

## 目录与约束

```text
<data_root>/
├── .snowstor-store-id              # 与 SQLite store_meta 双向绑定，防库盘错配
├── blobs/<hh>/<hh>/sha256-<hex>    # 0444 只读 blob，永不覆盖
├── staging/                        # 同盘临时区，写完原子 rename
└── views/<tree>/                   # 同盘硬链接视图，程序独占，删了可随时重投
```

`blobs/`、`staging/`、`views/` 必须在同一块文件系统上，跨盘直接报错，绝不降级成复制。入库对源文件优先 reflink、否则流式拷贝，绝不硬链接源文件；`mirror` 模式绝不改删源目录，`dropzone` 模式会在批次 `syncfs` 并提交 SQLite、再核对源文件没变且目标 blob 完好之后才删源。

配置优先级为 `CLI > SNOWSTOR_* 环境变量 > TOML > 默认值`，源目录之间及受管目录之间禁止重叠。所有命令通过 `data_root` 协作 `flock` 串行化（`watch` 休眠时放锁）。备份时将 SQLite（用 `.backup` / `VACUUM INTO`，或停服连同 `-wal`/`-shm` 一起拷）和 `blobs/` 成对备走即可，`views/` 随时能靠 `snow materialize` 重建。

## 边界与 Roadmap

Rust 核心只做内容寻址和 SQLite 账本，不塞 FFmpeg、OCR/ASR、LLM SDK 或插件框架，也不再往核心库里加 AI 标注表。对外只留 `watch`/`ingest`、`export`、`tree dump`/`tree patch`、`merge` 和只读 `blobs/` 这几个接口，外部脚本和 AI 都从这进出，不碰核心内部。

### 1. 补齐核心命令

- [x] `watch` / `ingest`：扫描入库、内容寻址落盘
- [x] `export`：无损还原 `uid`/`gid`/`mode`、纳秒级 `mtime` 和软链接
- [ ] `snow tree dump <tree> [--prefix] [--max-depth]`：按路径顺序导 JSONL（`path`/`kind`/`sha256`/`size`/`target`/`attrs`，可只导目录骨架），配合只读 `blobs/` 给外部工具零拷贝直读
- [ ] `snow tree patch <tree> [patch.jsonl] [--dry-run]`：单事务批量 `put`/`del`，校验 `sha256`、拦文件/目录冲突、补齐父目录；`op` 默认 `put` 且忽略 `size` 等多余字段，`tree dump | tree patch` 可直接管道搬树
- [ ] `snow merge <remote.sqlite>`：用 SQLite `ATTACH DATABASE` 直接合库；`blobs` 按 `sha256` 去重，同路径异哈希时 `mtime` 新的占原位、旧的改名为 `<stem>.conflict-<node><ext>`，不静默丢文件

### 2. 多节点同步与客户端投递

- [ ] 先不停机用 `rsync -a --ignore-existing` 双向合并 `blobs/`，内容寻址天然无冲突
- [ ] 合账本不写操作日志、不维护游标：两边短暂停掉 `snow watch`，把对端 SQLite 拉到主节点跑 `snow merge`，再把合好的库原子推回并恢复服务
- [ ] 客户端用 Syncthing 单向发到最近节点（Send-Only -> Receive-Only），只往 `inbox`（服务端 `/srv/incoming/<device>/`）写；`snow watch` 走只读 `mirror` 模式不删源，客户端删旧文件时自动腾出服务端空间

### 3. 外部特征提取与 AI 整理

- [ ] 文件入库、HDD 唤醒时顺手跑一次本地提取（ExifTool / ffprobe / RapidOCR / FunASR / faster-whisper / 本地小 VLM），纯文本摘要单独存到 NVMe 特征库，原始图视频不出内网
- [ ] 整理目录时只读 `tree dump` 和 NVMe 特征库，不用唤醒 HDD；先定目录骨架和规则，再分批吐出 `patch.jsonl` 写回，避开上下文长度限制
- [ ] 写薄插件 `dsh-plugin-snowstor`（Cordis）把 `tree dump`、特征查询和 `tree patch` 接给免费文本模型处理脱敏摘要，最后 5% 拿不准的文件走 `dsh` 的 IM 桥（QQ / Telegram 等）异步汇总让人确认

## 开发与详细规格

测试与检查在 `nix develop .` 下执行 `cargo fmt -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`。完整规格、环境变量、忽略规则和已知限制见 [`docs/SPEC.md`](docs/SPEC.md)。
