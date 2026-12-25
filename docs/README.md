# SnowStor（暂定名）

> 状态：**v0.1 核心底座已实现**（实现契约见 `docs/SPEC-v0.1.md`，SeaweedFS 部署与备份参考模板见 `docs/DEPLOYMENT-SEAWEEDFS.md`）；**Phase 2+ / v0.2 规划特性仍为后置、尚未实现**。数据模型参考 Nix Store。

基于对象存储的个人**冷数据归档**与数据湖管理系统：**原始数据与逻辑视图分离**，同一份内容可挂入多套目录树浏览，无需移动或复制原始数据。优先考虑生态兼容、AI 辅助开发效率与可维护性（不以极致性能为首要目标）；首个落地场景为 AZ1 / AZ2 NAS 全量数据迁移与后续索引维护。

---

## 1. 核心原则

- **冷归档定位与介质隔离**：不做动态冷热分层搬运。所有元数据、数据库、索引与向量库固定落盘 **NVMe Mirror**，彻底不碰机械盘；冷数据本体直落单盘直通的 **SATA HDD**（不做底层 RAID，由 SeaweedFS 层或跨站复制承担冗余）。
- **存看分离**：数据扁平化存于标准 S3，物理路径不表达分类；多套目录树视图共享底层对象，并完整保留迁移前的原始目录结构（支持整树/子树导出 `snow export --tree ... [--virtual-path ...]`、恢复与增量维护，以及按需载入本地 SQLite 的跨树反查）。
- **Nix Store 模型**：以不可拆分、不可变的逻辑实体（单文件、目录、软件、游戏、工程等）为存储单位，支持引用关系、Closure、内容寻址与 **Snow Flake** 固定版本入口。
- **复用生态**：存储走标准 S3（不自研分布式存储与 FUSE）；**同机部署假设**下通过本机 loopback HTTP 访问 SeaweedFS，便于流式扫包且不耦合底层 volume 文件。
- **系统迁就人**：入库关键路径不强制人工写备注或预先传清单，支持先无脑上传再异步分类。
- **先底座后索引**：核心存储与派生语义彻底解耦，语义索引、自动分类和异步标注作为可插拔旁路演进。

---

## 2. 总体架构

```mermaid
flowchart TB
    CLI["Snow CLI（当前主力）"]
    RO["WebDAV / rclone mount（后续可选·只读）"]

    subgraph IO["数据输入输出层"]
        API["专用 HTTP/RPC API · tree_id / generation"]
    end

    subgraph Core["序列化与模型层"]
        SER["FS Tree 序列化 / Snow Flake 管理 / 导入导出"]
        OBJ["Snow Store · Merkle DAG（Manifest + Blob）"]
    end

    subgraph NVMe["NVMe Mirror（所有元数据、数据库与索引，不碰 HDD）"]
        DB["SnowStor 旁路 SQLite"]
        PG["SeaweedFS Filer PostgreSQL"]
        S3M["SeaweedFS S3 (meta/ 与 .idx)：Manifest / FS Tree / Snow Flake"]
        VEC["SeaweedFS S3 Vector Buckets (weed-vector)"]
    end

    subgraph HDD["SATA HDD 池（单盘直通 SeaweedFS，无 RAID）"]
        S3B["SeaweedFS S3 (blobs/ 与 .uploads)：冷数据裸文件本体"]
    end

    CLI <--> API
    RO -. 只读 .-> API
    API <-->|内部接口| SER
    SER <--> OBJ
    SER <-->|loopback S3 API| S3M
    OBJ <-->|loopback S3 API| S3M
    OBJ <-->|loopback S3 API| S3B
    DB -. 仅按 Snow Path 外挂 .-> OBJ
    DB <-->|S3 Vectors API| VEC
    PG -. Filer 元数据 .-> S3M
    PG -. Filer 元数据 .-> S3B
```

| 层级 | 核心职责与落盘边界 |
| --- | --- |
| **输入输出层** | **专用 HTTP/RPC API**（当前主力）服务于 **Snow CLI**，支持完整扩展元数据与分阶段提交（上传 Blob → 提交 Manifest → 更新 `FS Tree` / `Snow Flake`），请求显式携带 `tree_id` / `generation`，经内部接口调用序列化层。<br>*后置只读适配*：第三方 WebDAV（RFC 4918，`GET`/`PROPFIND`，独立 XML Namespace，不保证扩展元数据无损往返）与 `rclone mount` 仅作为后续可选只读浏览出口。 |
| **序列化层** | 负责多套 `FS Tree`（`tree1`, `tree2`…）的序列化/还原、版本演进与导入导出（含整树/子树导出 `snow export --tree ... [--virtual-path ...]` 与祖先级联派生快照），并维护全局 `Snow Flake`；权威快照与 `Snow Flake` 经 S3 落盘于 NVMe Mirror 卷。 |
| **存储层（SeaweedFS）** | 统一提供标准 S3 对象存储与 S3 Vector Buckets，**不做动态分层**，按路径前缀静态固定介质：<br>· **NVMe Mirror**：Filer PostgreSQL、Volume `.idx`、`/buckets/<bucket>/meta/`（Manifest / `FS Tree` / `Snow Flake`）、`weed-vector` 向量索引。<br>· **SATA HDD（单盘直通，无 RAID）**：`/buckets/<bucket>/blobs/`（归档文件纯字节流）及 `.uploads`（流式上传分片暂存，大文件不落本机 NVMe `/tmp`，逐片校验，并发 GC 保护活跃上传）。 |
| **旁路语义与检索层** | 独立外挂（**不写回核心对象、不参与 Digest、不参与 GC**）：结构化线索、原始描述、已提交 `Snow Path` 与按需载入的跨树反查缓存直写 **NVMe Mirror 上的本地 SQLite**（`POST /v1/sidecar/trees/cache` 允许显式缓存指定 `tree_key`；`GET /v1/sidecar/trees/lookup/{snow_path}` 始终在协调锁下按当前活跃 `Snow Flake` 权威核对并清理过期行，严格仅返回当前活跃挂树；Flake 变更/GC 后的缓存清理为有界可取消后台任务上的 best-effort 维护）；语义向量召回走 **NVMe 上的 SeaweedFS S3 Vector Buckets**。 |

> 注：`Store`、`Object`、`References`、`Closure` 均属数据模型概念，而非独立服务。

---

## 3. 数据模型

```mermaid
flowchart LR
    FLAKE["Snow Flake<br/>(唯一可变根入口 · meta/)"]

    subgraph Trees["FS Tree · 不可变扁平路径表 (meta/)"]
        TA["Tree: main"]
        TB["Tree: by-year"]
    end

    subgraph Store["Snow Store · 无环 DAG (meta/)"]
        OA["Manifest A"]
        OB["Manifest B"]
        OC["Manifest C<br/>(未分类直 pin)"]
        OA -->|References| OB
    end

    BLOBS["S3 Blobs (blobs/ · SATA HDD)<br/>裸文件纯字节流"]

    FLAKE -->|pin 快照| TA
    FLAKE -->|pin 快照| TB
    FLAKE -->|直 pin 对象| OC
    TA -. Snow Path .-> OA
    TB -. Snow Path .-> OB
    OA --> BLOBS
    OB --> BLOBS
    OC --> BLOBS
```

### 3.1 核心实体（已定型）

| 实体 | 物理落盘与结构 | 关键规则 |
| --- | --- | --- |
| **Blob** | 单个文件的纯字节流，存于 S3 `blobs/`（SATA HDD） | 键名仅由纯字节哈希决定（带算法前缀），实现跨元数据底层去重与单文件流式读取。 |
| **Snow Path** | `算法前缀 Digest` + `Name` | 键名带算法前缀（如 `sha256-<hex>` 或 `sha256/<hex>`，避开 `:` 兼容 URL/Shell/路径，便于将来换 BLAKE3 或应对密码学碰撞）；不拼字节长度（大小记于 Manifest）。 |
| **Snow Object (Manifest)** | 规范化序列化的不可变清单，存于 S3 `meta/`（NVMe Mirror） | 不可拆分、不可变；包含 `Contents`（相对路径 → Blob 哈希 + 文件元数据）、`References`（相对路径 → 子 `Snow Path`，无环可共享）、`Metadata`（UID/GID、Unix Mode、Timestamps、xattr、ACL、符号/硬链接）。三者共同算 Digest；内部增改文件时派生新对象，若有父 `References` 则经 `POST /v1/objects/{snow_path}/derive`（CLI `snow derive`）逐级派生祖先至对应 `FS Tree` 并更新 `Snow Flake`。 |
| **FS Tree** | 排序后的扁平路径表（JSONL，可选 `zstd` 压缩），存于 S3 `meta/`（NVMe Mirror） | 不可变目录树快照：首行记录 `ID, Name, Parent ID, Timestamp`，其余每行一条按路径字典序排列的 `[虚拟路径, Snow Path]`。无嵌套目录节点，天然确定性哈希且易于 `diff`；由既有快照推进或祖先级联派生时，`Parent ID` 指向前驱快照键（`TreeKey`）形成可追溯链；高频跨树反查时可按需载入本地 SQLite 查询缓存（支持显式缓存指定 `tree_key`；查询严格仅返回当前活跃挂树，并在协调锁下按当前活跃 `Snow Flake` 权威核对清理；变更/GC 后清理为 best-effort 后台任务）。 |
| **Snow Flake** | 极小的全局可变锁文件（参考 Nix Flake，如 `meta/snow.flake`） | **放弃 S3 多对象级原子事务**：新 Blob / Manifest / `FS Tree` 传完后，仅原子替换 `Snow Flake` 即生效。可同时 pin 多套活跃 `FS Tree` 快照（含需保留的历史版）以及刚上传、尚未归入任何目录树的单个 `Snow Object`。 |
| **Referrers / Closure** | `Set of Snow Path` | 反向引用 / 传递闭包；按需派生计算或缓存，不作独立事实存储。 |

### 3.2 去重边界

- **Blob 层去重**：依赖 S3 写入键名规则（常规 S3/SeaweedFS 不会自动合并不同键名但内容相同的对象），相同纯字节文件自然去重。
- **`Snow Object` 层不去重**：元数据或打包方式不同即生成独立 Manifest。
- **跨时间快照不去重**：不同时间点的打包快照（如数据库 `.tar`/`.zip`）视为不同对象，不做跨时间去重。

### 3.3 旁路语义与检索存储（全在 NVMe Mirror）

全部通过 `Snow Path` 外挂，**不写入 `Snow Object.Metadata`、不参与 Digest**，避免改 Prompt 或换模型触发 `Snow Path` 变更与级联更新：

- **SnowStor 本地 SQLite（NVMe Mirror）**：
  - *入库被动线索（v0.1 无感采集）*：来源主机、打包/上传前的原始绝对路径、文件 `mtime` 范围、上传时间、总大小（防异机/异时导入影响对象哈希）。
  - *派生文本与状态（Phase 2+）*：LLM 生成的描述、标签、置信度、已提取原始文本清单/小样本缓存、人工确认状态（待处理 / 低置信度 / 已忽略 `ignored`）。
- **SeaweedFS S3 Vector Buckets（NVMe Mirror，Phase 2+）**：
  - 存放文本描述对应的向量嵌入及基础过滤元数据（绑定 `Snow Path`），直接提供高速向量召回，减少查询期 LLM token 消耗；换 Embedding 模型时基于 SQLite 中的原始描述重刷向量桶即可。

---

## 4. 安全、防断电、校验与检索策略

- **GC 安全（Mark-and-Sweep）**
  - Blob、Manifest、`FS Tree` 与 `Snow Flake` 全量存 S3，保证桶自描述、灾备可重建。
  - GC **仅**以全局 `Snow Flake` 为唯一根入口，根并集包含当前活跃 `Snow Flake` 与保留窗口内全部历史副本，对所有被 pin 的 `FS Tree` 快照及直 pin `Snow Object` 取引用**并集**，沿 `References` 与 Blob 引用闭包做标记清除；不依赖旁路 SQLite 或向量库。
  - 首次归档准入（首个 Blob/Manifest/`FS Tree` 写入）会在全新空归档中显式初始化 generation 0 的 `meta/snow.flake`，因此即使历史副本全部缺失也能无歧义地发现主索引缺失。主索引 `meta/snow.flake` 缺失且存在任意归档数据或历史（`blobs/`、`meta/objects/`、`meta/trees/`、`meta/flake-history/`）时，读/查询、写/变更、GC 与巡检全部 fail-closed（HTTP API 返回 HTTP 500 错误码 `missing_active_flake`），不会把归档误判为空；仅真正未初始化且完全为空的归档按 generation 0 处理。默认 GC 在主索引缺失且存在归档数据时同样 fail-closed，除非显式传入 `allow_empty_root: true` 覆盖。
  - 引入**上传宽限期（Grace Period）**，防止刚上传、尚未写入 `Snow Flake` 的对象（含中断上传的半成品与 SATA HDD `.uploads/` 分片暂存）被并发 GC 误删。
- **防断电坏库与单盘冗余**
  - **SeaweedFS 层**：归档桶路径开启 `-fsync=true`（冷归档写频极低，刷盘开销可忽略）；Filer PostgreSQL（NVMe Mirror）开启 `synchronous_commit=on` 并定时执行 `filer.meta.backup`。
  - **状态与指针兜底**：本地 SQLite（NVMe Mirror）启用 WAL + `synchronous=FULL` 并定时备份；每次更新 `Snow Flake` 时顺手保留最近 N 版带版本号的不可变历史副本，防最新指针异常。
  - **SATA 无 RAID 冗余边界**：单盘直通不做底层 RAID，盘损容错完全交由 SeaweedFS 层（盘间 Replication / EC 编码或跨站点复制，具体方案见第 6 节）。
- **完整性与防误覆写**（防上传中断、bug、传输损坏与 bit rot，而非防随机碰撞）
  - 写入尽量开 S3 校验和头；若当前 SeaweedFS 版本支持，不可变对象启用条件写入（`If-None-Match: *`）防误覆写，`Snow Flake` 通过单写者或 ETag 条件替换（`If-Match`）防并发覆盖。
  - 读出导出或后台巡检时核对 `实际字节哈希 == 键名哈希段`（排除算法前缀及 `Name` 后缀；Manifest 与 `FS Tree` 的 Digest 均定义为规范化序列化后的落盘字节哈希）。
  - **不做** SHA-256 随机碰撞过度防御（不拉回做逐字节 diff、不算双哈希）。
- **语义检索默认路线（Phase 2+）**
  - 低成本文本 LLM 生成客观描述 → 文本 Embedding 写入 **SeaweedFS S3 Vector Buckets（NVMe）** 做低延迟、低 token 向量召回（可结合元数据过滤）；精确文件名/关键词查找辅以本地 SQLite 结构化查询或 FTS5 兜底，多模态模型降为纯无信息图片孤岛的可选兜底。

---

## 5. 阶段边界

| 阶段 | 范围 |
| --- | --- |
| **v0.1 必做（底座）** | S3 接入（算法前缀键名、校验和、条件防覆写、读出哈希校验，区分 `meta/` 与 `blobs/` 前缀）；Blob + Manifest 分层存储、扁平 JSONL `FS Tree`、`Snow Flake` 全局根入口及历史版本保留；流式上传 SATA HDD `.uploads/` 分片暂存（大文件不落本机 NVMe `/tmp`，逐片校验，并发 GC 保护活跃上传）；最小专用 HTTP/RPC API；`Snow CLI` 基础导入/导出（含整树/子树导出 `snow export --tree ... [--virtual-path ...]`）、Flake pin 与快照推进；祖先级联派生（`POST /v1/objects/{snow_path}/derive`、`snow derive`，新 `FS Tree` 快照 `Parent ID` 指向前驱快照键形成可追溯链）；安全 Mark-and-Sweep GC（`Snow Flake` 根并集 + 宽限期 + 引用闭包）。 |
| **v0.1 仅预留口子** | CLI 无感采集被动线索写入 NVMe Mirror 上的本地 SQLite；持久化已提交 `Snow Path` 与按需载入的跨树反查缓存（查询严格仅返回当前活跃挂树并在协调锁下权威核对清理；支持显式缓存指定 `tree_key`；变更/GC 后清理为有界可取消后台任务上的 best-effort 维护），后续待办队列直接取 `当前存活 Snow Path − 已处理集合`（排除已 GC 对象防 404，不引入 MQ）；预留旁路状态概念与 S3 Vector Buckets 接入位。 |
| **Phase 2+（明确后置）** | 零人工只读探查 Agent + `libarchive`/`bsdtar` 本机 loopback 流式扫包（不按格式写适配器、不直读盘）；文本 Embedding + SeaweedFS S3 Vector Buckets 语义召回；廉价文本化旁路（轻量 OCR、GeoNames 离线 GPS、Whisper 抽样转写）与纯图孤岛 Contact Sheet 拼图 VLM 兜底；新归档包优化（`.tar.zst` 头置/旁路清单、ZIP64、SquashFS；存量 `.tar.gz`/`.tar.zst` 不变）；异步 Human-in-the-Loop（如 Matrix 机器人低频发选择题，支持 `skip`/`ignored`）；可选只读 WebDAV / `rclone mount`。 |

---

## 6. 尚待确定（仅生产部署实机策略）

> v0.1 编码细则（专用 API 与并发控制、序列化与编码规范、旁路 SQLite 表结构等）已于 `docs/SPEC-v0.1.md` 冻结并实现；SeaweedFS 部署与备份参考模板见 `docs/DEPLOYMENT-SEAWEEDFS.md`。本节仅保留需按实际生产硬件敲定的部署实机策略。

1. **SeaweedFS 特性与 SATA 无 RAID 冗余策略**：按实际部署版本确认对 S3 校验和头、条件写入（`If-None-Match` / `If-Match`）及 `weed-vector` 的支持情况；敲定 SATA 单盘直通下的 SeaweedFS 冗余策略（盘间 Replication / EC 编码 / 跨站点复制）与 `fs.configure` 前缀路由规则（含 `.uploads` 落盘位置）。
2. **生命周期与备份策略**：按实际硬件与数据规模敲定 GC 宽限期时长、后台哈希巡检频率、`Snow Flake` 与历史 `FS Tree` 快照的保留版数，以及 Filer PostgreSQL 与本地 SQLite 的定时备份目标。