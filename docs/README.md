# Lake（暂定名）

> 状态：设计草稿（Draft）。尚未实现。数据模型以 Nix Store 为参考，等待进一步讨论与修订。

Lake 是一个基于对象存储的个人数据湖管理项目。它将原始数据与逻辑文件系统分离，使同一份数据能够通过多套目录树组织、浏览和访问，而无需反复移动或复制原始内容。

项目优先考虑生态兼容性、AI 辅助开发效率和可维护性，不以极致性能为首要目标。首个应用场景是现有 AZ1、AZ2 NAS 的全量数据迁移与后续索引维护。

## 1. 设计目标

- 原始数据扁平化存储，不以物理路径表达分类。
- 借鉴 Nix Store 的不可变对象、引用关系、Closure 和可变入口模型，支持内容寻址与数据去重。
- 支持文件、目录及具有完整内部结构的软件、游戏、工程项目等逻辑对象。
- 支持多套独立的树状索引；同一对象可出现在不同分类视图中。
- 完整保留迁移前的原始目录结构，并支持导出、恢复与增量维护。
- 通过标准 S3 接口访问存储，优先复用现有生态，不自行实现分布式存储引擎。

## 2. 总体架构

```mermaid
flowchart TB
    User["用户"]

    subgraph Input["数据输入输出层"]
        CLI["CLI / Python API<br/>反序列化输出遵循 fsspec 接口标准"]
    end

    subgraph Lake["序列化/反序列化层（Lake，自研）"]
        Functions["功能：多视图目录树 / 版本入口 / 导入 / 导出"]
        Model["序列化目标数据结构：Store / Object / References / Closure"]
        Functions <--> Model
    end

    subgraph Storage["标准存储接口（SeaweedFS）"]
        S3["S3：原始内容与权威索引"]
        Tables["S3 Tables：预留"]
    end

    User <--> CLI
    CLI <--> Functions
    Model <--> S3
    Lake -.-> Tables
```


```mermaid
flowchart TB
    User["用户"]

    subgraph Input["数据输入输出层 CLI / Python API"]
        fsspec["fsspec 接口标准"]
    end

    subgraph Lake["序列化层"]
        generation["多种分类视图/目录树版本控制"]
        fstree["目录树</br>tree1 tree2 ..."]
        importExport["导入 / 导出 目录树"]
        generation --> fstree
        generation <--> importExport
    end

    subgraph Storage["标准存储接口（SeaweedFS）"]
        S3["S3：原始内容与权威索引"]
        Tables["S3 Tables：预留"]
    end

    User <--> Input
    fsspec --> generation
    fstree --> S3
```


| 层级        | 职责                                                                                                                                           |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| 数据输入输出层   | 通过 CLI、Python API 接收外部数据及操作请求，将输入交给序列化/反序列化层，并向外部返回操作结果及反序列化后的数据。                                                                            |
| 序列化/反序列化层 | 负责将输入数据序列化为 Store、Object、References、Closure 等目标数据结构，并将其反序列化为可访问的文件及目录视图。反序列化的目标接口及返回数据结构参考 fsspec 的接口实现。提供多视图目录树、版本入口、导入、导出、迁移及恢复等功能。具体模型待定。 |
| 存储层       | 提供对象存储、持久化、磁盘分层及后续站点复制。                                                                                                                      |

数据输入输出层负责接收数据及请求、输出操作结果及反序列化后的数据，不定义或维护 Store 数据模型。多视图、版本及导入导出由序列化/反序列化层实现；Store、Object、References、Closure 等是序列化的目标数据结构，而不是与这些功能并列的服务。反序列化则将这些结构还原为逻辑文件及目录视图，其目标接口及返回数据结构参考 fsspec。

## 3. 参考模型：Nix Store 与 Closure

本节记录 Nix 的原始设计，作为 Lake 数据模型下一轮讨论的基线，而不是直接照搬 Nix 的全部实现。

### 3.1 Store 与 Store Object

Nix Store 是从 Store Path 到不可变 Store Object 的映射。Store 顶层保持扁平，每个对象内部可以是一个文件、一棵完整的目录树或一个符号链接。

```text
/nix/store/
├── <digest>-source/
├── <digest>-application/
├── <digest>-library/
└── <digest>-application.drv
```

一个 Store Object 的抽象组成是 File System Object 与 References。

| 实体 | 数据模型 | 特性 |
| --- | --- | --- |
| Store | Store Path → Store Object | 对象集合可增减 |
| Store Path | Store Directory、Digest、Name | 对象标识 |
| Store Object | File System Object、References | 不可变 |
| Regular File | Contents、Executable | 文件内容及可执行标记 |
| Directory | Name → File System Object | 递归文件树 |
| Symbolic Link | Target | 链接目标字符串 |
| Reference | Source Object → Target Object | 直接引用；随所属对象固定 |
| Referrers | 引用目标对象的其他对象集合 | 由当前 Store 派生 |
| Closure | 从根对象经直接引用传递可达的对象集合 | 派生计算 |

Nix 的文件系统对象有意舍弃 UID/GID、时间戳、完整权限位、硬链接身份、ACL 和扩展属性等信息。这是 Nix 规范化文件树的选择，并不意味着 Lake 也应该舍弃这些信息。

### 3.2 寻址与序列化

Nix Store Path 形如 `/nix/store/<digest>-<name>`。其摘要是按寻址规则计算并压缩为 160 bit 的结果，不等同于原始文件的 SHA-256。

| 寻址方式 | 含义 |
| --- | --- |
| Input Addressed（IA） | 依据构建描述及输入确定地址。 |
| Content Addressed（CA） | 依据规范化内容、寻址方式及相关引用等信息确定地址；具体规则因方法而异。 |

NAR（Nix Archive）是 Nix 对文件系统对象的确定性序列化：目录项按名称排序，记录普通文件、目录、符号链接及有限的属性。NAR 是递归归档格式，不是按每个目录或文件独立寻址的 Merkle Tree 格式。

Store Path Digest、NarHash 和 Binary Cache 中实际下载内容的 FileHash 是不同层次的哈希。

### 3.3 引用图与 Closure

Store Object 之间通过直接引用组成有向图。Nix 的 Store 引用关系除自引用外不允许循环。

```mermaid
flowchart TD
    subgraph ClosureA["Closure(A)"]
        A --> B
        A --> C
        B --> D
        C --> D
    end
    E --> D
```

A 直接引用 B、C；B 和 C 都引用 D；E 也引用 D。

- `References(A)` = `{B, C}`。
- `Closure(A)` = `{A, B, C, D}`。
- `Referrers(D)` = `{B, C, E}`。

Closure 包含根对象及其全部直接、间接引用，共享对象只计一次。它是对象集合，而不是一棵目录树。多个 Closure 可以共享同一个对象。

形式化地，`Closure(R)` 是包含根集合 R 且对直接引用封闭的最小集合。Closure Size 是其中每个唯一对象的 NarSize 之和，不等同于实际磁盘占用。

### 3.4 对象元数据与实际存储

| 字段 | 含义 |
| --- | --- |
| StorePath | 对象标识 |
| NarHash / NarSize | 规范化内容的哈希及大小 |
| References | 直接引用集合 |
| CA | 内容寻址信息（如适用） |
| Deriver | 产生对象的 Derivation（如已知） |
| RegistrationTime / Ultimate | Store 相关的注册及信任信息 |
| Signatures | 对象签名 |
| URL / Compression / FileHash / FileSize | Binary Cache 中的传输信息 |

Nix 的本地 Store 通常在普通文件系统上展开对象，用 SQLite 保存路径和引用关系。`ValidPaths`、`Refs`、`DerivationOutputs` 及版本相关的 Build Trace 表分别维护对象、引用和构建映射。

Binary Cache Store 则可直接使用对象存储，不依赖中心 SQLite 文件：

```text
s3://nix-cache/
├── nix-cache-info
├── <store-path-digest>.narinfo
└── nar/
    └── <archive-digest>.nar.zst
```

`.narinfo` 保存对象标识、NAR 位置、哈希、大小及 References 等信息。通过递归读取直接引用，即可确定需要传输的 Closure。

### 3.5 Derivation、Profile、Generation 与 GC Root

| 实体 | 含义 |
| --- | --- |
| Derivation | 声明输入、构建程序、参数、环境、平台和输出的不可变构建描述；自身也可作为 Store Object。 |
| Realisation / Build Trace | 将 Derivation 的指定输出映射到实际生成的 Store Path。 |
| Profile | 位于 Store 外部的可变版本入口。 |
| Generation | 某个历史版本到不可变对象的固定引用。 |
| GC Root | 标记需保留的对象入口。 |

Derivation Closure 表达构建描述及源对象等依赖；Output Closure 表达构建结果的实际引用。两者并不相同。

Profile 可以通过切换当前 Generation 实现版本切换，无需修改底层对象。GC 从 Root 出发计算所有存活对象，未被任何 Root 保留的对象原则上可回收；Nix 实际还考虑临时根和构建保留策略等因素。

### 3.6 对 Lake 的启示

Nix 提供了扁平对象池、对象内部文件树、跨对象引用、闭包、可变入口和远端对象存储的完整参考。

Lake **不承诺兼容 Nix Store 或 NAR 格式**，也不默认实现 Derivation 构建系统。下一轮数据模型设计需要决定如何适配个人数据的元数据保真、多分类视图和对象内部去重。

## 4. Lake 目标数据结构（待修订）

本节定义序列化/反序列化层所处理的持久化数据结构，即序列化的目标和反序列化的来源。反序列化的目标接口及返回数据结构见第 5 节。多视图、版本维护及导入导出属于该层的操作功能，而非数据输入输出层的功能。

目前先确定职责和基本约束，不冻结对象格式、哈希算法的完整输入、序列化规范或 API。

| 概念 | 初步定位 |
| --- | --- |
| Blob | 原始二进制内容；先前方案采用 SHA-256 内容寻址。 |
| Store Object | 独立逻辑对象，可能是单个文件或具有完整内部结构的目录。对象与 Blob 的粒度关系待定。 |
| Reference | 对其他不可变对象的显式引用；区分于原始文件中的普通符号链接。 |
| Closure | 从一个或多个对象出发可达的对象集合，用于完整性、传输及未来回收。 |
| Index / View | 一套人类可浏览的逻辑目录结构，可引用同一份原始对象。 |
| Revision / Generation | 某个索引版本的不可变入口或记录。 |
| Ref / Profile | 选择当前索引版本的可变入口。 |

初始视图包括：

- `original`：迁移时建立的原始目录视图，保留来源和必要文件属性，作为可追溯基线。
- `functional`：按数据用途组织的功能分类视图。
- 其他视图：按时间、实体、项目或用户自定义方式组织数据。

同一对象可以被多个视图引用。软件、游戏、项目等完整目录在功能分类时可以作为整体引用，而不必对其内部的每个文件分别分类。

前一轮讨论提出过 Merkle Tree + Copy-on-Write 模型；本轮改为优先研究 Nix Store 的对象及 Closure 模型。是否将目录树拆分为独立内容寻址节点、采用整对象归档，或采用两者的组合，仍待决定。

