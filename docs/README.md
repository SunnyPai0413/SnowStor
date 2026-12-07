# SnowStor（暂定名）

> 状态：设计草稿（Draft）。尚未实现。数据模型以 Nix Store 为参考，等待进一步讨论与修订。

Snow 是一个基于对象存储的个人数据湖管理项目。它将原始数据与逻辑文件系统分离，使同一份数据能够通过多套目录树组织、浏览和访问，而无需反复移动或复制原始内容。

项目优先考虑生态兼容性、AI 辅助开发效率和可维护性，不以极致性能为首要目标。首个应用场景是现有 AZ1、AZ2 NAS 的全量数据迁移与后续索引维护。

## 1. 设计目标

- 原始数据扁平化存储，不以物理路径表达分类。
- 借鉴 Nix Store 的不可变对象、引用关系、Closure 和可变入口模型，支持内容寻址与数据去重。
- 支持文件、目录及具有完整内部结构的软件、游戏、工程项目等逻辑对象。
- 支持多套独立的树状索引；同一对象可出现在不同分类视图中。
- 完整保留迁移前的原始目录结构，并支持导出、恢复与增量维护。
- 统一采用 WebDAV（RFC 4918）作为数据访问协议，通过标准文件操作及自定义 Properties 承载文件内容与扩展元数据。
- 通过标准 S3 接口访问存储，优先复用现有生态，不自行实现分布式存储引擎。

## 2. 总体架构

```mermaid
flowchart TB
    User["用户"]

    subgraph Input["数据输入输出层"]
        clients["第三方 WebDAV 客户端 / Snow CLI / rclone mount"]
        webdav["WebDAV · RFC 4918</br>标准 Properties + Snow 扩展 Properties"]
    end

    subgraph Snow["序列化层"]
        generation["多种分类视图/目录树版本控制"]
        fstree["目录树</br>tree1 tree2 ..."]
        importExport["导入 / 导出 目录树"]
        generation --> fstree
        generation <--> importExport
    end

    subgraph Storage["标准存储接口（SeaweedFS）"]
        S3["S3：原始内容、扩展元数据与权威索引"]
        Tables["S3 Tables：预留"]
    end

    User <--> clients
    clients <--> webdav
    webdav <--> generation
    fstree --> S3
```


| 层级        | 职责                                                                                                                                           |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| 数据输入输出层   | 通过 WebDAV（RFC 4918）与用户或外部程序交互，接入第三方 WebDAV 客户端、Snow CLI 与 rclone mount。不定义或维护 Store 数据模型，也不感知目录树与版本细节；与序列化层之间仅通过 WebDAV 协议交互，文件内容走标准文件操作，扩展元数据走自定义 Properties。                                                                            |
| 序列化层 | 负责目录树（fstree）的序列化与反序列化，核心产物即目录树。Generation 负责多套分类视图各自的目录树版本控制（tree1、tree2…）及版本入口，再由此生成具体目录树；导入/导出是本层的操作功能，与 Generation 双向交互，按目录树粒度迁入或迁出数据。序列化结果写入存储层 S3，其中的目录树是权威索引；反序列化时从 S3 读回目录树，还原为可访问的文件及目录视图，经由 WebDAV 协议返回给数据输入输出层。目录树节点的数据结构为 Store、Object、References、Closure 等。 |
| 存储层       | 提供对象存储、持久化、磁盘分层及后续站点复制。                                                                                                                      |

上述模型尚未冻结，具体数据结构、哈希输入、序列化规范及 API 仍在讨论中（见第 4、5 节）。Store、Object、References、Closure 等只是目录树节点的数据结构，不是与序列化、版本、导入导出并列的服务。

## 3. 数据输入输出层

统一采用 **WebDAV（RFC 4918）** 作为数据访问协议，通过标准文件操作及自定义属性承载文件内容和扩展元数据。**WebDAV 是唯一的数据访问协议，Snow CLI 是完整归档语义的实现载体，Snow Store 是数据及元数据的最终持久化模型。**

### 3.1 客户端支持

| 客户端            | 用途              | 元数据支持         |
| -------------- | --------- | ------------- |
| 第三方 WebDAV 客户端 | 日常浏览、上传、下载、目录管理 | 不保证扩展元数据可恢复   |
| Snow CLI       | 完整语义实体导入、导出及恢复  | 完整支持已定义的扩展元数据 |
| rclone mount   | 按需提供 FUSE 挂载    | 不保证扩展元数据可恢复   |

### 3.2 元数据映射

使用 RFC 4918 自定义 Properties，通过独立 XML Namespace 定义 Snow 扩展属性。

| 元数据        | 承载方式                   |
| ---------- | ----------------- |
| 文件内容       | GET / PUT              |
| 标准文件属性     | WebDAV Live Properties |
| UID / GID  | 自定义 Properties         |
| Unix Mode  | 自定义 Properties         |
| Timestamps | 自定义 Properties         |
| xattr      | 自定义 Properties，二进制值编码  |
| ACL        | 自定义 Properties         |

扩展元数据通过 `PROPFIND` 和 `PROPPATCH` 读取及写入，最终持久化于 Snow Object Manifest，并参与对象 Digest 计算。

### 3.3 架构

```mermaid
flowchart TB
    C1["第三方 WebDAV 客户端"]
    C2["Snow CLI"]
    C3["rclone mount / FUSE"]

    subgraph Input["数据输入输出层"]
        webdav["WebDAV · RFC 4918</br>标准 Properties + Snow 扩展 Properties"]
    end

    subgraph Ser["序列化 / 反序列化层"]
        ser["FS Tree 序列化与还原"]
    end

    subgraph Store["Snow Store · Merkle DAG"]
        obj["Snow Object Manifest</br>完整内容及扩展元数据"]
    end

    subgraph Storage["SeaweedFS / S3"]
        s3["S3：原始内容与权威索引"]
    end

    C1 <--> webdav
    C2 <--> webdav
    C3 <--> webdav
    webdav <--> ser
    ser <--> obj
    obj --> s3
```

### 3.4 实现范围

- 自行实现 Snow CLI，负责完整语义实体及扩展元数据的导入、导出与恢复。
- 复用 WebDAV 协议库，实现 Snow 数据模型及自定义 Properties 的适配。
- 不自行实现 FUSE。
- 不引入独立归档传输协议。
- 第三方客户端保证标准 WebDAV 兼容性，不保证扩展元数据的无损往返。

### 3.5 尚待确定

扩展属性的具体命名空间、编码格式、符号链接与硬链接映射，以及多文件语义实体的原子提交机制。

## 4. 数据结构

### 4.1 Snow Store（数据存储）

采用 Merkle DAG 模型，以不可变的语义实体为存储单位。

| 实体          | 数据结构                         | 说明          |
| --------- | ----------------- | --------- |
| Snow Store  | Snow Path → Snow Object      | 数据对象集合      |
| Snow Path   | Digest、Name                  | 对象唯一标识      |
| Snow Object | Contents、References、Metadata | 不可变语义实体     |
| Contents    | Relative Path → File         | 实体自身包含的文件   |
| File        | Content、Metadata             | 文件内容及属性     |
| References  | Relative Path → Snow Path    | 子实体引用及展开位置  |
| Metadata    | Key → Value                  | 实体元数据       |
| Referrers   | Set of Snow Path             | 反向引用，派生计算   |
| Closure     | Set of Snow Path             | 传递引用闭包，派生计算 |

### 4.2 FS Tree（数据组织）

采用支持版本演进与分叉的树形结构，以 Snow Object 为组织单位。

| 实体        | 数据结构                             | 说明         |
| --------- | ----------------- | ---------- |
| FS Tree   | ID、Name、Parent ID、Timestamp、Root | 目录树快照      |
| Directory | Name → Node                      | 递归目录结构     |
| Node      | Directory ∪ Snow Path            | 子目录或数据实体引用 |

### 4.3 实体关系

```mermaid
flowchart TB
    subgraph Store["Snow Store · Merkle DAG"]
        direction LR
        OA["Snow Object A"]
        OB["Snow Object B"]
        OC["Snow Object C"]
        OA -- 引用 --> OB
        OA -- 引用 --> OC
        OB -- 引用 --> OC
    end

    subgraph Trees["FS Tree · 树形索引"]
        direction LR
        TA["FS Tree A"]
        TB["FS Tree B"]
        TC["FS Tree C"]
        TA -- 派生 --> TB
        TA -- 派生 --> TC
    end

    TA -. Root -.-> OA
    TB -. Root -.-> OB
    TC -. Root -.-> OC
```

## 5. 核心约束

- **Snow Object 不可变**，内容及子实体引用共同参与 Digest 计算。
- **References 引用无环**，允许多个父实体共享同一个子实体。
- **FS Tree 不可变**，通过新快照实现变更及分叉。
- **存储与组织解耦**，不同 FS Tree 共享 Snow Object。
- **Referrers 和 Closure 不作为独立事实数据存储**，可按需计算或缓存。

S3 负责底层持久化，WebDAV 负责数据访问，rclone mount 提供按需 FUSE 挂载，RAG 负责语义索引及召回，均不引入额外的核心数据模型。

暂不引入分支管理、版本合并、独立 Blob 模型、知识图谱及独立语义索引结构。

