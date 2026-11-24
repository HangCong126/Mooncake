# Mooncake SubMaster 对接 XMFS 详细设计：共享快照与异步 WAL

> 状态：设计提案，尚未实现。编写日期：2026-11-24。
>
> 落地分支：`mainhc`，其上游为 `hc147/main`。本文分析的 SubMaster 代码基线是
> `sy-supercache-snapshot-1113@c577344da08aee9ac2c02aa83a6151b57df0b61c`，
> 不是 `mainhc` 已实现的能力清单。XMFS 基线为 PR 30639 中的
> `b96b7f9a65e30e285368c5632e17e527287ebed2`；后续版本需重新验证。
>
> 核心约束：保留 `PutStart/PutEnd` 的现有业务语义，客户端成功返回不等待后台持久化。
> 改造集中在日志存储、快照、归属控制和接管恢复层。不引入客户端事务或同步提交接口。

阅读说明：全文包含 8 张 SVG 架构/时序/状态图，支持直接预览和缩放；每张图下方保留可展开编辑的 Mermaid 图源。
文中“当前”均指上述固定代码基线；“建议”“新增”表示尚需实施的接口或机制。

## 目录

1. [设计结论与承诺边界](#1-设计结论与承诺边界)
2. [现有机制与代码依据](#2-现有机制与代码依据)
3. [XMFS 能力与接入前置条件](#3-xmfs-能力与接入前置条件)
4. [目标架构与业务流程对比](#4-目标架构与业务流程对比)
5. [数据布局与一致性约束](#5-数据布局与一致性约束)
6. [底层接口详细设计](#6-底层接口详细设计)
7. [后台提交协议与故障处理](#7-后台提交协议与故障处理)
8. [快照、恢复、迁移与回收](#8-快照恢复迁移与回收)
9. [代码改造清单](#9-代码改造清单)
10. [部署、升级与回滚](#10-部署升级与回滚)
11. [测试、指标与验收](#11-测试指标与验收)
12. [工作量、收益与实施顺序](#12-工作量收益与实施顺序)
13. [源码参考](#13-源码参考)

## 1. 设计结论与承诺边界

方案 B 将恢复数据放到 XMFS：WAL batch、不可变索引清单和快照文件都存入共享文件系统；
etcd 保存归属、生产者代次、提交头和恢复目录等少量控制信息。
任何满足接管资格的 SubMaster 都可以读取这些共享数据，按分区恢复并接管，
无需提前作为该分区的指定 Standby 持续追日志。

这里的“任意”是指：该节点拥有相同 XMFS 挂载与格式支持、通过 etcd 竞争获得归属，
并完成元数据回放、存储节点重绑定及校验。不能只打开一个文件就立即对外提供服务。

| 决策 | 本方案选择 | 原因与边界 |
| --- | --- | --- |
| 业务成功时点 | 保持当前可见后异步持久化 | 不给 `PutStart/PutEnd` 新增共享提交等待 |
| 日志组织 | 首版保留每个 `source_id` 的 Writer 和顺序号 | 不强制改成每个 rank 一条日志流 |
| WAL 与快照正文 | XMFS 不可变文件 | 从 etcd 移出大载荷 |
| 提交判断 | etcd 中经过 CAS 发布的提交头 | 文件存在、目录可列举或 `write` 返回都不等于已提交 |
| 后台写成功 | 文件完整发布且提交头已确认 | 保留 Writer 的 durable callback 和资源回收安全边界 |
| 接管单位 | 稳定逻辑分区 rank，目录记录历次来源 | 不能只读取“上一任 owner 的一条流” |
| Standby | 完整条件满足后，XMFS 模式可停止持续跟随 | 保留回放算法，替换运行方式 |
| 数据字节 | 继续使用 Mooncake 现有存储节点和副本机制 | 本方案共享的是元数据，不增加对象数据副本 |
| 当前 XMFS 是否可直接承载权威提交 | 尚不能据现有接口证明 | 共享内存从节点 `fsync` 存在仅确认入队的路径 |

**故障承诺分两层。**第一层是业务语义：客户端已收到成功但尚未进入提交头的更新，
故障后仍可能丢失，这与当前代码相同。第二层是恢复语义：已经进入提交头的数据，
必须能在声明的 XMFS 故障域内完整读取；无法满足时，不得推进提交头或执行 durable callback。
本方案没有把系统升级为客户端成功写入的 RPO=0。

“共享内存可见”“文件系统发布成功”“进程崩溃后可恢复”“整机掉电后持久存在”
是不同能力，必须分别验收。单份共享内存及校验和不能提供介质故障后的数据修复能力。

## 2. 现有机制与代码依据

### 2.1 写入、可见性与持久化

现有 `PutStart` 分配空间、建立写入中的状态并返回副本描述符；客户端向存储节点写对象字节。
`PutEnd` 完成本地对象状态更新，再调用 `AppendOpLogVisibleBeforeDurable`，将记录提交到
`OrderedOpLogWriter` 队列。此调用返回顺序号，不等待后端提交完成；入队失败的路径记录
WARNING，`PutEnd` 仍可返回成功。[M1]、[M2]

测试 `PutEndVisibleBeforeBatchRecordDurable` 阻塞后端事务后调用 `PutEnd`，
验证请求成功、对象可查询，而 durable prefix 尚未推进；解除阻塞后 batch 才提交。
这正是本设计必须保留的行为。[M3]

后台 Writer 将记录封装为 `OpLogBatchRecord`。当前
`OpLogBatchStorage::WriteBatchAndAdvancePrefix` 在一个 KV 事务中写入 batch 正文，
并把 `DurablePrefix{batch_id,last_seq}` 推进到新值；带 producer view 的重载还比较生产者版本。
事务异常时通过读回 prefix 和同一 batch 内容处理部分不确定结果。[M4]

`AwaitDurable/WaitDurable` 表示后端提交完成，且与 callback 执行完成相互独立。
删除、淘汰等依赖 durable finalize 的路径仍需等相应日志提交后再完成资源释放，
不能因业务写入本来是异步的，就把后台成功改成“文件写请求入队成功”。[M2]、[M5]

### 2.2 Standby 与现有接管

当前 reader 具体依赖 `OpLogBatchStorage`，从 KV 读取 durable prefix 和 batch，
校验连续性后通过 `OpLogApplier` 更新 `StandbyMetadataStore`。
`HotStandbyService` 为分区来源维护回放状态；源码明确说明 partitioned streams
目前不做 batch snapshot 和 compaction，而是从各来源起点回放。[M6]、[M7]

`RecoverStateFromOpLogStream`、`TryRecoverFromDeadOwnerOpLog` 和
`MaterializeReplayedState` 已提供来源流读取、临时状态重建、按当前归属物化等基础能力。
但“读一个旧 owner 的流”不等于拥有一个 rank 经多次迁移后的完整历史，
现有物化原语也不能直接当成完整的分区生命周期恢复协议。[M8]

### 2.3 接入时必须面对的现有限制

| 现状 | 对方案 B 的影响 |
| --- | --- |
| CVM 路径按稳定 master id 使用独立来源流 | 保留来源流，但需补充按 rank 组织的恢复目录 |
| Writer 的 producer view 比较是条件启用的 | 不能宣称当前所有 SubMaster 发布都已经具有完整 fencing；XMFS 模式需显式建立生产者代次 |
| 分区流没有现成的完整快照/裁剪流程 | 分区检查点属于新增工作，不只是改快照根目录 |
| `MaterializeReplayedState` 是面向已有状态的物化原语 | 接管前还需完成归属、依赖、allocator 和 Ready 状态编排 |
| aligned VSegment 回放会跳过 `VSEGMENT_RESERVE/RELEASE` | 不能承诺所有中途 reservation 都能无损续写；应验证重建与回收边界 |
| 正常迁移可以把内存元数据直接交给目标 | 目标 Ready 前必须留下可再次恢复的共享基线或历史引用 |

VSegment 的 reservation 回放限制可直接见 `ApplyVSegmentStateEntry`：该路径跳过上述两类记录，
并说明 pending set 尚未被 reconciliation 消费。对接 XMFS 不会自动补齐这些业务恢复信息。[M9]

## 3. XMFS 能力与接入前置条件

### 3.1 能利用的能力

XMFS 通过文件系统接口暴露共享文件，提供文件读写、映射及同步等入口；
其 mode 0 使用共享内存后端，mode 1 使用 URMA 访问相关内存池。
具体挂载方式、Host/Slave 拓扑及设备支持以固定版本的文档与源码为准。[X1]

Mooncake 只需要“不可变字节对象 + 可靠发布 + 按引用读取”，不需要把 C++ 对象直接放进共享内存。
`mmap` 得到的地址不能替代跨节点可移植的序列化格式，互斥锁、指针、容器内部地址也不能写入恢复文件。

### 3.2 为什么现有 `fsync` 不足以实现 PutAndSeal

固定版本中，`xmfs_fsync` 调用 `file_write_and_wait_range`。
在 mode 0 从节点路径上，`xmfs_publish_commit_logs` 调用 `xmfs_mbox_post_commit` 后直接返回。
后者把 mailbox slot 标记为 READY 就返回，并不等待 Host 将请求处理为 DONE 或 ERROR。[X2]、[X3]、[X7]

![图 1：当前 XMFS 共享内存从节点路径的发布确认缺口](assets/xmfs-shared-metadata/01-xmfs-publish-gap.svg)

<details>
<summary>图 1 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant W as Mooncake 后台 Writer
    participant S as XMFS 从节点
    participant Q as 共享 Mailbox
    participant H as XMFS Host
    participant R as 其他节点
    W->>S: write + fsync
    S->>Q: 提交发布请求，标记 READY
    S-->>W: 可能已经返回成功
    Note over W,H: 此时尚不能证明 Host 已发布全部文件更新
    H->>Q: 获取请求
    H->>H: 处理 UPDATE、发布日志
    alt 发布成功
        H->>Q: DONE
        R->>R: 刷新命名空间、回放并读取
    else 发布失败或 Host 故障
        H->>Q: ERROR 或未完成
        Note over W,R: 之前返回的 fsync 不是可靠发布凭据
    end
```

</details>

Host 的 UPDATE 处理会逐 extent 发布，期间可能发生 ENOSPC/EIO；不能把某个局部更新的可见性
等同于整个 batch 完整发布。后台错误回收路径也不能让已经返回的 `fsync` 自动变成失败。[X3]、[X4]

读取方面，lookup/revalidation 包含日志追赶逻辑，但已有文件描述符上的 read 并不普遍主动 replay；
旧 inode 大小或缓存可能导致短读、旧视图。因此不能用“另一个节点偶尔能读到”代替明确的读屏障。[X5]、[X8]

### 3.3 XMFS 需要补充或明确的接口契约

以下是**建议的能力契约，不是当前 XMFS 已提供的 UAPI**。具体采用 ioctl、库函数，
还是增强 `fsync` 语义，需要与 XMFS 实现方共同确定；本文不虚构可直接调用的 ioctl 编号。

| 所需能力 | 必须保证的内容 | 失败处理 |
| --- | --- | --- |
| `QueryCapabilities()` | 返回共享池身份、挂载实例、发布屏障支持、可见性与持久化故障域 | 能力不足时拒绝启用权威 XMFS 后端 |
| `SealPublished(fd, expected_length)` | 等待该文件全部相关请求完成，覆盖目录项、长度、所有 extents；返回最终错误或完整发布凭据 | 超时或结果未知不能当成功 |
| `RefreshNamespace(root, stamp)` | 读节点追赶对应池/实例的发布状态，使文件路径可查找 | 未达到目标状态则重试或失败 |
| `AwaitVisible(fd, stamp)` | 相关 inode、extent 映射和缓存已达到凭据要求 | 不能用旧 FD 的一次普通 read 代替 |
| 持久化策略声明 | 明确只抗应用进程故障，还是还能抗节点/Host/掉电；若有复制，说明确认条件 | 不以 `smp_wmb`、设备名或 URMA 传输完成代替持久化证明 |
| Host 重启/切换处理 | 凭据的实例代次可判定；旧实例凭据如何在 replay 后验证 | 不能跨代次直接比较裸 `last_update` |

建议凭据包含 `pool_uuid`、`fs_incarnation`、`host_epoch`、发布版本及能力等级。
凭据必须覆盖整份文件的所有请求，而不是仅返回最后一个局部请求的版本号。
这些字段及其比较规则都需要 XMFS 明确定义；应用层 hash 只用于完整性校验。

**接入门槛：**在上述契约实现并通过跨节点故障注入前，可以开发适配器、使用模拟后端验证协议，
但不能把当前 mode 0 从节点的 `write + fsync + close` 包装成具有该契约的 `PutAndSeal`，
也不能据此删除现有生产恢复路径。即使先限定 Host 写入，也仍需单独证明读视图和故障恢复语义。

## 4. 目标架构与业务流程对比

### 4.1 系统分工

![图 2：XMFS 元数据集成的目标架构](assets/xmfs-shared-metadata/02-target-architecture.svg)

<details>
<summary>图 2 Mermaid 图源</summary>

```mermaid
flowchart TB
    C[客户端] --> RPC[PutStart / PutEnd / Get]
    C --> D[Mooncake 存储节点：对象字节]
    subgraph SM[当前 owner SubMaster]
        RPC --> MEM[本地元数据和 allocator]
        MEM --> Q[OrderedOpLogWriter 队列]
        Q --> A[XmfsOpLogBatchStorage]
        A --> B[XmfsBlobStore]
        A --> CAT[OpLogCommitCatalog]
        CP[检查点任务：仅回放已提交日志] --> B
    end
    B --> FS[XMFS：不可变 WAL、manifest、snapshot]
    CAT --> E[etcd：提交头、生产者、归属、恢复目录]
    CP --> E
    subgraph NEXT[获得接管资格的其他 SubMaster]
        REC[PartitionRecoveryCoordinator] --> LOAD[快照加载和日志回放]
        LOAD --> MAT[物化、重绑定、校验]
        MAT --> READY[通过归属校验后 Ready]
    end
    E --> REC
    FS --> LOAD
    D --> MAT
```

</details>

XMFS 保存恢复载荷；etcd 决定哪些载荷已提交以及谁能使用它们。
本地内存仍是在线请求的工作状态。接管节点不依赖原 owner 进程的内存，也不依赖指定 Standby 存活。

### 4.2 按业务粒度比较

| 业务动作 | 对接前 | 对接后 | 是否改变客户端语义 |
| --- | --- | --- | --- |
| `PutStart` | 分配空间、PROCESSING、返回描述符 | 保持现有分配和返回流程；沿用已有日志触发位置 | 否，不新增共享 RESERVE 等待 |
| 写对象字节 | 客户端写存储节点 | 相同 | 否 |
| `PutEnd` | 本地 COMPLETE、异步日志入队、返回 | 相同 | 否，不等待文件发布或 etcd CAS |
| `Get` | 查本地内存状态 | 相同 | 否，不在每次 Get 中读取 XMFS |
| 后台提交 | KV 事务同时写 batch 正文和 prefix | XMFS 发布 batch/manifest，再 CAS 提交头 | 是后台接口变化 |
| durable callback | KV 事务确认后触发 | XMFS 载荷可靠发布且提交头确认后触发 | 业务约束保持，底层证明方式改变 |
| 快照 | 分区流无现成完整快照流程 | 新增基于已提交历史的共享分区检查点 | 新增后台能力 |
| 故障接管 | 依赖既有来源流恢复/Standby 跟随状态 | 竞争归属后读取恢复目录、快照和日志 | 管理流程改变 |
| Standby 周期跟随 | 持续轮询、回放指定来源 | XMFS 模式完整上线后可关闭 | 不再要求指定互备对象 |

### 4.3 Put 时序：请求路径不增加等待

![图 3：保留异步成功语义的 Put 时序](assets/xmfs-shared-metadata/03-put-asynchronous-sequence.svg)

<details>
<summary>图 3 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant C as Client
    participant M as SubMaster
    participant D as 存储节点
    participant W as 后台 Writer
    participant X as XMFS
    participant E as etcd
    C->>M: PutStart
    M->>M: 分配空间、建立 PROCESSING
    M-->>C: 副本描述符
    C->>D: 写对象字节
    C->>M: PutEnd
    M->>M: 本地 COMPLETE、对查询可见
    M->>W: 沿用异步日志入队
    M-->>C: 返回成功，不等待后台提交
    Note over C,E: 这里存在与当前相同的异步故障窗口
    W->>X: 发布不可变 batch 和 manifest
    X-->>W: 整体发布确认，新增能力前提
    W->>E: CAS 提交头，并校验生产者/归属
    E-->>W: 已确认提交
    W->>W: 推进 durable prefix、执行相应 callback
```

</details>

PutStart 中已有的 allocator/reservation 日志行为不在本方案中前移或改为同步。
内部日志记录可以增加恢复所需的 rank/epoch 等服务端字段，但不新增客户端事务步骤。

## 5. 数据布局与一致性约束

### 5.1 标识与版本

| 标识 | 作用 |
| --- | --- |
| `StreamId{cluster_id,source_id}` | 复用当前来源流标识，隔离不同集群与 SubMaster |
| `ProducerToken{session_create_revision,writer_generation}` | 区分同一 source 的重启及过期生产者 |
| `RankId`、`rank_epoch` | 稳定分区及其归属代次，区别于进程 UUID |
| `DurablePrefix{batch_id,last_seq}` | 保留现有 batch 与 sequence 连续性语义 |
| `BlobRef{path,length,digest,publication_stamp}` | 指向一份可校验、不可变且已发布的载荷 |
| `CommitHead{schema,prefix,manifest_ref}` | etcd 的来源流权威提交头 |
| `SourceRange{stream,generation,first_seq,last_seq,rank_epoch}` | 一个 rank 的一段有序历史，边界为闭区间 |
| `RecoveryPlan` | checkpoint、按归属代次排序的 SourceRange、依赖版本和固定恢复边界 |

旧 producer view 与新 token 不是同一概念。XMFS 模式需要显式建立 token，
不能仅因为旧调用传了 `view_version=0` 就省略 fencing。

### 5.2 文件和控制键布局

以下是建议布局；路径中的标识要转义、校验，禁止 `..` 等越界路径。
`attempt` 用于区分崩溃或部分写入后的新文件，逻辑幂等身份由 stream/generation/batch/digest 决定。

```text
XMFS <root>/<cluster>/
  wal/<source>/<generation>/<batch>-<digest>-<attempt>.wal
  manifest/<source>/<generation>/<batch>-<digest>-<attempt>.manifest
  checkpoint/<rank>/<epoch>/<checkpoint-id>/chunk-000001
  checkpoint/<rank>/<epoch>/<checkpoint-id>/snapshot.manifest

etcd /oplog/<cluster>/<source>/
  xmfs_head                 # 新版 CommitHead，不覆盖旧 durable_prefix 的编码
  xmfs_producer             # 当前 ProducerToken

etcd /xmfs_recovery/<cluster>/
  format                   # 后端格式、迁移状态、最低 reader 版本
  ranks/<rank>/owner        # owner、rank_epoch、Ready 状态等
  ranks/<rank>/plan         # checkpoint 与历史区间清单的引用
  readers/<reader-id>       # 有租约的恢复/检查点读视图 pin
```

已有成员注册和租约继续复用，实际键名与既有控制平面协调；这里的控制键是新增设计，
不是声称当前代码已经存在同名键。长历史目录本体也可以放 XMFS，etcd 保存版本与引用，
避免把大清单重新塞进 etcd。

### 5.3 batch、manifest 与提交头

WAL 初期复用现有 `OpLogBatchRecord` 正文编码、schema 和 checksum。
新增的归属上下文保存在具有独立版本和完整性校验的 manifest 中，并与正文 digest 绑定。
新 manifest 保存 batch 的 `BlobRef`、prefix、producer、逐条记录的 rank/epoch 上下文和前驱引用。
提交头只引用 manifest，后者再引用正文，因此只有正文和索引都发布成功后才能 CAS。

幂等 `BatchIdentity` 必须同时绑定正文 digest、规范化上下文 digest、来源/producer、序号范围和前驱身份。
物理 attempt 路径可以不同，但不能把“正文相同、归属上下文不同”误认为同一次提交。

不可变链是正确性基础；工程实现应在检查点/索引块中加入区间索引或跳转，
避免恢复与随机 `ReadBatch` 每次都遍历全部前驱。首版不采用多个节点追加同一个文件。

必须保持的约束：

1. batch id 连续推进，`first_seq = previous.last_seq + 1`；`CommitBatch` 不拆成部分可提交记录。
2. prefix 只能通过 etcd 事务推进；目录列举结果和孤立文件没有提交权威性。
3. 提交头引用的 batch、manifest、检查点和依赖必须在约定故障域内可读取。
4. 同一逻辑 batch 重试必须内容一致；不同内容使用同一身份应报错，不能覆盖。
5. producer token、会话有效性及适用 rank 的归属检查不能被 payload 搬迁绕过。
6. 恢复只使用固定提交视图；遇到缺失、损坏、序号缺口必须停止，不能跳过已提交内容。
7. GC 以所有活动恢复根为准，不按文件年龄或当前 owner 单方面删除历史。

## 6. 底层接口详细设计

### 6.1 现有接口与新接口逐项对照

| 当前真实接口/行为 | 改造后接口/行为 | 兼容方式 |
| --- | --- | --- |
| `OrderedOpLogWriter::WriteBatchFn(batch,expected_prefix)` | 签名保持，绑定不同 storage 实现 | Writer 的入队、成批、回调顺序保留 |
| `OpLogBatchStorage(cluster,HaKvBackend&,source)` | 抽取 `IOpLogBatchStorage`；旧类适配 KV，新建 XMFS 实现 | 默认仍选择 KV |
| `InitDurablePrefix(out)` | 初始化/读取已确认 `CommitHead`，返回其 prefix | 不把不存在的 XMFS 文件当空日志 |
| `WriteBatchAndAdvancePrefix(batch,expected[,view])` | 同名后台入口：发布文件，再推进控制头 | producer token 绑定于 storage 会话 |
| `ReadDurablePrefix(out)` | 读取 CommitHead 后返回 prefix | prefix 数值语义保留，另提供完整读视图 |
| `ReadBatch(id,out)` | 按已提交 manifest 索引解析 BlobRef，校验读取 | 不能通过猜路径读未提交文件 |
| `ReadBatchesAfter(id,limit,out)` | 固定 `ReadView` 内遍历有序索引 | reader 增加视图参数/重载，防止跨视图混读 |
| `ReadCompactionFloor(out)` | 与已发布 checkpoint 覆盖范围关联 | 不先删历史再发布 floor |
| `DeleteBatchesThrough(id)` | 生成裁剪候选，由引用 GC 决定实际 unlink | 不直接等价替换成删文件 |
| `HaKvBackend::Txn/TxnWithResult` | 继续复用，正文不再放入事务 | 需保留 committed/unknown 等详细状态 |
| `OpLogBatchStandbyReader` 内部持有具体 storage | 注入 `IOpLogBatchStorage` 和固定读视图 | 保留连续性校验与 Applier |
| `SnapshotObjectStore` 上传/下载/列举/删除 | 新增 XMFS 适配器或由 BlobStore 承载 | 上传成功必须满足发布契约，不能只替换目录 |
| 按旧 owner 来源直接恢复 | `RecoverPartition(rank,plan)` 编排多段来源 | 复用回放与物化原语，不照搬单流假设 |

### 6.2 建议的内部类型和接口

下面是职责与调用关系的伪 C++，用于评审，不是可直接编译的新增头文件。
`Result<T>`、`Bytes`、状态枚举的具体定义应沿用项目风格；错误映射见第 7 节。
所有方法都是后台、恢复或管理接口，不暴露成新的客户端 RPC。

```cpp
struct ProducerToken {
    int64_t session_create_revision;
    uint64_t writer_generation;
};

struct BlobRef {
    std::string path;
    uint64_t length;
    std::string digest;
    PublicationStamp publication;  // 依赖新增 XMFS 发布/可见性契约
};

struct CommitHead {
    uint32_t schema_version;
    DurablePrefix prefix;
    BlobRef manifest;
};

struct ReadView {
    StreamId stream;
    CommitHead head;
    ReaderPin pin;                 // 防止恢复期间被 GC
};

class XmfsBlobStore {
 public:
    Result<XmfsCapabilities> QueryCapabilities();
    Result<BlobRef> PutAndSeal(const BlobKey&, Bytes);
    Result<Bytes> ReadVerified(const BlobRef&);
    Result<void> DeleteUnreferenced(const GcTicket&);
};

class OpLogCommitCatalog {
 public:
    Result<CommitHead> ReadHead(const StreamId&);
    Result<ReadView> PinReadView(const StreamId&);
    Result<ProducerToken> ClaimProducer(const StreamId&, const Session&);
    KvWriteResult CompareAndAdvance(
        const StreamId&, const ProducerToken&,
        const CommitHead& expected, const CommitHead& next,
        const std::vector<RankClaim>& touched_ranks);
    Result<CommitResolution> ResolveCommit(
        const BatchIdentity&, const CommitHead& expected);
};

class IOpLogBatchStorage {
 public:
    virtual ~IOpLogBatchStorage() = default;
    virtual ErrorCode InitDurablePrefix(DurablePrefix&) = 0;
    virtual ErrorCode ReadDurablePrefix(DurablePrefix&) = 0;
    virtual ErrorCode WriteBatchAndAdvancePrefix(
        const OpLogBatchRecord&, const DurablePrefix&) = 0;
    virtual ErrorCode ReadBatch(
        const ReadView&, uint64_t, OpLogBatchRecord&) = 0;
    virtual ErrorCode ReadBatchesAfter(
        const ReadView&, uint64_t, size_t,
        std::vector<OpLogBatchRecord>&) = 0;
    virtual ErrorCode ReadCompactionFloor(uint64_t&) = 0;
};

class PartitionRecoveryCatalog {
 public:
    Result<RecoveryPlan> PinRecoveryPlan(RankId);
    Result<RecoveryClaim> ClaimRankAndSealPreviousRange(
        RankId, const Session&, const ExpectedOwnership&);
    Result<void> PublishCheckpoint(const CheckpointProposal&);
    Result<void> MarkReady(const RecoveryClaim&, const RecoveryProof&);
};
```

`IOpLogBatchStorage` 中的 prefix-only 方法作为兼容入口保留；XMFS 实现内部缓存完整 head，
提交前仍需验证与 expected prefix 对应的完整前驱，不能只比较两个数字。
初始化、旧 view 相关方法可保留兼容适配；XMFS 不允许走绕过 token 的无 fencing 发布路径。
裁剪不放进通用批量删除接口，而由独立 GC coordinator 消费受验证的删除计划。

### 6.3 PutAndSeal 怎样调用 XMFS

建议调用链如下，标注“新增”的步骤不能用当前普通 POSIX 调用假装完成：

```text
XmfsBlobStore::PutAndSeal(key, bytes)
  1. 校验共享池身份和能力；生成隔离的、不会覆盖已发布文件的路径。
  2. open(O_CREAT | O_EXCL | O_WRONLY)。
  3. WriteAll/pwrite：处理短写、EINTR；失败留下不可引用的候选文件。
  4. fsync：触发必要的写回，检查返回值。
  5. SealPublished(fd, expected_length) [新增 XMFS 能力]：
       等待所有相关发布完成，获取完整凭据，检查 Host 错误与实例代次。
  6. 完成关闭并处理错误；确认后返回 BlobRef(length, digest, stamp)。
  7. 后续不再修改该文件；路径唯一，重试只能复用已验证的同内容文件。

XmfsBlobStore::ReadVerified(ref)
  1. 校验 pool_uuid / fs_incarnation，确认凭据可验证。
  2. RefreshNamespace(root, ref.publication) [新增能力]。
  3. 打开新 FD；AwaitVisible(fd, ref.publication) [新增能力]。
  4. 精确读取 ref.length 字节，处理短读；验证长度、digest 和记录 checksum。
  5. 返回解码字节；失败不降级为“该 batch 不存在，继续读下一个”。
```

目录项和父目录创建也必须满足命名空间发布契约。不能假设 XMFS 的目录 `fsync`
等价于另一个文件系统的实现，也不依赖跨 XMFS/etcd 的 rename 原子性。
若重试时遇到同名半成品，不覆盖已可能被引用的文件；使用新的 attempt 路径并保持逻辑 batch 身份不变。

### 6.4 CompareAndAdvance 怎样调用 etcd

保留当前 `HaKvBackend`，使用 `TxnWithResult` 进行条件提交。事务至少包括：

```text
compare:
  xmfs_producer == 当前 ProducerToken
  成员会话注册键 create_revision == token.session_create_revision
  xmfs_head == expected_head 的完整编码
  本 batch 涉及的 rank owner/epoch == admission 时捕获的 RankClaim
put:
  xmfs_head = next_head
```

首次初始化使用 key-not-exists 比较，不允许两个生产者各自创建不同“第一批”。
会话键消失或以相同名称重新注册，都应使旧 token 的比较失败。
rank 校验放在事务内，避免“提交前查一次归属，之后归属改变但仍可发布”的竞态。
全局操作应比较对应全局控制代次，不能硬套某个任意 rank。

同一个 batch 触及多个 rank 时比较全部对应代次，不能只检查第一个。
正常迁移通过冻结目标 rank 的新变更并 drain 已入队记录，避免归属切换使混合 batch 卡住。
异常 rank fencing 可保守终止该来源 Writer 并重建；不能丢掉 batch 中几条记录后继续推进同一连续 prefix。
这可能影响同一 SubMaster 的其他 rank，是首版复用来源流的可用性代价；后续可评估按 rank 分流。

**归属上下文必须在 admission 时捕获。**建议给内存中的 `OpLogEntry` 增加可选服务端上下文，
由已有归属 guard 提供 `rank_id/rank_epoch`，全局操作则提供控制代次；组批时保持其与 sequence 的对应关系。
旧 KV 正文编码可以不变，XMFS manifest 的 `entry_contexts` 持久化这些字段并受 digest 保护。
reader 解码正文后按 sequence 恢复上下文。`WriteBatchFn` 参数类型和调用形状不变，
但 entry 的内部上下文及 manifest 编解码属于真实新增工作。
不能等到后台提交时才读取“最新 owner”并给旧操作补上新 epoch，否则会把过期操作伪装成新 owner 的更新。
新 XMFS 写入缺少必要上下文时拒绝发布；迁入的旧格式历史通过已冻结的来源边界和迁移证明解释，
不临时套用当前归属。若改为升级 batch 编码来承载上下文，也必须升级 schema 和兼容 reader，不能无版本混写。

etcd 仍然承担每个 batch 的提交控制事务。本方案减少 etcd 载荷及大范围日志读取压力，
并没有消除 etcd 提交 QPS 或网络往返。

### 6.5 Writer 和 reader 的装配

```cpp
// 伪代码：启动时选择实现，业务 PutStart/PutEnd 无需调用新接口。
auto storage = MakeOpLogStorage(config, stream, producer, kv, xmfs);
auto writer = std::make_unique<OrderedOpLogWriter>(
    writer_config,
    [storage](const OpLogBatchRecord& batch, const DurablePrefix& expected) {
        return storage->WriteBatchAndAdvancePrefix(batch, expected);
    },
    existing_terminal_callback);

// 恢复侧：先锁定恢复根，所有读取都服从固定边界。
auto plan = recovery_catalog.PinRecoveryPlan(rank);
auto recovered = recovery_coordinator.LoadAndReplay(plan);
recovery_coordinator.ValidateAndMaterialize(claim, recovered);
```

实际依赖注入应让 writer、reader、snapshot coordinator 共用同一 backend factory，
防止写端选 XMFS、恢复端仍按旧 KV 正文布局读取。

## 7. 后台提交协议与故障处理

### 7.1 正常提交

![图 4：不可变文件发布与 etcd 提交头更新](assets/xmfs-shared-metadata/04-background-commit-sequence.svg)

<details>
<summary>图 4 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant W as OrderedOpLogWriter
    participant S as XmfsOpLogBatchStorage
    participant X as XmfsBlobStore
    participant E as etcd Catalog
    W->>S: WriteBatchAndAdvancePrefix(batch, expected)
    S->>S: 校验连续性、producer、batch 身份
    S->>X: PutAndSeal(batch bytes)
    X-->>S: 已发布 batch BlobRef
    S->>X: PutAndSeal(manifest，含前驱和 batch 引用)
    X-->>S: 已发布 manifest BlobRef
    S->>E: TxnWithResult：校验 token、归属、旧 head，写新 head
    alt 已确认提交
        E-->>S: Committed
        S-->>W: OK
        W->>W: 推进 prefix，唤醒 durable waiter，按原规则分发 callback
    else 结果未知
        E-->>S: OutcomeUnknown
        S->>E: 读回 head，核实 batch 身份和提交链
        Note over S,E: 未查明前不返回 OK，不回调，不重写为不同内容
    else 明确 fencing 或拒绝
        E-->>S: CompareFailed / Rejected
        S-->>W: 分类后的终止或重试错误
    end
```

</details>

步骤顺序为“发布不可变载荷 → CAS 引用”，不存在 XMFS 与 etcd 的分布式原子事务。
CAS 之前留下的文件可能成为 orphan；这可以由 GC 处理。
真正不能接受的是 head 已发布，而它引用的文件还没有达到承诺的共享可见/恢复条件。

### 7.2 Writer 状态与错误映射

![图 5：后台 batch 的提交状态机](assets/xmfs-shared-metadata/05-batch-state-machine.svg)

<details>
<summary>图 5 Mermaid 图源</summary>

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Publishing
    Publishing --> Retryable: 写入或发布暂时失败
    Retryable --> Publishing: 重试同一逻辑 batch
    Publishing --> HeadPending: 全部文件已发布
    HeadPending --> Committed: CAS 已确认或读回证明已提交
    HeadPending --> Resolving: CAS 结果未知
    Resolving --> Committed: 核实相同提交身份
    Resolving --> Retryable: 证明未提交且 token 仍有效
    Resolving --> Terminal: 无法继续或被 fencing
    HeadPending --> Terminal: 生产者或归属已失效
    Committed --> [*]
    Terminal --> [*]
```

</details>

| 情况 | 处理 | 能否推进 prefix / callback |
| --- | --- | --- |
| `write/fsync` 失败 | 保留失败候选，按现有策略重试/终止 | 否 |
| `SealPublished` 超时或状态未知 | 查询该发布身份；未证明成功不继续 CAS | 否 |
| 文件全部成功，CAS 尚未发送时进程崩溃 | 文件成为无提交引用的候选 | 否 |
| etcd 明确未提交、token 有效 | 重试相同 batch 和预期前驱 | 否，直到确认 |
| etcd 超时，可能已提交 | `ResolveCommit` 核实 head/后继链和 digest | 未解决前否 |
| 读回发现该 batch 已进入同一合法提交历史 | 在会话/归属仍有效的前提下确认成功 | 是，回调按原规则只执行一次 |
| producer 或相关 rank 已被替换 | fencing，终止旧发布者，禁止旧资源回调继续修改接管状态 | 否，不把旧 owner 当当前成功发布者 |
| head 冲突但不是 fencing | 读回分类；检查是否相同幂等提交或协议错误 | 不能把所有 compare-failed 都当 fencing，也不能直接当成功 |
| 已提交文件缺失、hash 错误、序号不连续 | 标记恢复不可用，停止 Ready，报警 | 不跳过数据、不自动回退为空 |

`ResolveCommit` 不能只判断 `current.last_seq >= my.last_seq`：新代次可能复用了相同数值，
或者同一序号对应不同正文。必须核实来源、producer、batch id、正文与上下文 digest、前驱身份及清单链中的真实成员关系。
`KvWriteResult` 的详细状态要保留到适配层完成分类，再转换成 Writer 能处理的错误。
现有 callback 执行线程和顺序保持；fencing 后需要同步禁止失效回调做有副作用的 finalize。

### 7.3 接管与旧写入的竞态

故障接管必须以一次受保护的控制事务建立边界：比较旧 owner/epoch、生产者状态及相关旧 head，
冻结旧历史区间、更新 rank 归属和恢复计划版本。对已失效来源，撤销/推进生产者代次，
让它不能在恢复边界之后继续发布旧 rank 的有效更新。

如果来源同时服务其他 rank，不能简单把“某个 rank 的迁移”当作“整个来源已死亡”。
健康迁移采用 rank 写入 admission 冻结、等待已入队序号 durable、固定截点，再 CAS 切换。
故障路径以成员会话过期和事务 fencing 为依据，不能只根据 RPC 超时推断旧 owner 已失效。
所有与 owner 切换相关的读回和多键 CAS 必须使用满足线性一致性的控制读写。

## 8. 快照、恢复、迁移与回收

### 8.1 快照必须来自已提交投影

当前内存状态可能包含尚未提交、甚至日志入队失败的对象。
如果直接把在线内存快照标记为某个 durable prefix，会把不属于该 prefix 的更新写进检查点，
导致回放边界错误。仅“读取 prefix 后复制内存”无法修复这个问题。

![图 6：从已提交投影构建检查点](assets/xmfs-shared-metadata/06-committed-checkpoint.svg)

<details>
<summary>图 6 Mermaid 图源</summary>

```mermaid
flowchart LR
    LIVE[在线元数据：可领先于提交头] --> RPC[业务查询与更新]
    H[固定已提交边界 S] --> WAL[读取已提交 WAL]
    WAL --> P[临时 StandbyMetadataStore 和 Applier]
    P --> SNAP[序列化完整恢复投影]
    SNAP --> SEALED[XMFS 发布 chunks 和 manifest]
    SEALED --> CAS[CAS 发布 checkpoint 引用]
    CAS --> TAIL[保留 S 之后的日志及必要历史根]
    LIVE -.不能直接标记为 S.-> SNAP
```

</details>

首版由周期性检查点任务或受控 worker 从已提交历史重建投影：

1. pin 一个 RecoveryPlan 和边界 S，固定每个来源区间及必要全局依赖版本。
2. 从上一个有效 checkpoint 回放到 S，在临时状态中生成一致投影。
3. 序列化分区元数据、所需 descriptor/allocator 状态、版本与删除信息；检查完整性。
4. 对所有 chunk 和 snapshot manifest 执行 `PutAndSeal`。
5. CAS 发布新 checkpoint 引用，同时保留 S 之后已提交尾部及新的活动来源。
6. 保留上一有效快照及其完整可恢复后缀，确认所有引用关系后才允许裁剪。

这不要求某一 Standby 进程长期保存该分区的全部内存状态。
但系统仍然需要后台检查点计算，否则只能一直保留日志、故障后从头回放。
若为了效率增加持续提交投影缓存，应将它作为可重建优化，不能重新成为唯一恢复副本。

### 8.2 快照包含什么

| 类别 | 必要内容与恢复处理 |
| --- | --- |
| 对象元数据 | tenant、key、size、状态、版本、replica descriptors、校验信息 |
| 删除与覆盖 | 足以阻止旧历史复活对象的版本或 tombstone；保证覆盖历史的顺序一致 |
| Segment/VSegment | 可重建布局、分配状态及与对象引用的对应关系 |
| 未完成写入 | 仅承诺当前格式能恢复的状态；对缺失 reservation/in-flight 信息执行明确的清理/重试策略 |
| 归属信息 | rank、epoch、checkpoint 覆盖区间和来源代次 |
| 全局依赖 | 使用明确版本的共享目录/配置/segment 信息，避免不同 rank 覆盖全局状态 |
| 文件格式 | schema、编码版本、chunk 长度、digest、总量、来源边界和依赖清单 |

不能把本地虚拟地址当作另一个节点可用的对象地址。
descriptor 中与存储节点相关的信息必须通过既有协议验证并重绑定；失活节点上的对象字节
能否读取仍取决于副本或存储节点恢复，不由 XMFS 元数据共享保证。

### 8.3 为什么需要多代来源恢复目录

假设一个 rank 先属于 A，后迁移到 B，再由 C 接管。
B 的新日志通常只包含迁移后的增量；如果 B 没有把迁入存量重新持久化，
C 只读取 B 的日志就会漏掉 A 时期已经存在、但在 B 上没有再修改的对象。

![图 7：多代 owner 的来源历史与恢复目录](assets/xmfs-shared-metadata/07-multi-epoch-recovery.svg)

<details>
<summary>图 7 Mermaid 图源</summary>

```mermaid
flowchart LR
    A[A 拥有 rank，epoch 7] --> R1[A 流的已提交区间]
    R1 --> BASE[共享 checkpoint 或可追溯旧历史]
    BASE --> B[B 拥有 rank，epoch 8]
    B --> R2[B 流的已提交区间]
    BASE --> PLAN[RecoveryPlan：基线 + 有序历史区间]
    R2 --> PLAN
    PLAN --> C[C 竞争成功，epoch 9]
    C --> RESTORE[按边界回放、重绑定、Ready]
```

</details>

`RecoveryPlan` 必须保留这个 rank 的历次有效区间及顺序。
同一来源流含多个 rank 的操作时，先校验原始来源序列连续，再按 rank 和代次过滤；
不能把过滤后不连续的局部序号误判成 WAL 缺口，也不能丢弃 REMOVE 等记录。
不同来源的顺序由归属 epoch 和明确的切换边界决定，不依赖跨节点壁钟排序。
跨 rank 事务仍维持当前能力，不在本设计中新增原子性承诺。

### 8.4 故障接管流程

![图 8：其他 SubMaster 的故障接管时序](assets/xmfs-shared-metadata/08-takeover-sequence.svg)

<details>
<summary>图 8 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant N as 候选 SubMaster
    participant E as etcd 控制平面
    participant X as XMFS
    participant P as 临时回放状态
    participant D as 存储节点
    N->>E: 竞争 rank，固定旧来源边界，获取新 epoch
    E-->>N: RecoveryClaim，尚未 Ready
    N->>E: PinRecoveryPlan，建立 GC 保护
    N->>X: ReadVerified：checkpoint 与所需来源区间
    X-->>N: 校验后的恢复数据
    N->>P: 按有效历史回放，检查缺口和依赖
    N->>N: 验证归属，将该 rank 状态物化
    N->>D: 校验存活、重绑定 segment / replica
    N->>N: allocator reconciliation，按需持久化修复
    N->>E: 再次校验 claim，发布 Ready 和新来源信息
    E-->>N: Ready 已确认
    Note over N,D: 此后按既有路由和重试规则服务请求
```

</details>

具体要求：

1. 检测到 owner 失联后，以既有租约/成员协议判断接管条件，CAS 保证只有一个赢家。
2. 归属先进入 Recovering，禁止客户端把未完成回放的节点视为可写 owner。
3. 建立固定恢复计划和 reader pin，加载 checkpoint，回放所有必要历史至冻结边界。
4. 先在临时状态中完成长度、hash、连续性、代次和依赖校验，再物化目标 rank。
5. 清理/重建 allocator 引用，校验存储节点存活；恢复不足时按当前规则让相关请求失败或重试。
6. 需要修复性日志时，先按现有 durable finalize 约束提交，再宣布 Ready。
7. Ready 发布前再次 CAS 校验 claim，防止恢复过程中自己已失去归属。

`MaterializeReplayedState` 的复用应限制作用范围，避免覆盖新 owner 已有的其他 rank 或共享全局状态。
日志不可读和格式不支持时保持 Recovering/不可用；不能当成空 rank 启动。
接管流程自身必须可重入；进程在任一阶段崩溃后，新候选能根据控制目录继续或重新恢复。

### 8.5 健康迁移：Ready 不能只意味着内存收到了

健康迁移仍可保留现有源端 export、目标端安装的快速路径，但共享恢复证据必须先就绪：

```text
冻结该 rank 新变更
  → drain 该 rank 已入队操作，固定旧来源 durable 截点
  → 准备并发布共享基线，或保存足够的旧来源区间引用
  → CAS 切换 owner/epoch 与恢复计划
  → 目标安装元数据、验证存储与 allocator
  → 确认“目标此刻崩溃也能由第三方恢复”
  → 发布 Ready / 迁移 ACK
  → 源端清理内存；共享历史由 GC 决定何时回收
```

如果先 ACK、先删源端证据，再异步生成目标快照，就存在二次故障丢失窗口。
对接范围因此不仅包括普通后台 WAL 文件读写，还包括迁移恢复目录的发布时点。
健康迁移控制流程可以等待 drain/发布；这不改变普通 Put 请求的异步成功语义。

### 8.6 GC 与快照回退

GC 根包括：当前 head、当前和回退 checkpoint、各 rank 的所有必要来源区间、
迁移中的基线引用、活动 reader/checkpoint pin，以及结果未知的提交候选。
候选文件未被任何 head 引用不代表可以立即删除，它可能正位于“已发布、尚在 CAS”的窗口。

建议采用标记、宽限期、重新核验的两阶段删除。reader pin 的建立需与所选目录版本进行 CAS，
并与 GC 代次协调，避免“读到旧引用后、pin 生效前”发生回收。
读者续租失败应停止使用失去保护的视图，不能无限继续回放。

`DeleteBatchesThrough` 只能转成裁剪候选，不能立即删掉整个来源的早期文件：
同一来源可能仍被其他 rank、较旧快照或迁移计划引用。
只有已验证 checkpoint 覆盖了所有相关历史消费者，才能推进相应 compaction floor。
回退旧 checkpoint 必须保留其后完整日志；“只保留上一份快照文件”不足以支持回退。

## 9. 代码改造清单

以下路径均相对 Mooncake 仓库，针对第 2 节所述代码基线。
新文件名为建议，实施时可调整，不代表已经提交实现。

| 模块/现有路径 | 改造内容 | 规模/风险 |
| --- | --- | --- |
| `mooncake-store/include/ha/oplog/oplog_batch_storage.h` | 抽取存储接口，保留 KV 实现的兼容入口 | 中；防止调用端漏改 |
| `mooncake-store/src/ha/oplog/oplog_batch_storage.cpp` | 现有 KV 路径继续保留，作为回归对照 | 小到中 |
| 新增 `ha/oplog/xmfs_oplog_batch_storage.*` | 正文/manifest 发布、head CAS、幂等和结果解析 | 中高；提交正确性的核心 |
| 新增 `ha/storage/xmfs_blob_store.*` | 文件读写、发布/可见性屏障、hash、能力探测 | 中；依赖 XMFS 接口成熟度 |
| 新增 `ha/oplog/oplog_commit_catalog.*` | producer/session、head、rank claims、unknown 处理 | 中高；控制平面一致性 |
| `ha/oplog/ordered_oplog_writer.*` | 保持请求入队和组批语义；适配新错误分类/失效回调防护 | 小到中，不应重写业务顺序 |
| `ha/oplog/oplog_types.*` 与 manifest codec | 承载 admission 时捕获的上下文，按 sequence 绑定；保留正文编码兼容并校验新清单格式 | 中；不能在后台重取当前 epoch 代替 |
| `ha/oplog/oplog_batch_standby_reader.*` | 从具体 KV storage 改成注入接口；固定视图与读 pin | 中 |
| `ha/snapshot/object/snapshot_object_store.*` | 适配 XMFS；上传返回不能早于可靠发布 | 中 |
| `ha/snapshot/batch_oplog/*` | 分区检查点、边界、manifest、回退与 GC 引用协调 | 高；当前分区流缺少完整路径 |
| `ha/standby_metadata_store.*`、`ha/oplog/oplog_applier.*` | 复用 codec/回放；审计恢复字段、删除与顺序语义 | 中，依赖业务覆盖范围 |
| 新增 `ha/recovery/partition_recovery_catalog.*` | 多代来源区间、分区依赖、归属事务、Ready 证明 | 高 |
| 新增 `ha/recovery/partition_recovery_coordinator.*` | checkpoint + WAL + 物化 + 重绑定的可重入编排 | 高 |
| `src/master_service.cpp` 初始化与恢复区 | backend factory；替换单旧 owner 恢复假设；接管/迁移挂接 | 中高；改管理流程，非 Put 同步化 |
| `src/master_service.cpp` PutStart/PutEnd | 保持分配、可见、入队、返回顺序；补服务端 rank admission 标识 | 小，需明确回归约束 |
| VSegment 及 segment 恢复模块 | 审计 reservation、对象引用重建、重复恢复及空间回收安全 | 中到高；不能被共享文件掩盖 |
| `hot_standby_service.*` 及环形互备运行编排 | 增加模式选择；XMFS 验收后关闭持续跟随，不删除可复用回放代码 | 中 |
| 配置、指标、工具、CMake 与测试 | 依赖探测、feature gate、审计工具支持新布局 | 中 |

最小试验可以只替换 batch 存储，但那只能证明载荷搬迁。
要实现“去掉指定 Standby，任意合格节点可接管”，必须一起交付检查点、历史目录、fencing、
Ready 编排和 GC；只改 `WriteBatchAndAdvancePrefix` 不够。

## 10. 部署、升级与回滚

### 10.1 建议配置与启动检查

以下是提议的新配置，不能直接当成当前版本已经支持的命令行参数：

```yaml
oplog_payload_backend: xmfs       # etcd | xmfs，默认保持 etcd
xmfs_root: /mnt/xmfs/mooncake
recovery_mode: shared_replay      # standby | shared_replay
xmfs_require_publish_barrier: true
xmfs_failure_policy: fail_closed
checkpoint_enabled: true
checkpoint_scope: rank
```

batch 大小、重试与超时先沿用现有配置；检查点周期、保留量、读 pin TTL 应通过容量和 RTO 测试确定。
启动时检查挂载池身份、读写权限、格式兼容、发布/可见性能力、会话和 etcd 事务支持。
所有有资格接管的 SubMaster 必须指向同一有效共享池，不能只因为挂载路径字符串相同就判定成功。
启动恢复必须区分“新建空流”和“已存在 head 但后端不可用”，后者不能静默初始化为空。

XMFS Host 的重启挂载必须使用正确的恢复模式；应固定并验证 pool 身份、格式版本和 replay 配置。
不得在恢复流程中使用会重新格式化已有元数据的初始化路径。[X6]

### 10.2 分阶段启用

1. **能力验证阶段：**保持现有权威后端与 Standby；在实验集群验证 XMFS 发布、读视图和故障域。
2. **存储验证阶段：**以模拟器和隔离集群验证新 storage 的提交协议；业务仍保留原异步语义。
3. **共享恢复阶段：**启用分区目录、检查点和独立候选冷恢复；与现有结果做一致性对照。
4. **迁移与二次故障阶段：**验证多次归属切换后第三个节点恢复、GC 与回滚。
5. **停止持续 Standby：**完整验收通过后，才在 XMFS 模式关闭持续跟随与固定互备要求。

旧后端和运行方式由配置保留。shadow 校验不能被解释成“两个后端任意一个成功就算 durable”；
实验期间必须明确唯一权威提交头，避免两条不同历史同时被恢复端接受。

### 10.3 旧数据迁移与回滚条件

建议首版使用受控切换：暂停受影响 rank 的新变更，drain 旧 Writer，固定旧 KV head；
复制并验证必要 WAL、快照和来源区间，建立 XMFS head 与恢复目录；
再 CAS 切换统一 format/backend 标记，最后由新 Writer 恢复服务。

迁移前必须确认全部候选恢复节点支持新格式，旧 reader 不得在切换后继续承担接管。
不要求一次迁移所有集群，但每个选定切换单元必须拥有清晰的唯一权威历史。
原 KV 日志在切换验证期内保留为恢复材料；“保留”不代表它会继续收到新 XMFS 提交。

在 XMFS 尚无新权威提交前，可撤销切换；产生新提交后若要回到旧后端，
需要反向导出完整新增历史并在受控边界切换，或让旧后端 reader 具备新格式读取能力。
不能简单改配置回到旧 KV prefix，否则会丢掉切换后的更新。

## 11. 测试、指标与验收

### 11.1 必测场景

| 编号 | 场景 | 通过标准 |
| --- | --- | --- |
| T01 | 阻塞新后端后执行 PutEnd | 仍成功且本地可见；head 不推进，保持当前语义 |
| T02 | PutEnd 日志入队失败 | 保持当前返回行为并告警；不伪造已持久化状态 |
| T03 | 多个节点并发写各自来源流 | 不覆盖，序号连续；错误路径不泄漏跨流状态 |
| T04 | 阻塞 Host mailbox 处理 | 当前缺陷可复现；新屏障不能提前成功或推进 head |
| T05 | Host 发布期间 ENOSPC/EIO、部分 extent 成功 | 整体发布失败，不进入 head，不执行 durable callback |
| T06 | 部分写、EINTR、短读、长度/hash 错误 | 完整处理或明确失败，不能读取半个 batch |
| T07 | 文件发布前后、CAS 前后分别杀 owner | 未提交文件不被回放；已提交范围完整恢复 |
| T08 | etcd 提交成功但响应丢失 | 读回解析同一 batch，不重复 callback、不写不同内容 |
| T09 | 旧 owner 暂停，接管后旧进程恢复 | producer/rank fencing 生效；不能发布旧代次或释放新 owner 资源 |
| T10 | 两个候选同时接管 | 只有一个归属赢家；失败者不能 Ready |
| T11 | 旧 FD、旧 inode 大小、缓存未追赶 | read adapter 等待正确可见视图后得到完整数据 |
| T12 | 在线内存领先于 head 或入队失败时做快照 | 快照仅包含被固定提交历史证明的状态 |
| T13 | 覆盖、REMOVE、多个归属 epoch 的回放 | 对象不复活，历史顺序不依赖壁钟 |
| T14 | A 迁到 B 后 B 立即故障，由 C 接管 | A 的存量和 B 的已提交增量均可恢复 |
| T15 | 检查点发布/接管中途崩溃并重复执行 | 流程可重入，不污染其他 rank |
| T16 | 长恢复期间并发 GC 与 pin 续租失败 | 有效读者不丢历史；失去 pin 后安全停止 |
| T17 | 快照损坏，回退上一快照 | 具有完整后缀才允许恢复，不跳过损坏的权威历史 |
| T18 | 存储节点死亡、segment 重挂载、allocator 重建 | 元数据与数据可用性分开判断；不重复分配仍被引用空间 |
| T19 | XMFS Host/写节点/读节点分别故障与重启 | 对每种声明的故障域给出可重复的验证结果 |
| T20 | 全池掉电或介质丢失 | 只在后端确有持久化/复制支持时声明可恢复，不能由进程崩溃测试推导 |
| T21 | 有 head 但 XMFS 暂不可达 | 节点不可 Ready，不初始化为空流 |
| T22 | 旧 reader、迁移中断、逆向回滚 | 格式门禁有效，权威历史不分叉、不静默退回旧 prefix |

T04/T05/T11 是 XMFS 接入门槛，不能用 Mock 成功结果替代真实跨节点验证。
Mock 适合验证 Mooncake 协议分支；真实硬件和内核测试用于证明其依赖契约。

### 11.2 运行指标

建议增加：

- `visible_minus_committed_seq`、日志入队失败数、队列积压和最老未提交记录年龄。
- batch 写入、发布屏障、manifest 发布、etcd CAS 各阶段耗时与错误数。
- outcome-unknown 数、解析耗时、fencing 数及 Writer 终止原因。
- checkpoint 覆盖边界、尾部日志量、各 rank 历史区间数量与共享空间使用量。
- reader pin 数与续租失败、GC 阻塞根、orphan 大小、不可读提交引用数。
- 接管检测、归属竞争、快照加载、回放、重绑定和 Ready 各阶段耗时。

在线可见序号与 durable 序号可以衡量已排队日志的滞后，但对“入队失败且没有序号”的更新，
还必须单独统计错误，不能仅用序号差宣称精确 RPO。

### 11.3 验收标准与最终效果

1. PutStart/PutEnd 的请求语义与现有行为一致，普通请求没有新增共享提交等待。
2. 在声明的 XMFS 故障域内，每个已确认 head 引用的数据都可由独立节点完整读取和校验。
3. 三节点验证覆盖多次迁移与二次故障，无需指定 Standby 内存状态即可恢复。
4. 已失效 owner 和落后代次不能提交；缺历史、坏文件和依赖不完整都不能 Ready。
5. checkpoint 与 GC 并发压力下不破坏任何活动恢复链；回滚不依赖过期 KV 数据。
6. 用实际对象数、日志量和拓扑测得 RTO，满足项目目标后再关闭持续 Standby。

接管耗时近似为：

```text
RTO = 故障检测 + fencing/归属竞争 + 快照加载
    + 未覆盖日志回放 + 物化/重绑定/校验 + Ready 发布
```

相比热 Standby，故障后临时加载可能增加 RTO；快照越新、尾部越短，冷恢复越快。
可选的预读缓存可以缩短恢复时间，但不能成为唯一正确性依赖。
保留异步业务语义意味着 ACK 到持久化之间的风险窗口依然存在；后端长时间不可用时窗口可能扩大。

## 12. 工作量、收益与实施顺序

### 12.1 工作量估算

下表为熟悉当前 HA/allocator 代码的工程师的人周估算，包含开发与对应验证，允许部分并行。
它是方案评估，不是交付承诺。**前提是 XMFS 提供并通过发布/可见性契约验证**；
内核接口研发、硬件搭建和介质故障恢复能力建设另计。

| 阶段 | 交付物 | 人周 | 难度 |
| --- | --- | --- | --- |
| P0 | 明确 XMFS 故障域与接口契约，跨节点验证脚本和接入判定 | 0.5–1 | 高，外部依赖最强 |
| P1 | storage 抽象、BlobStore、XMFS batch/manifest、head CAS 与 unknown 解析 | 1.5–2 | 中高 |
| P2 | reader 固定视图、分区恢复目录、生产者/归属 fencing、冷恢复编排 | 1.5–2.5 | 高 |
| P3 | 已提交投影检查点、来源历史、GC、健康迁移和二次故障闭环 | 1.5–2.5 | 高 |
| P4 | 故障注入、性能和 RTO 验证、升级回滚、灰度和运维交付 | 1–2 | 高 |

完整方案约 **6–10 人周**，实际受现有恢复缺口及 XMFS 成熟度影响。
单做文件后端 PoC 大约 **1–2 人周**，但不包含“去掉 Standby 且任意节点可靠接管”的验收。
如果 allocator/reservation 恢复审计发现业务日志信息不足，需要单独追加修复范围，不能藏在估算中。

### 12.2 哪些收益可以期待

| 方面 | 预期效果 | 代价或限制 |
| --- | --- | --- |
| 恢复部署 | 消除对固定 Standby 和其进程内存的依赖 | 必须维护共享后端和恢复目录 |
| etcd | WAL 正文与大快照移出，提交头保持较小 | 每批控制事务仍存在，多 rank 比较有成本 |
| 日志恢复 | checkpoint 后仅回放尾部，候选节点可按需加载 | 快照、索引与 GC 是新增系统复杂度 |
| 业务接口 | PutStart/PutEnd/Get 外部调用不变 | 不提供客户端成功写入的零丢失保证 |
| 故障处理 | 第三方节点可接手历次迁移后的有效历史 | 元数据恢复不等于对象数据副本恢复 |
| 性能 | 大载荷不经 etcd；可批量写共享介质 | 增加文件发布屏障，可能提高后台提交延迟 |

### 12.3 推荐实施次序

先完成 P0，明确 XMFS 是否能承诺所需文件发布与故障域。
再完成 P1 的协议与现有业务语义回归，验证“后台可换、客户端不变”。
随后完成 P2/P3，重点验收多代来源、迁移后再次故障、快照边界和 GC。
最后通过 P4 的实际 RTO 与故障测试，再移除 XMFS 模式下的持续 Standby 跟随。
如果 P0 未通过，保持现有权威恢复方案；不以降低后台 durable 定义来绕过外部能力缺口。

## 13. 源码参考

以下链接固定到本文核对的版本。文中新增接口均为建议设计，不能在这些源码中按同名 API 查找。

- [XMFS PR 30639 讨论与补丁入口](https://gitcode.com/openeuler/kernel/pull/30639/discuss)。
- [M1：PutEnd 本地发布、异步日志及成功返回](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L10449)。
- [M2：AppendOpLogVisibleBeforeDurable 与 durable finalize 入口](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17508)。
- [M3：PutEndVisibleBeforeBatchRecordDurable 测试](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/tests/ha/master_service_ha_test.cpp#L5799)。
- [M4：batch 与 durable prefix 的原子 KV 提交](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/oplog/oplog_batch_storage.cpp#L342)。
- [M5：OrderedOpLogWriter 接口](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/ha/oplog/ordered_oplog_writer.h#L44)。
- [M6：reader 当前直接构造具体 storage](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/oplog/oplog_batch_standby_reader.cpp#L27)。
- [M7：partitioned streams 暂无快照和 compaction](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/hot_standby_service.cpp#L214)。
- [M8：来源流恢复与物化编排](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17229)。
- [M9：VSegment reservation 回放限制](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/vsegment/vsegment_ha.cpp#L335)。
- [M10：HaKvBackend 的事务与详细写结果](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/ha/kv/ha_kv_backend.h#L131)。
- [M11：Writer 装配及 producer view 条件](https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17145)。
- [X1：XMFS 文档与挂载模式](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/Documentation/filesystems/xmfs.rst)。
- [X2：XMFS fsync 与发布分支](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/file.c#L3526)。
- [X3：mailbox 后台发布、Host 处理及错误回收](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/mbox.c#L303)。
- [X4：Host 发布日志与 UPDATE extent 处理](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/gc.c#L1473)。
- [X5：read 不主动回放的路径说明](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/file.c#L2039)。
- [X6：XMFS Host 初始化和恢复挂载分支](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/super.c#L1136)。
- [X7：共享内存从节点发布仅等待入队的直接证据](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/file.c#L2934)。
- [X8：lookup 路径中的日志追赶](https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/namei.c#L1437)。

[M1]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L10449
[M2]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17508
[M3]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/tests/ha/master_service_ha_test.cpp#L5799
[M4]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/oplog/oplog_batch_storage.cpp#L342
[M5]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/ha/oplog/ordered_oplog_writer.h#L44
[M6]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/oplog/oplog_batch_standby_reader.cpp#L27
[M7]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/hot_standby_service.cpp#L214
[M8]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17229
[M9]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/vsegment/vsegment_ha.cpp#L335
[X1]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/Documentation/filesystems/xmfs.rst
[X2]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/file.c#L3526
[X3]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/mbox.c#L303
[X4]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/gc.c#L1473
[X5]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/file.c#L2039
[X6]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/super.c#L1136
[X7]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/file.c#L2934
[X8]: https://gitcode.com/qiao-yifan4/idea/blob/b96b7f9a65e30e285368c5632e17e527287ebed2/fs/xmfs/namei.c#L1437
