# CVM 与 SubMaster 架构设计说明书

| 项目 | 内容 |
| --- | --- |
| 文档版本与日期 | V2（2.0），2026-11-27 |
| 分支与基线 | `sy-supercache-snapshot-1113@b3212a9868f11bcf6507821b82caa1b997510be2` |
| 架构性质 | 保留当前实现分析，增加 V2 目标架构；新增能力均待实现，不包含 XMFS 接入 |
| 配套文档 | [需求分析说明书](requirements-specification.md)、[功能设计说明书](functional-design.md) |

## 1 架构概述

**阅读约定：**未标记 V2 的原有分析描述当前代码；标记“V2 新增设计／待实现”的小节和图
描述目标能力。源码引用保留 V1 的 `c577344d`，`b3212a98` 的新增内容是原说明书。
当前代码没有集群唯一主 CVM，也没有下面的独立三类心跳、rank 共享快照及 Store 健康决策闭环。

当前系统采用“各进程持有控制组件、etcd 保存共享控制状态、多个 SubMaster 分担元数据、
客户端直接访问数据节点”的结构。CVM 并非额外部署的一台中心化元数据服务器，
而是每个 Master 进程内由 Supervisor 持有的 `CvmController`。

Supervisor 选择节点当前运行方式。处于 serving 阶段时，`WrappedMasterService/MasterService`
承担所属分区的元数据服务；处于 Standby 阶段时，控制器维护指定来源的回放。
开启环互备后，一个 serving SubMaster 还可通过独立运行时跟随其他 rank 的来源流。

![架构图 1 V2 目标组件及独立控制数据通道（待实现）](assets/architecture-1.svg)

<details>
<summary>展开组件图 Mermaid 图源</summary>

```mermaid
flowchart TB
    subgraph PA[Master A 进程]
        CA[CVM A：leader] -->|已提交任务| A[SubMaster A：服务自己的 rank]
    end
    subgraph PB[Master B 进程]
        CB[CVM B：follower] --> B[SubMaster B：服务与 rank 备份]
    end
    CA <-->|CVM lease、任期与决策| E[etcd：控制记录与来源日志]
    CB <-->|独立 CVM lease 与 watch| E
    A <-->|独立服务 lease 与 oplog| E
    B <-->|独立服务 lease 与 rank 回放| E
    STORE[Store：PSegments 与对象字节] -->|独立 Store lease 与物理 UB 计数| E
    A -->|已提交状态快照| SNAP[共享持久化快照存储]
    SNAP -->|快照与日志恢复| B
    E -->|路由与健康 watch| SDK[客户端：本地路由与健康缓存]
    SDK -->|元数据请求| A
    SDK -->|健康副本读写| STORE
```

</details>

图是 V2 目标；当前双角色运行时仍是可选能力，默认关闭环互备时，不能把每个 serving SubMaster 都视为热备。
对象数据传输不经过 CVM 控制记录，元数据恢复也不能替代已失效 Store 上对象字节的副本恢复。

## 2 部署入口与模块职责

### 2.1 CVM 与非 CVM 模式

Supervisor 在 HA 后端为 etcd，且 `cluster_id/local_hostname` 非空时要求启动 CVM。
该条件不要求 `submaster_count > 1`，所以“只部署一个 SubMaster”仍可能使用 CVM 路径。
控制器无法启动时，所要求的 CVM 模式拒绝退化为另一个单主选举流程。[A1]

非 CVM 分支才使用通用 leader coordinator 竞争 leadership session。
CVM serving 分支使用控制器给出的角色，不能把其他 HA 后端的 leadership lease、
producer view 保护和恢复条件直接套用到本分支。

### 2.2 模块分工

| 模块 | 核心职责 | 不承担的职责 |
| --- | --- | --- |
| `CvmController` | 注册/保活、控制视图缓存、角色、rank 补位/配对/接管、watch | 对象字节存储、全部对象元数据持有 |
| `EtcdViewStore` | 共享记录编解码、范围读取、lease 关联、归属 CAS、迁移意图 | 业务内存的同步更新与资源重绑定 |
| `CvmMembershipCoordinator` | 将角色/成员变化桥接到 Supervisor，唤醒等待或停止当前 RPC server | 独立决定新的 rank owner |
| `MasterServiceSupervisor` | Standby、晋升、恢复、RPC 启停、降级和退出 | 为每次对象访问重查 etcd |
| `MasterService` | 本地对象状态、slot 服务门控、分配、迁移导入导出、恢复物化 | 决定所有节点的最终成员存活 |
| `PartitionRouter` | 客户端读取控制状态，建立 slot 到目标的本地映射 | 检查目标是否已完成 slot 数据安装 |
| `SlotOwnerHeartbeat` | 重算本机归属，触发 slot 差异处理和重试 | 定期把每个 slot owner 写回 etcd |
| `SlotMigrator` | released/gained 集合，成功获得与待重试集合 | 自行搬运字节或实现日志协议 |
| `InterMasterRpcClient` | peer 发现/连接、定向读写、导出/ACK、远程分配与释放调用 | 把所有跨节点操作组合成分布式事务 |
| `OrderedOpLogWriter` | 预留、入队、成批、连续提交、durable waiter/callback | 把 PutEnd 成功自动变成持久化成功 |
| `HotStandbyService` | 按来源读取/回放、追平、导出恢复上下文 | 为 CVM 分区流自动提供完整快照与裁剪 |
| `VSegmentService` | 分区布局、quota 内分配和 epoch 检查 | 从缺失的历史自动推断全部活跃 extents |

### 2.3 V2 职责划分（新增设计／待实现）

| 角色/组件 | V2 职责与边界 |
| --- | --- |
| CVM leader | 唯一决定初始化、归属、备份、迁移、接管和健康变化；不承担普通对象 RPC |
| CVM follower | 独立保活、观察控制状态、参与下一轮选举；管理变更重定向主 CVM，不自行 CAS 争抢 rank |
| SubMaster 服务运行时 | 独立服务 lease；执行当前任务，验证 owner 代次和就绪门；一个进程可有多个 serving/backup rank |
| rank 备份运行时 | 每 rank 隔离物化状态和恢复游标；同一来源可共享读取，不能共享 rank 的就绪或删除状态 |
| 快照与恢复协调器 | 维护已提交镜像、快照发布、来源目录、恢复 pin 和裁剪边界；复用现有 snapshot 框架 |
| Store 心跳上报器 | 独立向 etcd 上报 lease 与物理 UB 健康事实，不决定集群 VSegment 状态 |
| 健康视图消费者 | SubMaster/SDK 通过 watch 建本地缓存、依赖索引和描述符失效门；不逐请求访问 etcd |

`SlotOwnerHeartbeat` 是本机归属/就绪的 reconcile 循环，继续保留，不能用它代替 SubMaster 的服务保活。
Master 挂载关系在 V2 绑定 SubMaster 服务身份；不能继续用 CVM lease 表示数据面仍可服务。

## 3 分区与路由模型

### 3.1 key 到 slot

`KeySlot(tenant,key)` 使用 CRC32C，默认 tenant 对用户 key 哈希；非默认 tenant 对
`tenant + '\0' + key` 哈希。最终使用 `hash & (S-1)` 得到 slot。
S 默认为 16384，启动前可由 `MC_STORE_PARTITION_SLOT_COUNT` 指定为合法正二次幂。
客户端、服务端与集群元数据不一致时会拒绝对应加载或启动。[A2]

这里的 tenant 前缀保证不同租户的 key 命名空间参与路由；不表示不同租户绝不会哈希到同一 slot。
哈希分区不是物理介质隔离策略。

### 3.2 显式 RingSlot 模型

新模型把 slot 映射到稳定 rank，再读取该 rank 的 owner：

```text
rank = floor(slot * G / S)
rank r 的 slot 区间 = [ceil(r*S/G), ceil((r+1)*S/G))
owner = ring_slots[rank].primary_id
```

两个公式分别使用向下和向上取整，G 不整除 S 时仍无空洞和重叠。
例如 S=16、G=3 时，rank 0/1/2 分别覆盖 `[0,6)`、`[6,11)`、`[11,16)`。
G 在创建后固定，新增节点只改变 rank owner，不把运行期新增节点数直接当成新的 G。

`RingSlotAssign` 保存 `rank/primary_id/standby_ids/state/migrating_to_id/epoch`。
归属记录不绑定 lease；成员存活由 `masters/<id>` 的 lease 判定。
同一个 owner 可以出现在多个 rank 上，因而 G、存活 Primary 数和进程数不必相等。

### 3.3 旧模型与回退

旧路径读取成员，按 etcd `create_revision` 升序、相同时按 master id 排序，
按 `submaster_count` 选取 primary 列表，再为每个 primary 放置 128 个虚拟节点。
slot 归顺时针最近虚拟节点所属成员。排序不使用本地注册墙钟，也不以可能滞后的 role 字段为主依据。

![架构图 2 新旧路由模型与服务门控](assets/architecture-2.svg)

<details>
<summary>展开路由图 Mermaid 图源</summary>

```mermaid
flowchart TD
    KEY[tenant 与 key] --> HASH[KeySlot 得到 slot]
    HASH --> HAS{存在有效 RingSlot 归属视图}
    HAS -->|是| RANK[用固定 S 和 G 计算 rank]
    RANK --> OWNER[读取该 rank 的 primary_id]
    OWNER --> MISS{目标存在}
    MISS -->|是| TARGET[目标 SubMaster]
    MISS -->|否| RETRY[无可用路由或等待重试]
    HAS -->|无记录或兼容回退| MEMBERS[读取并按 create_revision 排序成员]
    MEMBERS --> LIMIT[按 submaster_count 选择列表]
    LIMIT --> RING[128 虚拟节点的一致性哈希环]
    RING --> TARGET
    TARGET --> GATE[服务端检查 expected、ready 和迁移写屏障]
```

</details>

图表示总体模型选择。具体错误分支有差异：客户端 `LoadFromEtcdSnapshot` 在 RingSlot
读取失败时也尝试旧环；服务端控制缓存读取失败一般保留旧视图。
显式模型已启用后，回退结果不一定等同当前 etcd 归属，因此相关告警不是严格 fencing。[A3]、[A4]

### 3.4 四种版本不能混用

| 版本 | 产生与使用位置 | 边界 |
| --- | --- | --- |
| 成员 `create_revision` | etcd 注册键创建元数据 | 用于先后排序；同名键重新创建具有新 revision |
| `RingSlotAssign.epoch` | 每次归属记录 CAS 后加一 | 配对变化也可能推进，不是只有 owner 变化才推进 |
| `PartitionRoute.route_epoch` | 数字 partition 路径由相关控制视图 revision 派生；命名 partition 可使用显式记录 | 不能替换成任意 rank epoch 或 Writer 序号 |
| producer view / durable prefix | OpLog 发布隔离与连续提交 | CVM 使用 `view_version=0`，不自动获得非 CVM 任期发布保护 |

allocator 还可能使用自己的状态代次；其语义按 VSegment/PSegment 实现处理。
控制视图 revision 推进，只说明路由观察版本改变，不证明对象数据或日志已经持久化。

### 3.5 V2 身份与 fencing（新增设计／待实现）

| 维度 | 推进条件与用途 |
| --- | --- |
| `leader_term` | 每次成功获得 CVM leadership 原子递增，持久保存；控制写比较有效 leader 记录、租约身份和任期 |
| 角色 `incarnation` | 每次注册新进程生成，CVM/SubMaster/Store 各自持有；拒绝旧进程覆盖新注册 |
| rank `owner_epoch` | owner 或 owner incarnation 改变时推进；服务准入、rank 日志归属和安装使用；备份替换不推进 |
| 归属 CAS `epoch` | 归属记录任意修改均可推进，包括备份变化；用于并发更新，不替代 `owner_epoch` |
| source producer token | 每 SubMaster 来源流的合法 producer incarnation 与服务 lease；约束该来源的日志与 prefix 发布 |
| `health_epoch` | 主 CVM 每次发布有效健康变化时推进；缓存拒绝旧事件，故障恢复也生成新版本 |

来源流仍跨 rank。producer token 防同一来源的旧进程继续写；rank owner token 防已迁出的 rank 操作
混入仍合法服务其他 rank 的来源流。按触及的 rank 验证日志归属与封存边界，不能因同一批次其他 rank
合法就放过旧 owner 条目，也不能用 `view_version=0` 作为该验证的证明。详见功能设计 F17。

## 4 成员与角色控制

### 4.1 初始化与分配

`CvmController::Start` 获取 lease、注册成员、读取/保存 cluster_meta、加载缓存，
再启动 keepalive、members watch、ring_slots watch 和 membership 协调线程。
HTTP 管理服务由配置决定是否启动，启动失败的处理与 CVM 核心注册成功并不等价。[A5]

单独首启节点可创建 G 个 rank，初始 epoch=1：第一个 rank 是其原生职责，其余由它兼管。
bootstrap 使用按键创建保护并发；缺失 rank 有修补路径。若无记录时多个成员已同时存在，
代码退避后告警并保持旧模型，不自动发起等价的单节点 bootstrap。

成员协调每轮按下列顺序尝试推进，再计算角色：

1. 尝试晋升死 Primary 的 rank，优先现有存活 Standby。
2. 本机未归属时，按最早未归属成员顺序认领死 rank、兼管 rank，或加入 Standby。
3. 无可分配待命成员且死 rank 无存活 Standby 时，由确定性选择的存活节点兼管。
4. 变化后刷新视图，决定本机角色并通知 Supervisor。

已拥有 rank 的成员不会因为另一个节点注册排序靠前/靠后就自动重分全部显式归属。
迁移目标也被判为 Primary，以便运行其 driver；slot 门控负责避免提前服务。

### 4.2 进程服务生命周期

![架构图 3 V2 独立 CVM 与 rank 生命周期（待实现）](assets/architecture-3.svg)

<details>
<summary>展开服务阶段图 Mermaid 图源</summary>

```mermaid
stateDiagram-v2
    state CVM {
        [*] --> Candidate
        Candidate --> Leader: 租约与事务赢得新任期
        Candidate --> Follower: 已有有效主
        Follower --> Candidate: 主 lease 过期
        Leader --> Follower: 失去控制租约
    }
    state Rank {
        [*] --> Unassigned
        Unassigned --> BackupSyncing: 主 CVM 指派备份
        BackupSyncing --> BackupReady: 基线与日志连续
        BackupReady --> Restoring: 主 CVM 提交接管任务
        Unassigned --> Restoring: 初始化或共享快照恢复
        Restoring --> Serving: 恢复与持久化检查点通过
        Restoring --> RecoveryBlocked: 材料不完整
        RecoveryBlocked --> Restoring: 补齐材料后重试
        Serving --> Fenced: 服务 lease 或 owner 失效
        Fenced --> Restoring: 新代任务重新授权恢复
    }
```

</details>

上图表示 V2 两套独立生命周期：CVM 换主不自动改变本机 SubMaster 角色；rank 的恢复失败
不应拖停本机其他已就绪 rank。当前实现中的 Listening/Serving 是进程阶段，并不意味着全部 slot 已 Ready。
服务可能已监听、但部分 slot 尚待导入，客户端会收到 `SLOT_MIGRATING`。

有上游时，Supervisor 通过 `PromoteStandbyAndExport` 进行最后追平并恢复上下文；
无上游时调用 `TrySelfRecoverFromOpLog`。自身恢复失败会拒绝服务；真正空启动也经过恢复生命周期。
对象存储复制义务等当前晋升不能恢复的状态可能导致 `NOT_SUPPORTED`，不能被忽略。[A1]

### 4.3 控制线程与失效边界

| 执行单元 | 典型触发/周期 | 作用 |
| --- | --- | --- |
| 注册 keepalive | lease 保活调用 | 维护成员键存活；独立于耗时 VSegment 初始化 |
| members/ring watch | etcd 事件及重建 watch | 推动缓存与角色/slot 刷新 |
| membership loop | 默认 5 秒 | 晋升、认领、配对、兼管和周期兜底 |
| SlotOwnerHeartbeat | 默认 5 秒，可 Kick | 重算 expected，驱动导入导出与待就绪重试 |
| InterMaster peer refresh | 默认 5 秒 | 更新可定向调用的成员地址 |
| reshard driver | 普通扫描 5 秒，未完成任务可 100 毫秒后重试 | 消费本机作为目标的持久化迁移意图 |
| 环互备运行时 | 开启后约 5 秒检查职责 | 跟随其他来源并编排 staging 领养 |
| Standby OpLog poll | 配置默认 1000 毫秒 | 获取已提交日志与追平 |

上述数值是调度或默认配置，不是端到端故障切换 SLA。
成员 keepalive 返回错误、缓存无法刷新、角色改变、RPC 停止和旧 Writer 停止之间仍需建立完整隔离证明；
固定版本代码没有把所有环节收敛成可直接声明的租约失效后严格停写协议。

### 4.4 V2 选主与无主行为（新增设计／待实现）

启动时先注册 CVM 并参与选举，再启动独立 SubMaster 服务注册和恢复。候选排序沿用
`create_revision/master_id`，只决定优先尝试顺序；真正赢家由 etcd 事务确定。
事务比较 leader 不存在及旧持久任期，将新 leader 记录绑定有效 CVM lease 并推进任期；失败者观察主。
同一轮只有一个成功者，排序优先者不可达时其他候选仍能获得 leadership。

所有修改归属、任务和健康的事务都验证 leader 身份与 term；leader 续租失效后立即撤销本地控制准入。
SubMaster 的服务准入与日志 producer 使用其自身 lease/owner token，不随正常 CVM 换主重启。
无主时暂停新初始化、迁移、接管及故障决策；已提交故障门继续生效。
主 CVM 执行耗时迁移、快照时不占用任何保活线程。

## 5 分区服务与资源架构

### 5.1 归属与就绪分离

MasterService 维护 `expected_owned_` 和 `ready_owned_`。
更新 expected 后，原有且仍归属的 Ready slot 可保留就绪，新获得 slot 初始不就绪。
`CheckSlotServiceability` 的返回是：Ready 为 OK，expected 但未 Ready 为 SLOT_MIGRATING，
其他为 SLOT_NOT_OWNED。未启用或尚未解析的兼容路径存在放行行为。[A6]

调用 `CheckSlotWritable` 的写入口在此之上检查 rank 的 kMigrating：迁出时拒绝这些写入，读路径仍可服务源端已 Ready 元数据。
该判断使用缓存，不是每个业务变更都对 etcd 做原子归属验证。

### 5.2 对象服务与跨 Master 通道

PutStart/UpsertStart 首先执行 owner 检查，必要时定向转发；GetReplicaList 也可向 owner 转发。
客户端缓存路由并使用按目标分组的批量调用。转发能力需要逐接口确认，
不能把所有写结束、删除和批量接口都假设成同一种无限转发协议。

InterMasterRpcClient 同时提供远程分配/释放能力，并使用 allocation token 避免旧释放请求
误释放同 key 的新分配。这与 rank epoch 是不同的保护维度。
通道存在不等于每次普通 Put 都由多个 SubMaster 协同分配。[A7]

### 5.3 Segment 与 VSegment

共享资源视图保存两个层次：无单一 owner 的 `SegmentDescriptor` 和
按 `(master_id,segment_id)` 保存的 `MountEntry`。后者正常关联本机 CVM lease，
支持一个 Segment 多 Master 挂载；卸载时只有其他 Master 也没有挂载才尝试删除描述。

VSegment quota planner 从资源事实规划分区配额。数字 partition 复用 slot/rank 路由，
命名 partition 可走显式 PartitionRoute。SubMaster 的 VSegmentService 只安装本机拥有的分区。
初始化状态分为 Idle、InProgress、Ready、NoQuota；quota 后到时可触发后台构造和首次全量同步。

不存在 quota 时可维持普通 KV 路径；已经有物理 quota 但缺恢复状态时，
正常导入路径会返回 `PERSISTENT_FAIL`，避免把仍有对象的 extents 当空闲空间重新分配。[A8]

### 5.4 V2 Store 与 VSegment 健康（新增设计／待实现）

Store 的 lease 心跳包含 `store_id/incarnation/heartbeat_seq` 与物理 UB 的有效总数/故障数及清单版本。
正常运行时只有主 CVM可发布故障决策：lease 过期，或 `ub_stats_valid && total > 0 && failed == total`。
部分 UB 故障交由传输层选路处理；非法、未知或 0/0 统计不当作全部故障，也不能当作健康恢复证据。

通过持久化 PSegment 注册建立 `Store incarnation -> PSegment -> VSegment` 反向依赖。
条带化 VSegment 任一成员 PSegment 故障即标整个 VSegment 不可用，不能只排除坏条带继续分配。
主 CVM 发布带健康版本的根故障及受影响关系；依赖展开期间消费者按根故障本地门控，不能等全量
VSegment 扇出完成才停止写。恢复时主 CVM验证全部成员依赖，避免一个 Store 恢复误清另一个故障。

SubMaster 在分配和完成写入前检查健康；SDK watch 健康视图、使缓存描述符失效，Get 优先选择
健康副本，无可用副本立即返回不可用。已在途 I/O 仍按传输完成/超时处理，不宣称事件发布瞬间
撤销所有已发出的 DMA。Store 恢复经过 RECOVERING 和注册/布局校验；故障标记不直接回收 extent。

## 6 元数据同步与持久化架构

### 6.1 状态分层

| 状态层 | 保存位置 | 恢复与一致性含义 |
| --- | --- | --- |
| 成员事实 | `/cvm/<ns>/masters/<id>`，带 lease | 注册存在表示当前成员视图中存活，不表示全部 slot 已就绪 |
| 集群参数 | `/cvm/<ns>/cluster_meta` | 保存 S、G、submaster_count；配置修改受固定边界约束 |
| rank 归属 | `/cvm/<ns>/ring_slots/<rank>`，持久化 | 不随成员 lease 自动删除，通过 CAS 推进 |
| 健康迁移意图 | `/cvm/<ns>/reshard_intent/<rank>` | driver 重启后可重新扫描；不包含全部迁移数据 |
| 资源视图 | `segments/<id>` 与 `snapshot/<master>/segments/<id>` | 描述事实与挂载关系；不是对象内容快照 |
| 分区配额/路由 | quota snapshot、partition_route 等控制键 | 布局和 owner 依赖，不能代替对象状态 |
| 对象在线状态 | owner 的内存元数据与 allocator | 可能领先于 durable prefix，也可能含入队失败后的状态 |
| 对象恢复日志 | `/oplog/<cluster>/<source>/batches/<id>` 及 `durable_prefix` | 来源为 stable master id；日志与 prefix 在 KV 事务中提交 |
| 迁移导出和领养源映射 | 源端 staged exports、`staged_adoption_source_` 等进程内状态 | 不是完整持久化恢复目录；进程故障可失去相关证据 |

`cvm/snapshot` 路径中的名称不能统称为对象全量快照。
例如 Segment 挂载记录、资源汇总与 VSegment 配额快照，分别有不同的内容与更新语义。[A9]

### 6.2 异步日志链

PutEnd 使本地 COMPLETE 可见后调用 `AppendOpLogVisibleBeforeDurable`，
Writer 接收记录并异步组批。`OpLogBatchStorage` 通过 KV 事务同时保存 batch 与推进 prefix，
读者只回放已确认连续范围。durable wait 与 callback 完成是两个独立时点。

客户端 ACK 不等待该事务，甚至日志入队失败时也可成功。
另一方面，使用 durable finalize 的删除/资源回收仍依赖后端确认，
不能因为 PutEnd 是异步的就把后台入队当成持久化成功。[A10]

### 6.3 Standby 的两种部署关系

| 方式 | 生命周期 | 来源与用途 |
| --- | --- | --- |
| 独占 Standby | Supervisor 处于 Standby 阶段 | 按配对或兼容职责计算来源；无职责的待命成员可不回放 |
| serving 环互备 | 由 `MC_STANDBY_MUTUAL_PAIRING` 开启，serving 阶段内运行 | 跟随 `standby_ids` 指派给本机的其他 owner 来源；自己仍服务原 rank |

`GetBindingSources` 与 `GetRingStandbySources` 分别服务上述职责。
源集合变化会触发重新绑定；来源流含多个 rank 时，所跟随的流范围可能大于最终负责的 rank。
分区流路径当前没有现成 batch snapshot/compaction，会从来源起点重放。[A11]

### 6.4 V2 rank 备份与恢复目录（新增设计／待实现）

每 rank 默认一个备份。主 CVM基于存活 SubMaster 的稳定 id 构建成员哈希环，从 owner 顺时针
选择不同成员，优先不同 host_id；没有跨主机候选时允许同主机并标记降级，没有其他成员时标记无备份。
S/G、key 路由和既有 rank owner 不因备份选择改变。配对写入控制记录，follow 运行时按记录执行。

每 rank 保留独立物化空间和每来源的扫描游标；游标经过所有记录，按固定 S/G 过滤对象，
按 partition 过滤 VSegment，保留被引用的共享 Segment 状态。跨来源删除/覆盖严格按 rank 的
来源区间和切换边界排列，不能比较不同来源的 seq 大小来猜时间顺序。

恢复目录记录 `rank/owner_epoch/catalog_revision`、可信基线、依序的
`source_id/producer_incarnation/start_cursor/end_cursor` 和当前区间。
同名 SubMaster 重启保留物理来源布局，目录用 producer incarnation 区分生产者区间。
新 owner 服务前必须将接收的存量固化成可独立恢复的共享基线，或保留完整前代来源链并 pin 住日志。
V2 选择在 Ready 前发布接管检查点：这样接管者随即再次故障也不依赖上一个进程的内存导出。

### 6.5 V2 快照与共同裁剪（新增设计／待实现）

SubMaster 为所管理的 rank 定期构建快照，复用 `BatchOpLogSnapshotCapture`、writer、manifest
和对象存储；输入是按来源连续回放的 durable 镜像，不直接采样领先 prefix 的在线 kvmeta。
rank 快照保存对象、必要 Segment、VSegment 布局/allocator 状态以及恢复目录位置向量。
各来源序号独立，不能把最大 seq 当作整体快照位置。

共享存储写 chunks/manifest 并校验完成后，用维护 lease、owner_epoch 与目录 revision CAS
发布快照指针；普通快照不因 CVM 换主重做，仍须验证有效 owner 与当前源区间。
现有单流 manifest 不能无扩展地冒充多来源 rank 快照；新增 rank 目录封装并复用底层 artifact 格式。
旧的最新/回退指针在新快照未完成时继续有效。

裁剪按 source 独立计算全部依赖者的共同安全位置：每个涉及 rank 都有能接到保留日志的可信快照，
且备份重建/恢复任务 pin、回退快照和未完成迁移不再依赖待删除范围，才推进 compaction floor。
快照发布成功、快照保留清理、oplog 裁剪是三个不同动作。

## 7 迁移和故障恢复架构

### 7.1 健康迁移

管理入口或兼管 rank 认领创建 `ReshardIntent`。目标 driver 读取意图，推进 kMigrating、
切换 owner，再拉取源端元数据并安装；slot 在本机 expected 但未 Ready 时阻止普通服务。
目标 Ready 后发 ACK，源端删除本地对象元数据及相应分区运行态，最后清理 intent。

源端使用 master_state 锁排出已进入相应操作区间的写入后准备不可变导出；
VSegment 状态安装和必要提交也参与 Ready 门控。
该流程没有 XMFS、共享对象检查点或跨 etcd/内存的统一事务。[A12]

### 7.2 恢复入口分工

| 入口 | 触发 | 状态来源 | 失败处理 |
| --- | --- | --- | --- |
| Standby 晋升 | 独占 Standby 变为 Primary | 最后追平后导出的 PromotionContext | 晋升或恢复失败重试/退出，不能忽略不支持状态 |
| 自身来源恢复 | 无上游的 serving 启动 | 本 master id 的 OpLog | 有界尝试，错误拒绝服务 |
| 死 owner 冷恢复 | slot 导入遇到原 owner 消失 | 可识别的旧 owner 来源流 | 重放/物化错误传播；无可恢复历史可能冷重建，VSegment 缺状态额外拒绝 |
| serving 环领养 | 已 serving 节点接手额外死 rank，互备开启 | staging 源 id 指向的旧来源流 | INCOMPLETE 保持屏障重试；其他错误可告警后冷重建收尾 |
| reshard 源中途死亡 | owner 已切换但无法继续导入 | 已安装的部分状态 | 当前 driver 可 MarkSlotsReady，由客户端重建缺口 |

恢复源通过临时 StandbyMetadataStore 和 Applier 重建，再调用
`MaterializeReplayedState` 增量物化。正常具有非空归属集合时按 owned slots 过滤对象；
既有对象跳过以支持重复尝试，VSegment 恢复快照另行累计。
这不等于已经建立跨多次迁移的完整历史、删除顺序和所有全局状态恢复协议。[A13]

### 7.3 隔离和持久化的实际边界

当前 rank CAS 比较旧记录并推进 epoch，可以防止控制记录被相同旧值重复赢取。
但是 CVM serving 使用 view_version=0，旧 Writer 的生产者隔离并没有自动闭合。
缓存新旧视图、RPC 服务、内存变更、异步日志与资源回调之间也不存在一个共同原子提交点。

因此架构具备归属协调、异步复制和多种恢复手段，但不能据此宣称：
客户端成功写入必不丢失、任何失效 owner 必定立即停写、任意节点必能完整接管所有历史。
源码对 CVM producer fencing 的生产就绪限制有直接注释，应作为当前部署评审边界。[A1]

### 7.4 V2 接管与健康迁移闭环（新增设计／待实现）

主 CVM先确认旧 SubMaster 服务 lease 失效或提交健康迁移的源写屏障，封存旧 owner 的日志边界，
持久化接管目标、恢复目录版本和任务。优先校验备份基线及剩余日志；不成立时从共享快照加载，
按来源链补齐日志。两条路径都在私有 staging 空间校验后安装，避免部分恢复覆盖正在服务的其他 rank。

恢复失败保持该 rank 不可服务，禁止沿用当前部分路径的“冷重建后 Ready”。目标完成对象与
allocator 安装、最新健康门和接管检查点发布，提交带任务/owner/任期证据的 ACK 后，主 CVM
提交 Ready。源清理仍需要对应安装 ACK；只有内存导入成功不能清理最后一份可恢复历史。
新主 CVM保留 task_id，按已持久化阶段重新授权，旧任期 ACK 先拒绝，再由新任期执行者重发。

![架构图 4 V2 rank 备份、快照及接管（待实现）](assets/architecture-4.svg)

<details>
<summary>展开 V2 恢复架构 Mermaid 图源</summary>

```mermaid
flowchart TB
    LIVE[owner 在线 kvmeta] -->|异步记录| LOG[每 SubMaster 来源 oplog]
    LOG -->|连续 durable prefix| IMAGE[按 rank 过滤的已提交镜像]
    IMAGE --> BACKUP[备 SubMaster 的 rank 状态]
    IMAGE -->|周期 capture| SNAP[共享快照与校验 manifest]
    CATALOG[rank 来源链与位置向量] --> CHECK{备份和保留日志可补齐}
    BACKUP --> CHECK
    LOG --> CHECK
    CHECK -->|可以| STAGE[私有 staging 连续恢复]
    CHECK -->|不可以| LOAD[加载可信共享快照]
    SNAP --> LOAD
    LOAD --> STAGE
    CATALOG --> STAGE
    STAGE --> VALID{对象、allocator、健康门完整}
    VALID -->|否| BLOCK[保持 rank 不可服务]
    VALID -->|是| CP[发布接管检查点]
    CP --> READY[主 CVM 提交 Ready]
```

</details>

元数据完整的范围止于封存的 durable 边界。未入日志或未 durable 的成功 PutEnd 属于原有异步
RPO 窗口；snapshot 不能补回从未持久化的变化。恢复失败与对象不存在必须分别返回。

## 8 配置与运维视图

| 配置/参数 | 固定版本默认或语义 |
| --- | --- |
| `enable_ha`、`ha_backend_type` | HA 默认关闭，后端默认 etcd；是否进入 CVM 还取决于标识等条件 |
| `submaster_count` | 默认 1；兼容路径控制候选配额，新集群 bootstrap 也据此确定 G |
| `MC_STORE_PARTITION_SLOT_COUNT` | 默认 16384；合法二次幂，集群内一致，改变需新 namespace |
| `MC_STANDBY_MUTUAL_PAIRING` | 默认关闭；仅识别 `1/true/on`，首次读取后进程内缓存 |
| `cvm_http_port`、`cvm_http_host` | 端口默认 0 即关闭；host 默认 `0.0.0.0` |
| `enable_oplog` | 默认 false；开启 HA 不等于自动具备日志恢复历史 |
| `oplog_batch_max_entries` | 默认 1024 |
| `oplog_poll_interval_ms` | 默认 1000 毫秒 |
| `enable_oplog_snapshot` | 默认 false；分区来源流仍不走现成快照/裁剪路径 |
| `vsegment_auto_plan` | 默认 false；具体规划还需要 member_count/stripe/extent 等策略 |

关键观测应同时覆盖：成员键、ring_slots 的 owner/state/epoch、reshard intent、
本机 ready/expected、Standby 覆盖与同步状态、Writer prefix/终止状态、资源挂载和恢复错误。
HTTP `/health` 仅返回当前接口存活；`/ring_slots` 是更接近共享控制状态的读取入口，
但各个范围读取也不是一份全局原子快照。

### 8.1 V2 配置、观测与升级（新增设计／待实现）

独立配置三类 lease TTL/上报周期，保活周期须小于对应 TTL，复用现有合理值作为初始建议，
不把 TTL 写成切换 SLA。V2 默认每 rank 一备，快照沿用现有周期配置，但共享存储必须对接管者
可访问；仅故障主机可读的 local-file 目录不符合该配置要求。

管理视图增加 CVM leader/term、三类 lease、rank owner/backup 状态、每来源 durable/scanned
位置、快照年龄、恢复 pin、缺口原因和 Store/PSegment/VSegment 健康版本。SDK/SubMaster
在 watch 中断或 compact 后先按 revision 重建快照再续 watch，缓存未知时拒绝受影响的新请求。

升级不能让 V1 自主抢 rank 与 V2 主决策并存：先补持久化基线/历史目录与协议能力，再停旧的控制
写入者，撤销旧控制权限后启用 V2；旧版无 term 的修改请求拒绝。已有数据缺乏可信恢复基线时
不能自动宣布升级完成，也不能把历史配对记录直接标为 BackupReady。
本次只更新说明书，以上配置键、接口和发布门均待代码实现与验收。

## 9 源码定位

[A1]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L992
[A2]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/cvm/slot_hash.h#L20
[A3]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/partition/partition_router.cpp#L43
[A4]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/cvm_controller.cpp#L542
[A5]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/cvm_controller.cpp#L196
[A6]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L4778
[A7]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/cvm/inter_master_rpc.h#L25
[A8]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L3105
[A9]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/cvm/cvm_keys.h#L1
[A10]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/oplog/oplog_batch_storage.cpp#L342
[A11]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/hot_standby_service.cpp#L214
[A12]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L3434
[A13]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L7936

建议按调用关系阅读以下文件：

1. `src/ha/leadership/master_service_supervisor.cpp`：控制器持有、角色桥接与 serving 生命周期。
2. `src/cvm/cvm_controller.cpp`、`src/cvm/etcd_view_store.cpp`：控制状态与 CAS。
3. `include/cvm/slot_hash.h`、`src/partition/partition_router.cpp`：新旧路由模型。
4. `src/master_service.cpp`：slot Ready、Segment/VSegment、迁移和回放物化。
5. `src/ha/oplog/*`、`src/hot_standby_service.cpp`：后台提交与跟随恢复。

上述简写路径位于 `mooncake-store/` 下。功能级入口与异常分支见配套功能设计说明书。

V2 复用依据还包括现有 `src/ha/leadership/backends/etcd/etcd_leader_coordinator.cpp` 的
租约/条件更新组织，以及 `include/ha/snapshot/batch_oplog/capture.h`、
`include/ha/snapshot/batch_oplog/metadata.h` 和对象存储后端。前者当前不等于 CVM 已唯一选主，
后者当前不等于 partitioned streams 已支持快照。接口细节与状态定义见功能设计 F16–F19。
