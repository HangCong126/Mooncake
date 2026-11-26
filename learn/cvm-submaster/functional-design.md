# CVM 与 SubMaster 功能设计说明书

| 项目 | 内容 |
| --- | --- |
| 版本与日期 | 1.0，2026-11-25 |
| 分支与基线 | `sy-supercache-snapshot-1113@c577344da08aee9ac2c02aa83a6151b57df0b61c` |
| 文档用途 | 描述现有入口、业务步骤、状态变化、异常返回与恢复边界 |
| 关联文档 | [需求分析说明书](requirements-specification.md)、[架构设计说明书](architecture-design.md) |

## 1 功能总览

| 功能 | 名称 | 承担模块 | 对应需求 |
| --- | --- | --- | --- |
| [F01](#2-f01-进程注册与初始化) | 进程注册与初始化 | Supervisor、CvmController | R01、R04 |
| [F02](#3-f02-成员与归属视图维护) | 成员与归属视图维护 | CvmController、EtcdViewStore | R01、R03、R05 |
| [F03](#4-f03-rank-初始化-认领和配对) | rank 初始化、认领和配对 | CvmController | R04–R08 |
| [F04](#5-f04-角色与服务阶段转换) | 角色与服务阶段转换 | Supervisor、CvmMembershipCoordinator | R06、R20 |
| [F05](#6-f05-客户端路由与错误重试) | 客户端路由与错误重试 | PartitionRouter、MasterClient | R02、R03、R10、R14 |
| [F06](#7-f06-slot-就绪和迁移门控) | slot 就绪与迁移门控 | MasterService、SlotMigrator | R11、R17 |
| [F07](#8-f07-对象写入与日志触发) | 对象写入及日志触发 | MasterService、Writer | R12、R13、R15 |
| [F08](#9-f08-查询与批量分组) | 对象查询与批量分组 | MasterClient、MasterService | R14 |
| [F09](#10-f09-segment-多-master-资源视图) | Segment 多 Master 资源视图 | MasterService、EtcdViewStore | R16 |
| [F10](#11-f10-vsegment-配额与初始化) | VSegment 配额与初始化 | quota planner、VSegmentService | R17 |
| [F11](#12-f11-健康迁移与-ack-清理) | 健康迁移与 ACK 清理 | reshard driver、InterMaster RPC | R18 |
| [F12](#13-f12-standby-跟随-晋升和环互备) | Standby 跟随、晋升和环互备 | StandbyController、HotStandbyService、RingStandbyRuntime | R07、R08、R19 |
| [F13](#14-f13-后台持久化与故障恢复) | 后台持久化和故障恢复 | OpLog storage/reader/applier、MasterService | R15、R19 |
| [F14](#15-f14-cvm-管理-http) | CVM 管理 HTTP | CvmHttpServer | R09 |
| [F15](#16-f15-停服-降级与退出) | 停服、降级与退出 | Supervisor、MasterService | R20 |

除明确标为异常或限制的部分外，以下步骤描述当前主要实现路径。
“返回 OK”“控制状态 Stable”“进程 serving”“slot Ready”“日志 durable”具有不同含义，
不得在接口调用和监控中互相替代。

## 2 F01 进程注册与初始化

**入口：**Supervisor 的 CVM 分支与 `CvmController::Start()`。
**输入：**cluster namespace、本机 id/RPC 地址、submaster_count、注册 TTL、HTTP 配置。
**输出：**注册 lease、控制器实例与后台线程，或明确的初始化错误。[F-SUP]、[F-CTL]

执行步骤：

1. Supervisor 判断是否要求 CVM，连接 etcd；所要求的控制器无法启动则拒绝转走单主 fallback。
2. Controller 校验 `max(1,submaster_count) <= S`，获取注册 lease。
3. 写入 `MasterRegistration`，初始角色为 Standby；创建 revision 由 etcd 提供。
4. 读取旧 RingMeta：校验 S，保留已有 G，再按当前配置保存集群元数据。
5. 旧 G 读取失败时跳过危险回写，不能用未知默认值覆盖已存在分区边界。
6. 加载初始 RingSlot 缓存，再启动 keepalive、成员 watch、归属 watch 和 membership loop。
7. 配置 HTTP 端口非零时尝试启动管理接口；HTTP 启动失败会记录错误，核心注册成功与 HTTP 可用分别判断。

![功能图 1 注册 角色转换与恢复后启服](assets/functional-1.svg)

<details>
<summary>展开启动时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant P as Supervisor
    participant C as CvmController
    participant E as etcd
    participant H as Standby 运行时
    participant M as MasterService
    P->>C: Start，初始 Standby
    C->>E: GrantLease、RegisterMaster、加载集群参数与归属
    E-->>C: 成员和控制视图
    C->>C: 启动 watch、保活和协调
    P->>H: 进入 Standby，按职责绑定来源
    C-->>P: 角色变为 Primary
    alt 需要从上游晋升
        P->>H: 最后追平并导出 PromotionContext
        H-->>P: 恢复上下文
        P->>M: 恢复导出状态
    else 无上游
        P->>M: TrySelfRecoverFromOpLog
    end
    M-->>P: 恢复成功或真正空启动
    P->>M: 注册 RPC、启动监听并激活
    P->>M: 启动 slot 心跳与 inter-master 通道
    Note over P,M: 部分 slot 仍可能尚未 Ready
```

</details>

**异常：**lease/注册失败返回错误；S 不匹配拒绝启动；控制记录暂不可读保留已有边界。
不能用注册成功或管理健康响应判断元数据恢复完成。

## 3 F02 成员与归属视图维护

`EtcdViewStore::LoadAllMasters` 读取注册记录并填充 create_revision。
Controller 按统一比较器排序，watch 推动成员变化通知，membership loop 默认每 5 秒兜底。
`LoadAllRingSlotAssigns` 校验 key 中 rank 与 value 中冗余 rank 相等，避免错误记录被静默接受。

RingSlot 缓存使用带 G 和 revision 的只读 `RingSlotsView` 拷贝。
关系判断在拷贝后进行，避免多个消费者分别加锁读取到不配套的 G/assigns。
初始 load、watch 和周期刷新共同提供收敛，不能宣称所有节点同时切换视图。[F-CTL]、[F-VIEW]

| 条件 | 当前行为 |
| --- | --- |
| 读取成功且有归属记录 | 使用显式 rank 归属；设置“曾启用模型”标记 |
| 旧集群没有归属记录 | 使用兼容成员排序和哈希环 |
| 控制缓存刷新失败 | 通常保留旧缓存，并在已启用模型时节流告警 |
| 客户端直接读取 RingSlot 失败 | 尝试旧环推导；不能保证此时与显式归属一致 |
| 注册 lease 消失 | 其他节点的成员加载不再包含该 id，进入适用的故障协调 |

Keepalive 错误、旧视图保留与请求停服之间没有在此功能中形成一个完整强制 fencing 事务。
“成员视图判死”和“旧进程绝不再接受写入”需要分别验证。

## 4 F03 rank 初始化 认领和配对

### 4.1 首次初始化

只有一个存活成员且尚无显式记录时，`TryBootstrapRingSlots` 创建 G 个 rank，初始 owner 为本机，epoch=1。
G 取启动时 submaster_count 的正值，否则取 1；归属键按“仅不存在时创建”竞争。
rank 0 创建竞争失败会退出 bootstrap；部分记录缺失可由修补路径处理。

多个成员同时首启且均未观察到记录时，代码执行 10–30 秒退避后告警，保持旧环模型。
需要建立显式新模型时，应让首节点先完成 bootstrap，再逐步启动其他成员。[F-ASSIGN]

### 4.2 新成员分配次序

每轮首先尝试死 Primary 晋升，再尝试本机分配。未归属成员中最早注册者依次尝试：

1. 认领没有存活 owner、也没有存活 Standby 优先接手的 rank。
2. 认领活跃 owner 额外兼管的 rank；先创建 intent，再把该 rank 标记为迁往本机。
3. 加入一个存活 owner、无存活 Standby、且不在迁移中的 rank 的 standby_ids。
4. 没有可分配职责时留在待命池，不默认跟随所有 primary。

已归属成员默认不再执行普通新成员补位；开启环互备后才额外尝试环 Standby 配对。
认领通常一轮推进一个变化，通过后续刷新与循环收敛。

### 4.3 CAS 规则与故障接管选择

`CASSwitchRingSlotOwner` 先读取记录并检查 expected epoch，再以旧记录完整编码做 CompareAndPut，
新记录 epoch 加一。`STALE_ROUTE` 表示竞争失利，调用端重新读取，不是对象不存在。
CAS 事务并不同时修改所有节点的内存、RPC listener 和 OpLog producer。[F-VIEW]

死 rank 有存活 Standby 时优先其列表中靠前成员；观察死 owner 达 30 秒后代码允许绕过优先级竞争。
无存活 Standby 时，未归属成员的认领路径优先；无待命成员时再选择存活节点兼管。
默认 30 秒是优先让位的观察阈值，不是从故障到数据恢复的最大时长。

## 5 F04 角色与服务阶段转换

`ComputeDesiredRole` 在显式模型下按顺序判断：本机是某 rank 的 primary、迁移目标、配对 standby，
或没有归属。前两者需要 Primary 运行阶段，其余通常为 Standby。
旧模型才按注册排序与 submaster_count 推导角色。[F-CTL]

`OnRoleChanged` 更新可观测角色并唤醒 Supervisor；降级通知还停止当前 coro_rpc server，
由 Supervisor 主循环串行执行完整清理。

| 转换 | 执行要点 |
| --- | --- |
| Standby → Primary，有上游 | `PromoteStandbyAndExport` 最后追平，恢复 PromotionContext；不支持的对象存储义务可拒绝晋升 |
| Standby → Primary，无上游 | 从自身来源 OpLog 恢复；真正空启动仍通过恢复生命周期 |
| 恢复 → 监听 | 恢复成功后才注册/启动普通 RPC；随后激活服务和相关运行时 |
| 已 Primary 又领养额外 rank | 不会自动重新执行完整晋升；环互备使用 staging 协议专门处理，见 F12 |
| Primary → Standby | 先解除对外服务，再按 F15 关闭运行资源并重新绑定跟随 |

管理面展示的“代表性 Primary 地址”可以只是较早注册的一个节点，不能理解为整个 CVM 集群唯一的 leader。

## 6 F05 客户端路由与错误重试

**入口：**`PartitionRouter::LoadFromEtcdSnapshot/Route/ResolveSubmaster`，
`MasterClient::InvokeRoutedWithSlotRetry` 及批量重试逻辑。[F-ROUTE]、[F-CLIENT]

1. 校验集群 S；用统一 KeySlot 计算 slot。
2. 有显式归属时建立 rank→primary 表；否则从排序成员构造兼容 slot 表。
3. 本地解析目标，使用相应 RPC 连接池。
4. 收到 SLOT_NOT_OWNED 或 STALE_ROUTE 时刷新路由、重新选择 owner，再尝试一次。
5. SLOT_MIGRATING 表示预期 owner 还没有完成服务准备，代码意图是有界退避等待。

**固定版本的重试缺陷：**迁移分支虽定义三次、20/40/80 毫秒退避，但实际判断为
`if (!attempt || attempt.error() != ErrorCode::SLOT_MIGRATING)`。
`attempt` 为错误时第一项已经成立，因此第一轮失败就返回；成功时会访问不适用的 `error()`。
所以不能把“最多三轮迁移重试”写成已经正确生效的机制，需修正并覆盖成功/持续迁移/其他错误后验收。
该结论来自源码条件的静态分析，本次未修改对应业务代码。

## 7 F06 slot 就绪和迁移门控

`StartSlotOwnerHeartbeat` 建立本机 expected 集合，刷新 VSegment ownership，
再安装 acquire/release 回调。后续每轮重算归属，持 master_state 写锁排出相关已进入操作区间，
更新 expected 并驱动 SlotMigrator。[F-READY]、[F-MIGRATOR]

| 本机状态 | 读服务检查 | 调用 CheckSlotWritable 的写入口 |
| --- | --- | --- |
| slot 已 Ready | OK | 再检查迁移写屏障 |
| expected，但未 Ready | SLOT_MIGRATING | SLOT_MIGRATING |
| 不属于本机 | SLOT_NOT_OWNED | SLOT_NOT_OWNED，可由适用入口转发 |
| Ready，但 rank 正在迁出 | 已就绪读可继续 | SLOT_MIGRATING |
| 分区尚未启用/未解析的兼容路径 | 可能放行 | 不能由此推导已有严格归属隔离 |

`SlotMigrator::Reconcile` 对比上次成功集合与当前 expected：released 触发源端导出，
gained 触发导入。导入返回非 OK 的 slot 不加入成功集合，下轮继续重试。
连续获得区间达到 8 个时可走批量回调，释放端按不超过 128 个连续 slot 组织区间。

导入 batch 必要提交 Flush 成功后才 MarkSlotsReady，并仅 ACK 已成功安装的连续区间。
“当前 rank owner 已变成本机”不能替代这一服务门槛。

## 8 F07 对象写入与日志触发

普通写入分为元数据准备、对象数据写入和本地完成三个阶段。[F-PUT]

![功能图 2 对象写入和异步持久化](assets/functional-2.svg)

<details>
<summary>展开写入时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant C as Client
    participant M as owner SubMaster
    participant S as Store
    participant W as OrderedOpLogWriter
    participant E as etcd
    C->>M: PutStart 或 UpsertStart
    M->>M: 校验归属和就绪、分配副本、建立 PROCESSING
    M-->>C: Replica descriptors
    C->>S: 写对象字节
    C->>M: PutEnd
    M->>M: 标记 COMPLETE，对本地查询可见
    M->>W: 异步日志入队
    M-->>C: 返回成功
    Note over C,E: ACK 之后仍有尚未持久化的窗口
    W->>E: 事务保存 batch 并推进 durable prefix
    E-->>W: 后端确认
    W->>W: durable waiter 与相应 callback 按原规则处理
```

</details>

PutStart/UpsertStart 通过 `RouteWriteStartToSlotOwner` 检查写入入口：本机无归属时可以定向转发给 owner，
不能直接在错误 SubMaster 上创建之后无法路由查询的对象。
已有对象、客户端失效、空间不足等仍由现有对象和 allocator 规则处理。

PutEnd 调用 `AppendOpLogVisibleBeforeDurable`，该方法 Reserve/Commit 后返回 sequence，
不等待 KV 事务。PutEnd 的日志入队错误仅记录 WARNING，仍可能返回成功。
启用 HA、打开 OpLog、日志成功入队和日志已 durable 是四个不同条件。

使用 durable finalize 的删除/释放路径仍需按其原有持久化规则处理，
不能因为 PutEnd 允许异步就提前执行资源释放回调。

## 9 F08 查询与批量分组

`GetReplicaList` 先检查 slot serviceability。expected 未 Ready 直接返回 SLOT_MIGRATING；
不属于本机时尝试向解析出的 owner 定向查询，失败后让客户端以 SLOT_NOT_OWNED 重新路由。
本地查询成功后可补充 VSegment layout，供客户端访问对象字节。[F-GET]

批量入口按目标 SubMaster 分组发送，保留原索引并将结果填回原位置。
这是多目标并发/分组优化，不是跨目标的全有或全无事务。
不同批量接口的重试与部分失败返回需要按对应实现判断，不能把单 key 的缺陷或策略一概外推。

| 返回 | 对调用者的含义 |
| --- | --- |
| OBJECT_NOT_FOUND | 本次查询在适用 owner 状态下未找到对象 |
| SLOT_NOT_OWNED | 当前节点不是适用服务节点，需要定向或刷新路由 |
| SLOT_MIGRATING | 分区正在交接或本机元数据尚未安装就绪 |
| STALE_ROUTE | 分区/控制版本不适用，需要重新读取对应路由 |
| RPC 失败 | 目标调用失败；不应转换成“对象确认不存在” |

## 10 F09 Segment 多 Master 资源视图

**入口：**挂载/重挂载后的 `PublishSegmentOwnerForCvm`，以及卸载/失效清理中的
`RemoveSegmentOwnerForCvm`。[F-SEGMENT]

发布步骤：

1. 从 Segment 与本地 allocator 查询容量和已用量。
2. 形成中性 `SegmentDescriptor`：id、名称、容量、transfer endpoint、protocol、host、
   medium、I/O 对齐、故障域、used_bytes 等。
3. 保存至 `segments/<segment_id>`；它不由某个单一 Master 独占。
4. 为本机保存 `MountEntry` 到 `snapshot/<master_id>/segments/<segment_id>`，正常绑定 CVM lease。
5. 挂载活动还参与 quota 自动规划的静默窗口与重试触发。

卸载先删除本机 MountEntry，读取其他挂载关系；仍有其他 Master 挂载时保留中性描述，
没有其他挂载时再尝试删除。异常读取不会证明资源已经无人使用。
该流程不是把多个本地 allocator 合并成一份线性一致的全局空间分配表。

物理 host identity 与可路由 transfer endpoint 分开处理；相同地址或名字也不能作为数据恢复的唯一凭据。
挂载记录消失只反映对应 Master 关系，不等于对象内容已销毁。

## 11 F10 VSegment 配额与初始化

**入口：**quota planner、`PlanAndPublishDiscoveredQuota`、
`MasterService::RefreshVSegmentOwnership` 和后台初始化任务。[F-VSEG]

输入包括已发现的资源事实与用户策略：member_count、stripe_size、member_extent_size、
介质要求、对齐和预留比例等。planner 形成分区物理 quota 快照并发布，
本机按有效路由只安装属于自己的分区运行态。

数字 partition id 可对应 slot；命名 partition 使用显式 PartitionRoute。
前者的 route_epoch 来源于相关 etcd 视图 revision，需要非零有效版本，
不是任取一个 rank 的 epoch 即可替代。

| 初始化状态 | 含义与推进 |
| --- | --- |
| Idle | 尚未开始或上次初始化失败，允许适用触发点重试 |
| InProgress | 后台构造和首次同步进行中，相关运行时调用不能假装已完成 |
| Ready | 分区服务已构造，必要首次同步完成 |
| NoQuota | 未发现 quota，普通 KV 可按适用路径继续；后续低频探测可发现迟到快照 |

quota 后到时，心跳/mount 触发后台构造，避免长时间初始化阻塞 slot 心跳；
注册保活由 Controller 独立线程维护。构造完成后可 Kick 心跳加速重试。
自动规划发布还检查共享 mount 活动，避免滚动部署或挂载尚未稳定时发布不完整拓扑。

有物理 quota 却缺失可用恢复状态时，普通死 owner 导入路径可能返回 PERSISTENT_FAIL。
这保护未被证明为空的 extents，不应通过“重新创建空 allocator”规避错误。
quota、对象引用、VSegment 状态与已提交日志必须一起评估。

## 12 F11 健康迁移与 ACK 清理

### 12.1 控制入口与意图

健康迁移由 `POST /reshard` 或兼管 rank 的自动认领触发。
`ReshardIntent{rank,source_primary_id,target_primary_id}` 持久保存，目标端 driver 消费。
管理请求成功仅表示意图已接受及相应控制状态已推进。[F-RESHARD]

### 12.2 目标端 driver

`DriveReshardIntent` 的主要步骤如下：

1. 只处理 target 等于本机的 intent，用 rank 级进程内 guard 防止重复并行驱动。
2. 校验 G/rank，读取当前归属；过期或已由其他流程接手的意图会被丢弃。
3. 将源记录推进至 kMigrating、目标为本机；随后 CAS 切为本机 owner、kStable。
4. owner 已切换但尚未 Ready 时，批量拉取源端导出并执行 `InstallSlotMetadataExport`。
5. 校验对象 tenant/key 所属 slot、VSegment 分区身份、目标状态和 route_epoch；
   已存在对象按增量安装规则跳过，必要分区提交由 batch Flush 完成。
6. 成功后 MarkSlotsReady，再调用源端 ACK；ACK 失败保留意图供重试。
7. driver 认为已完成时删除 intent；删除失败后下轮仍可重新驱动。

![功能图 3 健康迁移和源端 ACK 清理](assets/functional-3.svg)

<details>
<summary>展开迁移时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant O as 管理入口或认领者
    participant E as etcd
    participant T as 目标 SubMaster
    participant S as 源 SubMaster
    O->>E: 创建 ReshardIntent，标记迁移
    T->>E: 扫描本机意图，CAS 迁移状态与 owner
    Note over T,S: owner 已切换不代表目标 slot 已 Ready
    S->>S: 随视图变化更新归属，保留待交接导出
    T->>S: ExportSlotBatch，按需回退单 slot
    S-->>T: 对象元数据及 VSegment 分区快照
    T->>T: 校验安装、必要 Flush、MarkSlotsReady
    T->>S: AckSlotRangeImported
    S->>S: 校验已失去该段服务权，清理本地状态
    S-->>T: ACK 完成
    T->>E: 删除 intent
```

</details>

源端 stage/export 与并发写入的一致性依赖本地锁、服务门控和视图更新。
不应把两个 owner CAS 与一次内存导入描述成跨节点原子事务。
SlotMigrator 的一般 acquire 路径还使用 gated 导出并按成功连续区间 ACK，
具体 driver 与一般心跳导入的入口并非完全相同。

### 12.3 源端保留与清理

源端在导入者 ACK 前保留导出对象和 VSegment 状态。
`AckSlotImported/AckSlotRangeImported` 检查该段已经不再是本机可服务范围，再清理本地元数据和分区运行态。
对象字节仍留在 Store/Segment，不因元数据 owner 变化而复制到目标 Master。

### 12.4 当前异常边界

| 异常 | 实际处理与后果 |
| --- | --- |
| 同一个 target 重复提交管理请求 | 已拥有或同一迁移中可返回 OK，不重复当成全新迁移 |
| 不同 intent/epoch 竞争 | 冲突或 STALE_ROUTE，重读再判断 |
| 目标导入失败但源仍存活 | 保留 intent，继续重试，相关 slot 未就绪 |
| driver 发现源中途死亡 | 可以对已安装部分 MarkSlotsReady 并结束，缺口由客户端重建 |
| 目标 ACK 丢失 | 重试 ACK/驱动，源可能继续保留状态 |
| 完成迁移后目标立即再次故障 | 不能仅凭目标新增来源流证明迁入存量完整可恢复；缺少统一持久化基线/多代历史目录 |

最后两类故障应纳入生产验收，而不是只验证正常 HTTP 返回和 owner 最终值。

## 13 F12 Standby 跟随 晋升和环互备

### 13.1 独占 Standby

Supervisor 通过 `GetBindingSources` 解析该成员应跟随的来源集合，
StandbyController 启动或更新来源。HotStandbyService 使用 batch reader、Applier、
StandbyMetadataStore 和分区状态处理器回放元数据。[F-STANDBY]

来源变化时重绑定；无职责节点可不回放。一个来源流可能覆盖多个 rank，
不能把“来源集合”直接等价为最终物化的分区集合。
晋升执行最后追平并导出 PromotionContext，恢复成功后才进入适用的 serving 阶段。

partitioned streams 当前从各来源起点回放，不使用现成 batch snapshot/compaction。
即使配置了快照开关，也不能据此宣称本路径只需加载快照和短尾日志。

### 13.2 serving 环互备

当 `MC_STANDBY_MUTUAL_PAIRING` 为 `1/true/on` 时：

1. 已归属成员尝试成为其他 rank 的 Standby；按 rank 环顺序选择合适存活 Primary，避免自配对和同主机。
2. 既有存活配对保持，不强制立即改成全新拓扑。
3. serving 阶段内启动 RingStandbyRuntime，默认约 5 秒更新职责集合。
4. 集合非空时启动/更新指定来源跟随，集合为空时停止；降级时先停止该运行时，再进入独占 Standby。

这提供“服务自己的 rank，同时备份别人的来源”的双角色机制。
默认关闭时，不存在这种自动环跟随能力；跨主机选择也不等于已实现可配置的机架/机房故障域策略。

### 13.3 已 serving 节点领养额外死 rank

已 serving 节点领养时角色可能仍是 Primary，不会再次触发 F04 的完整晋升。
因此互备开启的特定晋升路径使用 staging-first：[F-ADOPT]

![功能图 4 serving 成员领养额外故障 rank](assets/functional-4.svg)

<details>
<summary>展开环领养时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant C as CvmController
    participant E as etcd
    participant R as RingStandbyRuntime
    participant M as serving MasterService
    C->>E: CAS：新 owner 本机，kMigrating，target 为空
    C->>C: 进程内记录 dead source id
    Note over C,M: 该 rank 维持写屏障，原有其他 rank 继续服务
    R->>C: FindStagedRingAdoptions
    C-->>R: rank、epoch、dead source id
    R->>M: AdoptMaterializeFromDeadOwner
    alt INCOMPLETE_OPLOG_CATCH_UP
        M-->>R: 保持屏障，下轮重试
    else 成功或按现有策略冷重建收尾
        M-->>R: 回放/物化结果
        R->>C: FinalizeRingAdoption
        C->>E: CAS kMigrating 到 kStable
    end
```

</details>

该路径在非 INCOMPLETE 的一些错误下会告警后按冷重建收尾，不能统称为完整恢复成功。
dead source id 保存在 `staged_adoption_source_` 内存映射；若进程在 staging 窗口重启，
映射丢失时保持写屏障并告警，可能需要人工处置。
它与持久化 ReshardIntent 的健康迁移断点机制不同。

## 14 F13 后台持久化与故障恢复

### 14.1 batch 后端调用

| 入口 | 作用 |
| --- | --- |
| `OrderedOpLogWriter::Reserve/Commit/CommitBatch` | 预留和入队；CommitBatch 的组不可拆成部分可提交记录 |
| `OpLogBatchStorage::WriteBatchAndAdvancePrefix` | 检查连续性，KV 事务同时写 batch 与新 prefix；部分错误通过读回处理 |
| `AwaitDurable/WaitDurable` | 等待某序号已被后端确认，与 callback 执行完成区分 |
| `OpLogBatchStandbyReader::PollOnce` | 读取确认范围、校验并回放，识别可重试与致命错误 |
| `OpLogApplier` | 更新临时/Standby 元数据、Segment registry 与适用扩展状态 |

来源布局为 `/oplog/<cluster>/<source_id>/...`，CVM 单 SubMaster 也使用 per-master 来源。
带 producer view 的写入重载具备额外比较，但 CVM serving 使用 view_version=0，
不能因接口存在就假设当前日志一定受非零生产者任期保护。[F-OPLOG]

### 14.2 来源恢复公共原语

`RecoverStateFromOpLogStream(source_id)` 创建独立 StandbyMetadataStore/Applier，
按 source 读取已提交历史，生成 objects、segments、VSegment snapshots。
它有 4096 轮上限，并在 RETRYABLE 分支检查约 30 秒预算、短暂等待后重试。
这不等于整个函数或整次故障恢复的严格 30 秒完成承诺。[F-RECOVER]

`MaterializeReplayedState` 增量安装状态，已有对象可跳过；正常非空 owned 集合按 slot 过滤对象，
避免把其他 owner 的对象直接全部当作本机职责。其输入主要包含对象、Segment、VSegment 状态，
不能据此假设 weight/global/object-storage 等所有状态都已完整导入。
零 owned 集合与多来源删除/覆盖顺序等边界应单独验证，不能把增量幂等等同于任意历史组合正确。

### 14.3 各调用点的差异

| 调用点 | 时机与幂等 | 错误传播 |
| --- | --- | --- |
| `TrySelfRecoverFromOpLog` | serving 前；自身 source 最多尝试 3 次，间隔约 200 毫秒；物化后定局 | 错误返回给 Supervisor，拒绝服务 |
| `TryRecoverFromDeadOwnerOpLog` | 普通 slot 导入屏障期；source 锁串行，成功或无流后记录已处理来源 | 错误不定局，允许后续重试；无流与无 OpLog 可能走原有冷态语义 |
| `AdoptMaterializeFromDeadOwner` | 环领养 staging；返回 ErrorCode 与 stream_present | INCOMPLETE 延后，其他结果由环运行时决定是否冷重建收尾 |
| `RestoreFromBatchOpLogPromotion` | 有上游晋升上下文恢复 | 恢复不支持或失败时不应忽略 |

来源处理登记是进程内状态，不是长期保留多代 rank 来源区间的恢复目录。
恢复哪个 source 的能力，不等于能够自动确定某 rank 所有历史来源。

### 14.4 VSegment 恢复边界

aligned 模式下 `ApplyVSegmentStateEntry` 跳过 VSEGMENT_RESERVE/RELEASE，
对象引用与完整状态快照参与 allocator 重建。不能据 reservation 日志存在就承诺所有中途写入可续传。
“普通导入缺 quota 状态拒绝”和“reshard/领养中的冷重建收尾”是不同错误策略，
验收时必须明确当前走的是哪一个入口。[F-VSEG-HA]

## 15 F14 CVM 管理 HTTP

### 15.1 接口清单

端口通过 `cvm_http_port` 启用，默认 0；默认绑定 host 为 `0.0.0.0`。
这里描述 CvmHttpServer 的真实路由，不混入其他管理 HTTP 服务。[F-HTTP]

| 方法与路径 | 输入 | 成功含义 | 主要错误 |
| --- | --- | --- | --- |
| `GET /health` | 无 | 200、正文 OK，仅接口响应正常 | 不检查所有 slot/etcd/日志状态 |
| `GET /segment_view` | 无 | JSON 资源视图 | 空结果返回 404 |
| `GET /ring_slots` | 无 | G、当前成员、rank 记录与迁移意图视图 | 读取失败返回 500；多次读取并非一份全局原子快照 |
| `POST /reshard` | query：rank、target | 200；已完成幂等情况或迁移请求已接受 | 400 参数/存活不满足；404 rank 不存在；409 冲突；500 其他失败 |
| `POST /vsegment_quota` | 必填 member_count、stripe_size、member_extent_size | 规划并发布 quota，返回摘要 | 400 参数无效；409 重复/发布竞争；500 后端或其他错误 |

quota 可选参数包括 reserved_ratio、initial_vsegment_count、required_medium、io_alignment、
max_etcd_value_bytes。应用允许的编码大小仍须与实际 etcd 限额共同满足，不能只依据接口参数扩大值。

### 15.2 reshard 参数处理

`TriggerReshard(rank,target)` 验证 G/rank、现有归属、源和目标存活。
目标已拥有 rank 返回幂等 OK；同一目标迁移中也可 OK，不同目标迁移中返回冲突。
源已失效时拒绝把请求当健康迁移，交由故障恢复机制处理。
随后创建/确认同一 intent，并 CAS 标记迁移。

以下是接口调用格式示例，示例未执行，不代表存在对应节点或已经触发迁移：

```bash
curl 'http://<master-admin-host>:<cvm-http-port>/ring_slots'
curl -X POST 'http://<master-admin-host>:<cvm-http-port>/reshard?rank=1&target=<target-master-id>'
curl -X POST 'http://<master-admin-host>:<cvm-http-port>/vsegment_quota?member_count=2&stripe_size=65536&member_extent_size=1048576'
```

该服务未体现独立鉴权流程，访问范围应按部署管理面要求限制。
生产观测不能仅检查 HTTP 200，应联合 rank owner/state、intent、ready/expected、跟随与日志状态。

## 16 F15 停服 降级与退出

触发包括角色变为 Standby、进程退出请求、OpLog Writer 终止和 RPC 启动失败。
Supervisor 使用 serving gate 防止在退出/降级竞态中重新激活实例。[F-SUP]

主要资源停止顺序为：

1. 停止/排空 handler worker，停止当前 RPC 服务入口。
2. 停止 RingStandbyRuntime 并 join，解除其当前 MasterService 指针。
3. 停止指标上报、slot 心跳、InterMaster 通道与 reshard driver。
4. 停止 OpLog Writer，解除相关回调/服务信号。
5. 解除 serving 状态、管理标签关联及 HTTP 元数据清理。
6. 非退出场景回到 Standby；控制器成员职责可继续存在。

析构/重启路径还需先处理 VSegment 后台初始化线程，避免其继续使用已经停止或销毁的 Writer。
完整退出最后停止 Controller 的 watch/保活等职责，避免悬挂线程和回调。

这说明已有生命周期防护，不能代替“失效 lease 后每个业务写入均被后端拒绝”的 producer fencing。

## 17 核心接口和返回语义

### 17.1 主要调用接口

以下是服务方法或内部调用形状，RPC 由既有 WrappedMasterService 注册和转发。
表中省略部分重载和实现细节，不表示新增协议。

| 接口 | 主要输入 | 主要输出 | 调用约束 |
| --- | --- | --- | --- |
| `PutStart/UpsertStart` | client_id、key、tenant_id、slice_length、ReplicateConfig | `expected<vector<Replica::Descriptor>,ErrorCode>` | 定位 owner 并检查写入就绪，客户端据描述符写数据 |
| `PutEnd/UpsertEnd` | client_id、ObjectMeta 或 key、tenant_id、replica_type、可选 operation_id | `expected<void,ErrorCode>` | 按当前对象规则完成本地写入；成功不代表 durable |
| `GetReplicaList` | key、tenant_id | `expected<GetReplicaListResponse,ErrorCode>` | 路由检查，返回副本与适用布局信息 |
| `Remove` | key、tenant_id、可选 force | `expected<void,ErrorCode>` | force 与租约/任务检查有关，不能理解为绕过全部 HA 安全约束 |
| `MountSegment` | Segment、client_id | `expected<void,ErrorCode>` | 本地挂载后发布适用 CVM 资源与挂载记录 |
| `InterMasterAllocateReplicas/FreeReplicas` | tenant/key、容量/副本要求或 allocation_token | 描述符集合或 bool/error | allocation_token 区分同 key 不同分配，旧释放不应命中新分配 |
| `ExportSlot/ExportSlotBatch/Gated` | 目标 master、slot 或区间、requester id | `SlotMetadataExport` 或集合 | 普通与 gated 导出有不同门控，需按调用入口选择 |
| `AckSlotImported/AckSlotRangeImported` | 源 master、slot/区间、importer id | bool/error | 成功导入之后调用，源确认不再服务该段后清理 |
| `CASSwitchRingSlotOwner` | namespace、rank、expected epoch、新 owner/state/target、可选 standby 列表 | 新记录或 ErrorCode | 通过旧完整 value 比较推进，版本冲突为 STALE_ROUTE |
| `RecoverStateFromOpLogStream` | source_id | stream_present、objects、segments、VSegment snapshots | 来源须符合调用点恢复条件；输出不包含全部全局状态 |

### 17.2 状态含义

| 结果或状态 | 可以判断 | 不能据此判断 |
| --- | --- | --- |
| PutEnd 成功 | 本次业务入口按现有规则完成，本地可见 | 对应日志已经提交、故障后必然恢复 |
| durable prefix 推进 | 后端确认某来源连续范围 | 当前 CVM 的所有生产者 fencing 问题已解决 |
| rank kStable | 控制记录不在该迁移状态 | 全部 slot Ready、全部历史完整 |
| node Primary | Supervisor 可进入 serving 运行阶段 | 该节点可以服务所有 slot |
| slot Ready | 该入口已按当前策略放行服务 | 迁移异常路径没有冷重建缺口 |
| Standby 已配对 | 控制目录指派了备份职责 | 该成员此刻已追平，或者已复制对象字节 |
| CVM `/health` 200 | 管理接口能够响应 | etcd、Store、allocator、跟随和恢复均正常 |

## 18 代码依据与评审入口

文中的功能编号与需求文档对应；下列链接固定到本次分析基线。

[F-SUP]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L499
[F-CTL]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/cvm_controller.cpp#L196
[F-VIEW]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/etcd_view_store.cpp#L552
[F-ASSIGN]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/cvm_controller.cpp#L1314
[F-ROUTE]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/partition/partition_router.cpp#L43
[F-CLIENT]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_client.cpp#L835
[F-READY]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L1762
[F-MIGRATOR]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/slot_migrator.cpp#L42
[F-PUT]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L10056
[F-GET]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L9134
[F-SEGMENT]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L4013
[F-VSEG]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L2039
[F-RESHARD]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L3434
[F-STANDBY]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/hot_standby_service.cpp#L214
[F-ADOPT]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L860
[F-OPLOG]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17145
[F-RECOVER]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L17229
[F-VSEG-HA]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/vsegment/vsegment_ha.cpp#L335
[F-HTTP]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/cvm_http_server.cpp#L134

评审时建议按 F05/F06/F11/F12/F13 的顺序联合检查路由、服务权、交接和恢复，
并与需求文档第 7 节逐项核对限制。普通对象功能正常，不足以证明这些故障路径全部成立。
