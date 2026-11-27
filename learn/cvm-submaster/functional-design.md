# CVM 与 SubMaster 功能设计说明书

| 项目 | 内容 |
| --- | --- |
| 版本与日期 | V2（2.0），2026-11-27 |
| 分支与基线 | `sy-supercache-snapshot-1113@b3212a9868f11bcf6507821b82caa1b997510be2` |
| 文档用途 | 保留现有实现分析；补充唯一主 CVM、rank 备份、快照恢复及 Store 健康的 V2 待实现设计 |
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
| [F16](#19-f16-独立心跳与唯一主-cvm) | 独立角色心跳、CVM 选主及控制 fencing（待实现） | CvmController、EtcdViewStore、Supervisor | R21–R23、R29 |
| [F17](#20-f17-rank-备份与来源日志隔离) | rank 配对、备份回放及历史目录（待实现） | 主 CVM、rank 备份运行时、Writer/Applier | R24、R25、R28、R29 |
| [F18](#21-f18-rank-共享快照与故障接管) | 共享快照、恢复证明及共同裁剪（待实现） | snapshot 框架、恢复协调器 | R26–R28、R30 |
| [F19](#22-f19-store-etcd-心跳与-vsegment-故障门控) | Store 心跳、UB 统计及读写健康门控（待实现） | Store、主 CVM、VSegmentService、SDK | R31–R35 |

F01–F15 保留当前主要实现路径，源码引用仍固定到 V1 的 `c577344d`；`b3212a98` 增加原说明书。
F16–F19 及明确标记 V2 的图是新增设计，全部待实现，本次不修改业务代码。
同一主题有差异时，原章节用于说明现状，F16–F19 用于说明目标，不把旧异常路径继续作为新契约。
“返回 OK”“控制状态 Stable”“进程 serving”“slot Ready”“日志 durable”具有不同含义，
不得在接口调用和监控中互相替代。

## 2 F01 进程注册与初始化

**V2 对照：**现有单一注册与角色流程改为 F16 的独立 CVM/SubMaster lease；下图是目标时序。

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

![功能图 1 V2 独立注册、选主与恢复后启服（待实现）](assets/functional-1.svg)

<details>
<summary>展开启动时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant P as Supervisor
    participant C as CvmController
    participant E as etcd
    participant M as SubMaster
    P->>C: Start，独立 CVM incarnation
    C->>E: 注册 CVM lease 并持续保活
    C->>E: 候选排序后事务竞争 leader 和新 term
    alt 赢得 leadership
        C->>E: 初始化或加载 S、G 与持久化任务
    else 已有有效主
        C->>C: Follower 观察，控制请求重定向
    end
    P->>M: 注册独立 SubMaster 服务 lease
    Note over C,M: 两类 lease 的保活互不替代
    E-->>M: 当前主提交的 rank 服务或备份任务
    M->>M: 恢复基线与日志，验证 allocator 和健康门
    M->>E: 发布接管检查点与当前任务 ACK
    C->>E: 校验 term、owner_epoch，提交 Ready
    M->>M: 仅开放 Ready rank 的服务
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

**V2 对照：**以下并发首启退避和各节点自主认领是现状；F16 改为唯一主 CVM初始化和决策，
F17 默认按 rank 配备份，不依赖打开旧的互备环境变量。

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
V2 增加独立 CVM leader/term 展示，SubMaster 的 Primary/Standby 角色仍不等于 CVM 主从。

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
V2 在此基础上增加 F18 的完整恢复证明与接管检查点、F19 的健康视图门，不允许恢复部分状态就 Ready。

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

**V2 对照：**F19 增加故障副本过滤和客户端描述符失效门；没有健康副本是不可用，不是 key 不存在。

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

**V2 对照：**挂载关系绑定 SubMaster 服务身份；Store 存活改由其独立 etcd lease 表达。
资源目录和 lease 分离，Store 超时不能先删目录而丢失故障依赖，详见 F19。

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

**V2 对照：**以下 driver 步骤是当前实现；V2 目标见下图及 F18.5，源中途死亡不能再以部分 Ready 收尾。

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

![功能图 3 V2 主 CVM 决策、持久化交接与 ACK（待实现）](assets/functional-3.svg)

<details>
<summary>展开迁移时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant C as 主 CVM
    participant E as etcd
    participant S as 源 SubMaster
    participant T as 目标 SubMaster
    participant O as 共享快照存储
    C->>E: 比较有效 term，持久化迁移 task_id
    E-->>S: 冻结指定 rank 的新写并排空已进入变更
    S->>E: Flush 已接受日志，提交封存边界
    S-->>T: 交接基线、来源目录及 allocator 状态
    C->>E: 推进 owner_epoch，目标保持未 Ready
    T->>T: 按封存边界恢复并校验健康门
    T->>O: 持久化接管检查点
    T->>E: 发布目录并提交当前任务安装 ACK
    C->>E: 校验恢复证明，提交 Ready
    E-->>S: 已提交安装 ACK，允许清理源运行态
    Note over S,O: 日志历史仍服从共同裁剪边界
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

![功能图 4 V2 serving 成员分级接管故障 rank（待实现）](assets/functional-4.svg)

<details>
<summary>展开环领养时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant C as 主 CVM
    participant E as etcd
    participant M as 接管 SubMaster
    participant O as 共享快照存储
    C->>E: 确认旧服务 lease 失效并封存来源边界
    C->>E: 持久化恢复任务、来源目录与新 owner_epoch
    E-->>M: 指定 rank 恢复任务
    Note over M: 其他 Ready rank 继续服务
    M->>M: 校验备份基线和剩余日志覆盖
    alt 可以连续补齐
        M->>E: 回放至封存 durable 边界
    else 备份或日志覆盖不完整
        M->>O: 加载可信 rank 快照
        M->>E: 按历史来源链回放后续日志
    end
    alt 校验完整
        M->>O: 写入接管检查点
        M->>E: 发布目录、幂等安装 ACK
        C->>E: 校验当前 term 和任务，提交 Ready
    else 仍有恢复缺口
        M->>E: 记录缺口与恢复 pin
        Note over M: 保持不可服务，禁止空重建
    end
```

</details>

该路径在非 INCOMPLETE 的一些错误下会告警后按冷重建收尾，不能统称为完整恢复成功。
上图是 F18 的 V2 替代流程；本段及下面的内存 staging 描述仍是当前实现，不代表 V2 允许冷重建。
dead source id 保存在 `staged_adoption_source_` 内存映射；若进程在 staging 窗口重启，
映射丢失时保持写屏障并告警，可能需要人工处置。
它与持久化 ReshardIntent 的健康迁移断点机制不同。

## 14 F13 后台持久化与故障恢复

**V2 对照：**F17/F18 补来源身份、rank 过滤、共享快照和历史目录；本节“无快照/从头回放”
及各调用点冷重建行为仍为当前代码事实。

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

**V2 对照：**所有修改型管理请求仅主 CVM接受；follower 返回主地址和任期供重定向。
只读管理接口可继续提供本地视图，但必须暴露观测 revision，不能把本地缓存当原子集群快照。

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

**V2 对照：**CVM 控制 lease 丢失只撤销控制决策权；SubMaster 服务 lease 丢失关闭其写入/producer。
进程完整退出仍依序停服务、跟随、日志及保活。一个 rank 恢复失败不能无条件终止其他 rank。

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

文中的功能编号与需求文档对应；下列链接保留 V1 源码基线，描述的是当前实现。
新增 F16–F19 是 V2 待实现协议，其拟议接口不表示仓库已存在同名方法。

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

## 19 F16 独立心跳与唯一主 CVM

**状态：V2 新增设计／待实现。对应 R21–R23、R29。** 保持 CVM 嵌入 Master，
复用现有 etcd 注册/条件更新和通用 etcd leader coordinator 的租约组织，不直接复用非 CVM
全局单主的键空间，也不把 SubMaster Primary 当成 CVM leader。

### 19.1 身份、记录与控制权限

下面路径相对于 `/cvm/<ns>/`，是拟议控制记录；对象和快照大块内容不写入这些键。

| 路径 | 内容与生命周期 | 写入者 |
| --- | --- | --- |
| `cvms/<cvm_id>` | incarnation、地址、协议能力，绑定独立 CVM lease | 本 CVM，比较当前注册身份 |
| `leader_term` | 持久单调任期，不随 lease 删除 | 成功选主事务 |
| `leader` | cvm_id、incarnation、term、lease_id，绑定该 CVM lease | 成功选主事务 |
| `masters/<submaster_id>` | 保留原地址/角色字段，新增 incarnation、服务状态，改绑独立服务 lease | 本 SubMaster，禁止旧 incarnation 覆写 |
| `ring_slots/<rank>` | 保留原 CAS epoch，增加 owner incarnation、owner_epoch、服务状态与备份状态 | 仅主 CVM，比较有效 leader 和旧归属 |
| `tasks/<task_id>` | 类型、rank、目标、owner_epoch、授权 term、目录 revision、持久化阶段 | 仅主 CVM决策/提交阶段 |
| `task_reports/<task_id>/<executor>` | 执行者 incarnation、授权 term、阶段、安装/恢复证据 | 被指派执行者，不能自行提交 Ready |
| `rank_recovery/<rank>` | 可信基线、历史来源区间、检查点及恢复 pin | 合法 owner 发布普通快照；主 CVM提交来源切换和接管授权 |

恢复目录将普通快照指针和主决策的来源/任务字段拆为不同子键，通过各自 CAS 更新，避免正常
快照覆盖控制状态。`leader_term`、`incarnation`、`owner_epoch`、归属 CAS epoch、
`health_epoch`、source seq 和 etcd revision 各有用途，不互相替代。

控制决策事务同时比较当前 `leader` 的完整身份和 term、租约绑定及目标记录 revision。
租约失效导致 leader 键删除；即使旧主尚未收到 watch，它也无法再通过控制事务。
本地续租失效立即关闭控制准入。SubMaster/Store 自己可以续租和提交事实，不获得决策权限。

### 19.2 启动选主、续租与主失效

1. CVM 以新 incarnation 申请独立 lease 并注册，启动专用保活；不能被初始化、迁移、快照阻塞。
2. 按现有 `create_revision/master_id` 排序确定候选尝试顺序。排序只用于退避优先级，所有存活候选
   都能在无主时尝试，不等待不可达的首位候选主动让权。
3. 有有效 leader 则进入 Follower；没有 leader 时，事务比较 leader 不存在和旧持久 term，
   原子写入 `term+1` 及绑定本 lease 的 leader。失败者重读，不以本地排序宣称已当选。
4. 新主加载固定 S/G 和未完成任务。空集群由该主初始化；多节点并发首启无需单节点先 bootstrap。
5. leader 键到期或删除后触发新一轮竞争；不凭本地墙钟或一次 RPC 失败强行覆盖仍有效主。
6. 旧主失去租约立即降为 Follower；迟到控制写因 term/身份比较失败。无主期间不创建新控制任务。

只有全新 namespace 的首次创建任务可以声明可信空基线，并持久化 `BOOTSTRAP` 任务及空检查点。
已有 rank 缺日志/目录不能据此走空初始化；这与 F18 禁止的故障后空重建严格区分。

SubMaster 另开服务 lease 和保活循环。服务 lease 自身失效时撤销本地写入、停止该 producer，
日志后端通过 producer token/服务租约阻断旧进程。CVM 换主不自动撤销仍有效的服务 lease。
稳定 Ready rank 可按已提交归属继续服务；尚在恢复的 rank 不因没有主而自行 Ready。

### 19.3 持久化任务与 ACK

任务使用稳定 `task_id`，状态为 `PLANNED -> EXECUTING -> INSTALLED -> COMMITTED`，
不可重试错误记录 `BLOCKED`，材料补齐后可重新授权。执行者必须匹配 incarnation、owner_epoch
和授权 term；同一任务/阶段重复 report 幂等，不重复导入、回收或分配。

只有当前主能提交 owner/Ready/健康变化。新主保留原 task_id，读取已持久化报告，验证共享产物
后以新 term 重新授权剩余动作；旧 term 的 ACK 不直接接受，由当前授权执行者确认并重发。
普通数据面请求不携带 CVM term 来追随每次换主，使用本 rank owner token 和服务 lease。

### 19.4 错误与升级约束

follower 的修改型管理请求返回当前主地址/term；路由或 owner 版本冲突沿用 `STALE_ROUTE`。
读取不到有效主时返回控制不可用，不伪装请求已接受。拟议错误语义与现有错误码映射见第 23 节。
watch 断开或 compact 后执行一致性快照读取，再从其 revision 后续 watch，不能跳过事件缺口。

上线 V2 前停止 V1 的自主 rank 抢占/配对/健康写入者，撤销其控制写权限，再开放 V2 leader 写入。
仅让 V2 写入者比较 term，无法阻止 V1 无条件覆盖键，因此不支持两种控制模式混合运行。
S/G 不热改；原 rank 升级需先形成可信基线与来源目录，无法证明历史时保持未就绪，不能补一个空目录。

## 20 F17 rank 备份与来源日志隔离

**状态：V2 新增设计／待实现。对应 R24、R25、R28、R29。** 固定每 rank 一备，
保持当前 per-SubMaster 来源流，不改成每 rank 一个日志流或每 rank 一个常驻线程。

### 20.1 备份选择与替换

1. 主 CVM从独立服务 lease 有效、支持 V2 的 SubMaster 构建候选集合；节点级 host_id 与 RPC 地址分开。
2. 复用 `slot_hash.h` 的稳定 `VNodePosition` 和 128 虚拟节点参数；碰撞以稳定 member_id/vnode 序号
   排序。对 rank 从 owner 的第 `rank % 128` 个虚拟点之后顺时针遍历，去重成员并跳过 owner。
3. 在遍历顺序中优先取第一位不同 host_id 的存活成员；没有时取第一位同主机成员并标记降级；
   没有其他成员时记录 `NO_BACKUP`，不选自己、不把缺备份当作已有冗余。
4. 将选择结果及 membership revision 持久化。正常请求不重建环，成员变化由主 CVM统一重新计算，
   备份变更推进归属 CAS epoch，不推进 owner_epoch，也不搬动该 rank 的 primary。
5. 新备先置 `INITIALIZING`，安装基线后进入 `FOLLOWING`；满足连续性检查才 `READY`。
   可用的旧备在候选初始化期间保留为过渡备份；新备就绪后再撤旧备。旧备已死则明确显示保护缺口。

READY 表示当前记录的基线/扫描位置可信，不代表零延迟。接管时仍须验证剩余日志可补齐。
单个 SubMaster 可以同时 serving 多个 rank、备份多个 rank，互不改变它的整体进程角色。
V2 不以默认关闭的 `MC_STANDBY_MUTUAL_PAIRING` 作为是否建立所需备份的决定条件。

### 20.2 来源流、过滤与删除顺序

| 状态 | 定义 |
| --- | --- |
| source durable cursor | 后端确认的 `(batch_id,last_seq)`，只在本 source 内有序 |
| rank scanned cursor | 该 rank 已验证并扫描过的 source 位置，包含被过滤的记录 |
| rank materialized state | 从可信基线按来源链重放后的本 rank 对象和必要依赖 |
| source interval | source_id、producer incarnation、owner_epoch、起始位置与封存结束位置 |

对象操作用固定 S/G 的 tenant/key→slot→rank 规则过滤；删除 tombstone 与写入采用相同归属。
VSegment/allocator 操作用 partition 归属，Segment 注册/卸载按实际依赖保存；无 key 的全局操作
不能直接丢弃，也不能无条件跨 rank 删除共享 Segment。安装时做依赖校验及引用合并。

即使某 batch 对该 rank 没有变更，也必须验证编码、校验和与连续性，再推进 scanned cursor；
不得将“最近一次相关操作 seq”当成回放位置。同来源可复用 reader，逻辑游标与物化空间仍按 rank 隔离。
跨来源按恢复目录指定区间逐段应用，不比较不同 source 的最大 seq，也不把“已有 key 就跳过”
作为跨来源幂等规则；采用 `(rank,owner_epoch,source,producer_incarnation,seq)` 身份去重，
严格执行后代的删除/覆盖，防止旧对象复活。

### 20.3 producer 与 rank owner 的双重 fencing

来源流沿用现有物理路径，新增后端 producer token，绑定 SubMaster incarnation 和有效服务 lease。
同名重启先封存上一 producer 区间、恢复该流已提交位置，再授予新 producer；不可复用旧 lease/token。
同一来源的 batch 与 durable prefix 仍事务提交，fencing 比较进入该事务，不能只靠本地 watch。

每条可归属操作还冻结 rank 与 owner_epoch。owner 切换前先建立写屏障；来源提交事务验证该 batch
涉及的 rank owner token，不接受已被封存的 rank 尾部。不能因为 producer 仍服务其他 rank 就接受
迁出 rank 的旧记录。混合 rank 的原子提交组不得拆成部分成功；发现过期 rank 时该组整体拒绝，
撤销/终结相应旧 owner 操作，其他 rank 的独立组重新组批，不把整条来源永久卡死。

健康迁移先停止源 rank 新变更、排空已进入变更并 Flush 已接受日志，再封存最终 cursor。
故障接管先撤销旧服务 producer 权限，再一致性读取其最后 durable prefix，作为该区间结束。
封存记录与授权切换必须串行比较，防止读到边界后仍有旧 batch 追加。主 CVM与日志发布跨键空间
时仍须由同一可比较 token/后端事务闭合，不能用两个独立“读后写”声称有屏障。

### 20.4 持久化恢复目录

`rank_recovery/<rank>` 保存目录版本、owner_epoch、基线引用及有序来源区间。
快照基线记录每来源扫描位置向量和已封存历史，不能只有一个无 source 的 `last_seq`。
迁入、接管和同身份重启时先持久化来源转换及恢复 pin；目标安装后仍能重放完整历史。

备份本地内存丢失后，从共享检查点和区间重建；持久化 cursor 不能被当成本地内存仍存在的证据。
新 owner 在 Ready 前按 F18 发布接管检查点，之后旧区间只有在共同裁剪规则允许时才能解除 pin。
不允许只记进程内 dead source id，也不允许删除目录后以“无日志”宣称新空 rank。

## 21 F18 rank 共享快照与故障接管

**状态：V2 新增设计／待实现。对应 R26–R28、R30。** 复用现有 snapshot 框架，
显式补上当前 multi_source/partitioned streams 不支持的 rank 基线与位置向量，不直接打开开关就宣称完成。

### 21.1 快照内容与位置

SubMaster 为其拥有的 rank 周期快照，复用现有 `snapshot_interval_seconds`、capture、chunk
writer、manifest 校验和对象存储后端。rank 调度使用有界共享 worker，错开执行，不创建每 rank
一个保活或快照线程。共享存储必须在源节点完全失联时仍能由接管者读取。

capture 输入是按 durable prefix 连续回放的已提交镜像；Primary 的在线 kvmeta 可能领先日志，
不能直接冻结在线状态后随意附一个较旧 prefix。异步 PutEnd 语义不变，快照不进入其同步成功路径。

| 快照内容 | 必须携带的证据 |
| --- | --- |
| 本 rank kvmeta 与删除后的物化结果 | 固定 S/G、rank 身份、对象版本与副本描述 |
| 必要 Segment 描述与引用 | Store/PSegment 身份、布局/注册代次；不是 Store 仍存活的证明 |
| VSegment 布局与 allocator 状态 | 分区、owner 代次、活跃 extents；未完成 reservation 显式终止或恢复，不能默认为空闲 |
| rank 恢复目录 | 来源区间链、producer incarnation、owner_epoch、每来源扫描位置向量 |
| 完整性数据 | schema、snapshot_id、chunk 数量、大小/校验和、manifest 校验、目录 revision |

rank 的一致 cut 是来源链上的位置向量。不得把多个 source 的最大 seq 作为共同位置，
也不得将一个 source 的共享镜像内其他 rank 对象意外写入该快照。

### 21.2 生成与发布

1. 取得 rank 的维护 lease 和 capture 位置，pin 住恢复所需来源范围；校验 owner_epoch/目录版本。
2. 从已提交镜像捕获 rank 对象、依赖和 allocator，记录精确位置向量；上传 chunks、manifest。
3. 对共享 artifact 校验完整性。上传失败不推进 latest，不撤旧指针，不裁剪日志；残留未发布文件由 GC 清理。
4. CAS 比较当前 owner 身份、owner_epoch、维护 lease 和目录 revision，发布 rank 快照目录；
   移交或 owner 失效的发布者不能覆盖新代指针。CVM 正常换主不单独使合法 owner 的周期 capture 作废。
5. 新快照验证成功后旧 latest 变为 fallback，至少保留最新和一个回退快照及各自所需日志。
   解除 capture pin 后，按 21.6 独立计算日志可裁剪范围。

现有单流 manifest 的 artifact 编码继续复用；rank 目录新增范围与位置向量封装，并使用明确的新 schema。
旧读者不认识新 schema 时拒绝，不把多个 source 丢成旧格式的单一 cursor。

![功能图 5 V2 rank 周期快照发布（待实现）](assets/functional-5.svg)

<details>
<summary>展开 V2 快照时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant M as SubMaster 快照调度器
    participant D as rank 已提交镜像
    participant E as etcd 目录与日志位置
    participant O as 共享快照存储
    M->>E: 取得维护 lease，pin 来源区间
    M->>D: capture rank 与位置向量
    D-->>M: kvmeta、依赖和 allocator 的一致视图
    M->>O: 写 chunks 与 manifest 并校验
    alt 上传完整且 owner 仍有效
        M->>E: CAS 发布 rank latest 与 fallback
        M->>E: 解除 capture pin
        M->>E: 汇总所有 rank 和恢复 pin 后计算裁剪边界
    else 失败或归属已改变
        M->>E: 不推进快照指针，不裁剪所需日志
    end
```

</details>

### 21.3 接管决策与恢复证明

主 CVM确认旧服务 lease 失效，按 F17 撤销旧 producer/owner 权限并封存 durable 边界。
优先选择已指派且存活的备 SubMaster；无备或备不适用时，在同一成员环中选择其他存活执行者。
写入 task_id、目录 revision、封存位置、目标与新 owner_epoch；该 rank 的服务状态为 `RECOVERING`。

判断备份可直接补齐的条件必须同时满足：

- 本地实际物化基线存在且身份、校验、来源链匹配，不只存在一个持久化 cursor。
- 从基线位置到每段封存位置的 batch/sequence 连续、未被裁剪，后续区间起点对应前代切换。
- 对象、Segment 和 VSegment/allocator 依赖完整，过滤策略与固定 S/G 一致。

满足时从备份基线补齐；不满足时不把落后本身当永久失败，选择目录内可接到保留日志的共享快照
重建 staging，再按有序来源区间补齐。最新快照损坏可用 fallback，但同样必须校验其后全部日志。
原节点完全失联时不尝试依赖它发送本地快照；RPC 导出仅是健康迁移可用的加速来源。

### 21.4 安装、Ready 与不可恢复

1. staging 中校验完成后冻结恢复证明：基线、已覆盖区间、最后 cursor 向量、目录 revision 和校验摘要。
2. 仅安装目标 rank，对象和删除按日志顺序合并；allocator 不能覆盖其他 Ready rank 的活跃 extent。
3. 叠加最新 Store/PSegment 健康门；快照中的旧健康值不得覆盖已发布故障。
4. 将已安装状态生成共享接管检查点并发布目录，再提交 `task_id/term/owner_epoch/executor incarnation`
   及恢复证明。主 CVM验证报告和服务 lease 后提交 `READY`，执行者最后开放该 rank 服务。
5. 重复执行以检查点和任务阶段幂等收敛；接管者在任一步骤重启，重新读取共享目录，不依赖进程内 staging id。

有日志缺口、无法加载任何完整快照或 allocator 不完整时，记录 `RECOVERY_BLOCKED` 原因，
保留目录与恢复 pin，返回明确不可用/持久化失败；禁止空重建、部分 Ready 或对象不存在。
仅主 CVM在补齐材料后重新授权，不因超时次数达到阈值而把不可证明状态当成功。

“完整”止于封存的 durable 边界。PutEnd 已成功但未入队/未 durable 的更新可能丢失；
保留原异步 RPO，不承诺这些更新能由快照或备份补回。

### 21.5 健康迁移与再次故障

管理请求先交主 CVM生成持久化迁移任务。源冻结指定 rank 的新写、排空已进入变更并 Flush
已接受日志，提交封存 cursor 和可恢复基线；目标按相同恢复流程安装，owner_epoch 随切换推进。
普通迁移不搬 Store 对象字节，但必须保存相应布局/allocator 状态。

目标发布接管检查点并经主 CVM提交 Ready 后，源才按相同 task_id/owner_epoch 的已提交安装
ACK 清理运行态；旧内存导出不是唯一恢复材料。源中途死亡则改按已有共享材料恢复，缺口未补齐不 Ready。
目标随后立即故障，从新检查点恢复，不只读取新 owner 尚未包含迁入存量的增量日志。

### 21.6 裁剪与 pin

对每个 source 计算所涉及全部 rank 的安全裁剪位置；只有每个 rank 都有一个保留快照覆盖
待删除区间，且从快照能连续接到保留尾部时才可推进。额外取 fallback、进行中的迁移/接管、
备份初始化和 capture pin 的最低需求边界，仍有依赖则停止推进。完成任务并发布可用新基线后才解除相应 pin。

批次跨 rank 时只裁完整批次，不拆掉其他 rank 仍需的条目。慢备份可以重建到更新快照，但必须先
持久化其重建基线与 pin 转换，再释放旧依赖；不能先删日志再期待它自行补齐。
artifact GC、快照目录更新、source oplog pruning 分别验证引用与边界，失败不回退到无保护裁剪。

## 22 F19 Store ETCD 心跳与 VSegment 故障门控

**状态：V2 新增设计／待实现。对应 R31–R35。** 替换当前 `StorageHeartbeatThreadMain`
中用于存活的 `MasterClient::Ping()` 和面向全部 SubMaster 的保活 Ping；不删除挂载/任务业务功能。

### 22.1 心跳、统计与注册

Store 启动时注册 `stores/<store_id>`，绑定独立 lease，报告以下字段并持续更新：

| 字段 | 约束 |
| --- | --- |
| store_id、incarnation、endpoint | 稳定节点身份与本次进程代次分开；注册更新比较当前 incarnation/lease |
| heartbeat_seq | 同 incarnation 单调递增；乱序/重复按序号幂等处理，旧 incarnation 拒绝 |
| ub_inventory_revision、ub_total、ub_failed、ub_stats_valid | 本地配置的物理 UB 口集合及有效统计；`0 <= failed <= total` |
| PSegment 注册引用/版本 | 关联持久化资源目录，便于重建 Store→PSegment 关系，不把全部对象目录放进心跳 |

统计来自本地传输设备健康适配器，以唯一物理端口身份去重，不能将 peer 失败、Jetty 退休或
某条业务路径失败直接计作本地端口故障。适配器不可提供可信设备级状态时上报统计无效，不能填健康的零值。
库存变化同时更新清单版本与计数，禁止混用不同版本分子/分母。非 UB 或未知库存的 0/0 不触发全部 UB 故障。

心跳值更新与 lease 保活由独立上报循环协调；不能单独持续 KeepAlive 却永远保留旧健康值。
只有新一轮健康采样已按本 incarnation/序号成功写入，才允许继续下一轮保活；停止采样/写值的
存活进程也必须停止续租，最终触发超时，而非被一条仍工作的 lease 线程无限掩盖。
不使用跨机器墙钟差判断超时，以 etcd lease 到期为依据。

Store 资源描述和 PSegment 依赖在无 lease 的持久目录中保存，lease 删除不清理依赖索引。
新 Store incarnation 需重新注册/验证其 PSegment；同名重启不证明旧 DRAM 内容和布局仍有效。

### 22.2 主 CVM 故障决策与依赖传播

故障触发条件为：Store lease 到期，或当前 incarnation 的有效上报满足
`ub_total > 0 && ub_failed == ub_total`。部分端口故障不上升为整个 Store 故障，保留传输层择路。
统计无效不是全部故障，也不是可恢复健康证据；心跳完全停止仍由 lease 规则判定。

主 CVM事务比较当前 leadership、Store incarnation/观测 revision，写持久化
`store_health/<store_id>`，记录 `FAILED`、原因、health_epoch、关联 incarnation。
根故障与精确观测绑定，已重注册的新代不会被旧 lease 的迟到 DELETE 误判。

遍历持久化反向索引得到全部关联 PSegment，再取引用任一故障 PSegment 的全部 VSegment。
记录 `vsegment_health/<vsegment_id>` 的依赖原因和版本，状态变更幂等；条带化布局任一成员失败
则整个 VSegment 故障。新挂载/布局更新同样检查根故障，不能在扇出期间创建漏标的健康 VSegment。

SubMaster 和 SDK watch 根故障与版本化布局，在本地依赖索引先阻断受影响请求，不等待所有
派生健康键写完。watch 断开时将无法证明新鲜的相关描述符置为待验证，重新读取一致视图再恢复；
每进程共享 watch/缓存，不按对象创建 watch，不在每次 I/O 同步读取 etcd。
主 CVM换主重扫根故障和未完成派生任务，维持原 health_epoch，不因重复展开产生健康抖动。

### 22.3 写避让、健康副本读取与快错

- PutStart/UpsertStart/分配接口排除任一依赖故障的 VSegment；健康容量不足按现有分配错误返回。
- 描述符附带可校验的资源 incarnation/布局及健康版本。分配发布前再验版本，避免选中后恰好故障。
- PutEnd/UpsertEnd 再验已分配资源。已知故障副本不能直接转为可读 COMPLETE；健康副本满足
  原请求副本策略时才按该策略完成，否则失败，不擅自降低副本要求。
- GetReplicaList 与 SDK 选择时过滤故障副本；存在健康副本继续读，没有则立即返回存储不可用，
  不返回 key 不存在、不等待 UB 数据面超时。故障副本的目录保留以便恢复和诊断。
- 客户端接收到失效事件后废弃对应缓存描述符，在新投递前做本地版本检查；事件传播前已经发出的
  请求仍按正常传输完成/超时终结。“快速”从本地健康门已应用时成立，不承诺零传播延迟。

将资源标故障不立即 free extent、注销 MR 或释放仍被在途请求引用的 buffer；回收继续满足数据面
终结和 allocator 的持久化条件。submaster 恢复元数据时也必须重新叠加当前故障门。

![功能图 6 V2 Store 故障到读写门控（待实现）](assets/functional-6.svg)

<details>
<summary>展开 V2 Store 健康时序 Mermaid 图源</summary>

```mermaid
sequenceDiagram
    participant S as Store
    participant E as etcd
    participant C as 主 CVM
    participant M as SubMaster
    participant K as 客户端 SDK
    S->>E: 独立 lease 心跳与有效物理 UB 计数
    E-->>C: Store lease 到期或全部 UB 故障事实
    C->>E: 校验任期与 incarnation，发布根故障
    E-->>M: 健康 watch，按本地依赖阻断分配
    E-->>K: 健康 watch，使缓存描述符失效
    C->>E: 幂等展开关联 PSegment 与 VSegment
    K->>M: 查询对象副本
    alt 存在健康副本
        M-->>K: 仅返回可用副本
    else 没有健康副本
        M-->>K: 立即返回存储不可用
    end
    Note over S,K: 故障不直接回收 extents 或取消已发出的 DMA
```

</details>

### 22.4 恢复与业务通道保留

Store 新心跳只提交事实，不自行清除故障。主 CVM在有效 lease、可信且非全部故障的 UB 统计下
先置 `RECOVERING`，验证 PSegment 注册、incarnation、布局和数据有效性；旧代 DRAM 丢失不能
仅因端口恢复就重新开放。必要重挂载和元数据校验由原业务通道执行并报告当前任务结果。

所有成员依赖均正常后，由主 CVM生成更高 health_epoch 并提交 `HEALTHY`；仍有另一个故障 Store
或未验证 PSegment 的 VSegment 不恢复。旧心跳、旧 ACK、旧 snapshot 不能降健康版本或清故障原因。
恢复中再故障则新决策回到 FAILED；同一已失败 incarnation 的重复事件保持幂等。

保留 Mount/ReMount、gather endpoint 发布、offload/promotion/删除任务等控制能力。
原 Ping 的 NEED_REMOUNT 反馈改由独立业务状态/任务通道承载，不再依赖存活 Ping 响应；
业务 RPC 可按需或原任务周期调用，但其成败不判 Store 生死。各 SubMaster 的旧 ClientMonitor
不能继续按缺少 Ping 卸载已由 Store lease 管理的资源；普通非 Store 客户端不因此取消自身会话管理。

## 23 V2 接口语义、验收与落地边界

### 23.1 拟议接口契约

以下为需要新增或扩展的内部接口形状，不表示已存在同名 C++ 方法或可直接调用的 RPC。

| 契约 | 关键输入 | 返回与拒绝条件 |
| --- | --- | --- |
| 竞争/续租 CVM leadership | cvm_id、incarnation、lease、expected term | 新 term 或当前主；租约失效不能提交控制写 |
| 提交 rank 任务/备份计划 | leader token、rank CAS epoch、owner_epoch、task_id | 持久化任务；旧主、错代、旧视图拒绝 |
| 报告安装/恢复结果 | task_id、授权 term、执行者 incarnation、owner_epoch、恢复证明 | 幂等 report，只有当前主可提交 Ready |
| 发布 rank 快照 | owner token、维护 lease、目录 revision、基线及位置向量 | 新目录 revision；归属改变/产物不全不发布 |
| 注册/上报 Store | store_id、incarnation、lease、seq、UB 库存版本和有效计数 | 事实更新；旧进程、乱序、越界计数拒绝 |
| 发布健康决策 | leader token、观测 Store incarnation/revision、依赖与旧健康版本 | 新 health_epoch；旧决策不覆盖新代 |

无主控制请求返回可重试的控制不可用；follower 返回主地址/term 供重定向。
沿用 `STALE_ROUTE` 表达 owner/路由冲突，恢复追赶中可用 `INCOMPLETE_OPLOG_CATCH_UP`，
不可恢复材料/校验失败映射 `PERSISTENT_FAIL`，故障副本不可读映射 `UNAVAILABLE_IN_CURRENT_STATUS`。
错误响应和管理视图附原因、rank/store、相关代次及缺口位置；不能统一映射为 key 不存在。

### 23.2 验收与实施边界

需求说明书 V01–V15 是共同验收矩阵，F16 对应并发选主/失效隔离，F17 对应备份与历史链，
F18 对应快照、二次故障及共同裁剪，F19 对应 UB 统计、Store 故障和读写门控。
现有 snapshot 测试可复用框架断言，但不证明新增 rank 多来源恢复已经通过。

按依赖实施：独立身份/leader fencing → rank owner 与 producer token/历史目录 → 备份及共享快照 →
接管 Ready 门和共同裁剪 → Store 上报、依赖健康及 SDK 门控。保留异步写入语义和固定 S/G。
本次没有修改、构建或验收以上业务代码；各项新增能力均须在对应实现及故障注入通过后才能标为已实现。
