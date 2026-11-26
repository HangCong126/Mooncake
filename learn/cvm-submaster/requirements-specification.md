# CVM 与 SubMaster 需求分析说明书

| 项目 | 内容 |
| --- | --- |
| 文档版本 | 1.0 |
| 日期 | 2026-11-25 |
| 分析分支 | `sy-supercache-snapshot-1113` |
| 源码基线 | `c577344da08aee9ac2c02aa83a6151b57df0b61c` |
| 适用范围 | Mooncake Store 的 CVM 控制、SubMaster 分区服务及相关 HA 路径 |
| 关联文档 | [架构设计说明书](architecture-design.md)、[功能设计说明书](functional-design.md) |

## 1 目标与范围

CVM 即 Cache View Master，是嵌入 Master 进程的集群控制组件。
它维护成员存活、分区归属、主备关系和迁移意图。SubMaster 是承担一部分逻辑分区服务的
MasterService 实例，管理对象元数据、资源分配和对应的恢复状态。
多个 SubMaster 共同提供元数据服务，对象字节保存在 Store/Segment 上，由客户端直接访问。

本说明书从固定代码基线提炼功能需求和验收条件。表中的“已实现”表示存在相应代码路径，
不代表已经完成部署验证；“部分实现”表示机制存在但有重要边界；“待完善”表示当前不能作为承诺。
本文不把此前提出的 XMFS 方案当作本分支能力。

### 1.1 业务目标

1. 将对象元数据分散到多个 SubMaster，客户端能够定位负责某个 key 的节点。
2. 允许集群从少量节点启动，逐步补齐分区 owner 和 Standby。
3. 在健康迁移、节点故障、同身份重启后，尽可能恢复元数据并继续服务。
4. 用共享资源视图支撑多 Master 挂载、VSegment 配额规划及分区资源管理。
5. 对迁移中的不就绪状态、过期路由和恢复失败给出可识别结果，避免把它们统称为对象不存在。

### 1.2 范围边界

| 包含 | 边界 |
| --- | --- |
| 成员注册、保活、角色协调 | CVM 分支的入口条件是 etcd HA、非空集群标识和本机标识；单 SubMaster 也可进入该分支 |
| key、slot、rank 与 owner 路由 | 显式 RingSlot 与旧一致性哈希兼容路径分别描述 |
| 分区就绪、元数据交接和 reshard | 迁移元数据，不搬运 Segment 中的对象字节 |
| OpLog、Standby、自恢复、冷接管 | 保留现有异步成功和部分冷重建语义，不承诺成功写入零丢失 |
| Segment 资源视图和 VSegment 依赖 | 资源视图不能单独替代 allocator 状态恢复 |
| 管理 HTTP 和诊断 | 管理 HTTP 健康响应不等于分区已就绪或 etcd 健康 |

普通缓存 TTL、淘汰、复制、offload 和权重管理由 MasterService 的其他模块实现；
本文只分析它们与分区归属、日志和恢复相交的边界，不展开完整业务子系统。

## 2 用户与外部参与者

| 参与者 | 诉求 | 交互入口 |
| --- | --- | --- |
| 应用/客户端 SDK | 按 tenant/key 写入、查询与删除，路由变化后能识别并重试 | MasterClient、普通对象 RPC、批量 RPC |
| Store/存储客户端 | 挂载 Segment、上报资源与会话状态 | Mount/ReMount、Segment 及存活管理接口 |
| 集群运维人员 | 查看 owner、Standby 覆盖、迁移进度，触发 rank 迁移或配额规划 | CVM HTTP、管理指标与日志 |
| SubMaster 进程 | 获得服务职责、完成恢复和交接，避免写入不属于自己的分区 | CvmController、Supervisor、InterMasterRpcClient |
| etcd | 为成员、归属、迁移和 OpLog 提供持久化与条件更新 | EtcdViewStore、HaKvBackend |
| Standby 运行时 | 跟随所负责来源，晋升前追平并导出恢复状态 | StandbyController、HotStandbyService |

## 3 术语与关键约束

| 术语 | 定义 |
| --- | --- |
| `S` / slot count | key 哈希后的逻辑槽数量；默认 16384，可在启动前选择不超过 16384 的正二次幂 |
| `G` / slot group count | 稳定槽位组数量；每个组的索引称为 rank，创建后运行期保持不变 |
| `rank` | 管理和迁移单位；包含一个连续 slot 区间，不等于当前进程的注册排序位置 |
| `primary_id` | 当前 rank 的 owner；同一 SubMaster 可以兼管多个 rank |
| `standby_ids` | 该 rank 的候选备份成员，按优先级排列；不等于每个成员都在独占 Standby 角色 |
| caretaker | 一个节点兼管多个 rank 时，对其额外 rank 的兼管职责 |
| `expected_owned_` | 本机按当前视图应该拥有的 slot 集合 |
| `ready_owned_` | 本机已完成必要元数据/资源安装、允许服务的 slot 集合 |
| `RingSlotAssign.epoch` | rank 记录 CAS 的版本；owner、状态或配对更新均可使其推进 |
| `route_epoch` | 分区路由版本；数字 partition 路径使用相关 etcd 视图 revision，不等于上述 rank epoch |
| durable prefix | 某来源流已经由后端确认的连续 batch/sequence 边界，不等于在线可见状态 |

当前 Supervisor 使用本机 `local_hostname` 构造注册的 master id 和 RPC 地址。
路由层也使用 master id 作为目标地址；不能在不修改映射逻辑的前提下随意改成不具备路由含义的标识。[S1]、[S2]

## 4 功能需求

### 4.1 CVM 控制需求

| 编号 | 需求与可观察行为 | 当前状态 | 功能设计 |
| --- | --- | --- | --- |
| R01 | 节点应在集群 namespace 下注册 RPC 地址与角色，成员键使用 lease 表达存活 | 已实现；默认注册 TTL 为 3 秒，不能据此承诺 3 秒完成切换 | F01、F02 |
| R02 | 客户端和服务端应使用一致的 slot 数量与哈希规则；数量冲突应拒绝对应配置加载 | 已实现；改变 S 需要新集群 namespace | F05 |
| R03 | 应优先使用持久化 rank 归属；旧集群无记录时保留原有环推导 | 已实现；部分读取失败也可能进入回退，存在过时视图风险 | F03、F05 |
| R04 | 新集群单节点可初始化 G 个 rank，额外节点逐步认领兼管 rank | 已实现；多节点并发首启且无记录时不会自动任选节点 bootstrap | F03 |
| R05 | 并发归属变化应通过 expected epoch 和旧 value 的 CAS 决出赢家 | 已实现于归属记录；不等于每笔业务日志已被同一 token fencing | F03、F11、F13 |
| R06 | 成员应能按归属获得 Primary、Standby 或迁移目标职责 | 已实现；迁移目标先进入 Primary 运行阶段，但不自动拥有全部 slot 服务权 | F04 |
| R07 | 优先为未覆盖 rank 分配 Standby，满配时允许额外节点等待 | 已实现；纯待命节点不是默认跟随全量数据 | F03、F12 |
| R08 | 已 serving 的成员可选地互为 Standby，并优先跨主机配对 | 条件实现；`MC_STANDBY_MUTUAL_PAIRING` 默认关闭，主机判断基于地址 | F12 |
| R09 | 运维应能查看资源与 rank/迁移视图，并发起健康 owner 间的 rank 迁移 | 已实现管理入口；HTTP 接受请求不表示迁移已完成 | F14 |

### 4.2 SubMaster 服务需求

| 编号 | 需求与可观察行为 | 当前状态 | 功能设计 |
| --- | --- | --- | --- |
| R10 | 对 tenant/key 确定归属，错误目标不能直接创建本地不可达元数据 | 已实现主路径；Put/Upsert start 可向 owner 转发 | F05、F07 |
| R11 | 区分未归属和已归属未就绪；新获得分区完成安装前应返回迁移状态 | 已实现 `expected/ready` 位图；未启用/未解析路径仍有兼容放行 | F06 |
| R12 | 写开始应分配副本并建立 PROCESSING；写结束使本地对象可读 | 已实现；对象字节由客户端写 Store | F07 |
| R13 | PutEnd 应保持本地可见后异步提交日志，不新增持久化等待 | 已实现；入队失败仍可成功，需记录失败 | F07、F13 |
| R14 | 查询应定位 owner，批量调用按目标分组并恢复原结果次序 | 已实现主要路径；不提供跨 SubMaster 的批量事务原子性 | F08 |
| R15 | 后台日志应维护连续 durable prefix，按需触发持久化后回调 | 已实现 batch 与 prefix 的 KV 事务；CVM producer fencing 不完整 | F13 |
| R16 | 同一 Segment 可被多个 Master 挂载，资源事实与每个 Master 的挂载关系分开保存 | 已实现；资源描述不是对象目录，也不是全局分配事务 | F09 |
| R17 | VSegment 配额与布局应服从 owner/路由和初始化状态，缺恢复状态时避免重用活跃空间 | 条件实现；缺 quota 与 quota 存在但状态丢失有不同处理 | F10、F13 |
| R18 | 健康迁移应保留源端导出，目标安装后 ACK，再清理源端元数据 | 已实现主路径；源死亡和二次故障不具备完整零丢失保证 | F11 |
| R19 | 节点故障或重启后应使用适用的 Standby、来源日志或冷恢复路径 | 部分实现；各入口对不可恢复的处理不统一，见第 7 节 | F12、F13 |
| R20 | 降级、退出和 Writer 终止应停止服务，按生命周期顺序释放线程与资源 | 已实现主要编排；成员续租丢失到数据面停写仍缺完整 fencing 证明 | F15 |

## 5 非功能需求

| 编号 | 要求 | 当前边界与验收方式 |
| --- | --- | --- |
| N01 路由一致性 | 同一 tenant/key、S、G 和成员/归属视图应导出相同 owner | 使用固定哈希、slot/rank 对偶公式验证边界；不同版本视图之间允许暂时不一致并返回路由错误 |
| N02 并发安全 | 归属 CAS 不得出现两个成功覆盖同一旧版本的赢家 | 并发更新测试；同时验证旧 owner 的请求与日志，而不是只检查 etcd 最终值 |
| N03 恢复正确性 | 不就绪、缺 allocator 状态与真实空分区应被区分 | 正常 VSegment 导入缺恢复状态会拒绝；迁移/领养冷重建例外须单独验收 |
| N04 延迟 | 普通请求使用本地工作状态，不逐次扫描 etcd 全集 | 路由刷新、成员维护和管理读取放在相应路径；不承诺代码中未测得的 p99 |
| N05 可恢复性 | 对每种故障场景说明 RPO、RTO 和人工介入点 | PutEnd 异步窗口保留；RTO 依赖探测、watch、周期、回放和存储可用性 |
| N06 可观测性 | 可以区分归属、就绪、跟随滞后、恢复失败与实际数据丢失 | 使用 rank/epoch、ready/expected、Standby 覆盖、Writer 状态及相关日志联合判断 |
| N07 配置兼容 | 客户端、所有候选节点使用一致 S 和固定 G，互备开关与运行时同源 | 错配测试；G 不通过普通扩容热修改，新增节点在现有 G 内认领职责 |
| N08 管理访问 | 管理接口的访问范围应由部署控制 | 当前 CVM 路由未体现独立鉴权流程；端口默认关闭，启用后应按管理面部署要求隔离 |

## 6 主要使用场景与验收条件

| 场景 | 前置条件与操作 | 验收条件 |
| --- | --- | --- |
| U01 单节点创建 | 新 namespace，S/G 合法，先启动一个节点 | 生成 cluster_meta/rank 归属，节点兼管未分出的 rank；slot 就绪可以逐步完成 |
| U02 逐步扩容 | 第二个节点注册，存在存活 owner 兼管的 rank | 节点按顺序获得迁移意图，完成安装和归属切换；旧对象仍可定位 |
| U03 备用节点加入 | 无可认领 primary rank，存在未覆盖 rank | 加入其 standby_ids；跟随匹配来源，不误认所有对象都有完整备份 |
| U04 正常写读 | owner Ready，存储节点可访问 | PutStart 返回描述符；写数据、PutEnd 后本地可查；阻塞日志不改变异步成功语义 |
| U05 正常 rank 迁移 | 源/目标存活，rank 无冲突迁移 | 冻结迁出写、切 owner、导入、Ready、ACK、源清理；不搬运对象字节 |
| U06 owner 故障 | 注册消失，有适用 Standby 或接管者 | 单赢家更新归属；按对应恢复入口执行；缺口、冷重建和不可用应有明确观测 |
| U07 同身份重启 | 该来源已有日志，进程内存丢失 | 无上游时在注册业务 RPC 前尝试自身日志恢复；恢复错误不能默认为新空集群 |
| U08 allocator 状态缺失 | VSegment 有物理 quota，无法取得有效状态 | 正常导入路径返回 `PERSISTENT_FAIL`，slot 保持待就绪，避免覆盖活跃 extents |
| U09 并发控制变化 | 两个节点同时更新旧 rank epoch | 至多一个 CAS 成功，其他节点收到 `STALE_ROUTE` 并重新读取 |
| U10 部分服务异常 | etcd 抖动、落后缓存、Standby 追赶、迁移源死亡 | 分别识别状态；不能仅用 HTTP `/health` 的 200 作为恢复验收 |

## 7 已知限制和需求缺口

| 编号 | 固定版本中的事实 | 对需求的影响 |
| --- | --- | --- |
| L01 | CVM serving 分支使用 `view_version=0`，Writer 的 producer view 比较仅条件启用 | rank CAS 不能作为日志发布 fencing 已闭合的证明；源码也明确标注生产就绪限制 [S3] |
| L02 | PutEnd 不等待持久化，入队失败也可能成功 | 不能承诺客户端 ACK 的更新故障后一定恢复 [S4] |
| L03 | 分区来源流不做现成 batch snapshot/compaction | `enable_oplog_snapshot` 不等于 CVM 分区具有短尾恢复能力，恢复成本可能随历史增长 [S5] |
| L04 | reshard 源中途死亡时，driver 可把已安装状态标为 Ready，缺口由客户端重建 | 健康迁移流程存在，异常路径不能宣称对象完整恢复 [S6] |
| L05 | 环领养对部分不可恢复错误采用冷重建收尾；staging 源 id 仅在进程内保存 | 领养者在 staging 窗口重启可需要人工处理，不能宣称全流程持久化断点恢复 [S7] |
| L06 | 缓存刷新失败保留旧视图，部分缺记录/错误走旧环回退 | 控制面可用性与旧写隔离之间存在边界，告警不等于阻断 [S8] |
| L07 | 客户端迁移重试判断为 `!attempt || attempt.error() != SLOT_MIGRATING` | 错误结果会提前返回；成功结果会访问 error 分支。三次退避的意图不能作为已正确实现的行为 [S9] |
| L08 | aligned VSegment 回放跳过 `VSEGMENT_RESERVE/RELEASE`，恢复主要依赖对象引用和状态快照 | 未完成 reservation 不能直接宣称可以完整恢复和继续写入 [S10] |
| L09 | 迁入对象没有统一重记到目标来源流的完整持久化基线协议 | 多次迁移后二次故障，需要单独审计来源历史覆盖，不能只读取最后 owner 的增量 [S11] |

上述缺口属于现状边界，不在本次说明书交付中修改业务代码。
如果需要按生产标准验收，应先为 L01、L04、L05、L06 建立一致的失效写入与恢复策略，
并修正 L07 后对真实成功、持续迁移和其他错误分别验证。

## 8 需求追踪与测试依据

| 需求 | 架构职责 | 功能章节 | 已有代码测试或建议验收 |
| --- | --- | --- | --- |
| R01、R04–R08 | CvmController、Supervisor | F01–F04、F12 | 成员 lease、单节点 bootstrap、补位、并发 CAS、互备开关的集成场景 |
| R02、R03、R10 | slot_hash、PartitionRouter | F05 | `slot_hash_test.cpp` 的哈希确定性、rank 边界和注册排序测试；新旧模型分别验证 |
| R11、R17 | MasterService 位图、VSegmentService | F06、F10 | `GainedSlotsWaitForMetadataAndRemainPendingOnRetry`、`LostOwnerCannotRecreateUnrecoveredVSegmentQuota` |
| R12、R13 | MasterService、OrderedOpLogWriter | F07 | `PutEndVisibleBeforeBatchRecordDurable`，并增加入队失败/故障窗口场景 |
| R14 | MasterClient、InterMasterRpcClient | F08 | 路由分组、错路转发、结果顺序、L07 的成功与错误分支验证 |
| R15 | OpLogBatchStorage、reader/applier | F13 | `WriteBatchAndAdvancePrefixCommitsAtomically` 及 producer view 测试；测试存在不说明 CVM 已启用该比较 |
| R16 | SegmentDescriptor、MountEntry | F09 | 多 Master 挂载/卸载、lease 过期和描述保留场景 |
| R18 | SlotMigrator、reshard driver | F11 | `SlotExportRetainsVSegmentStateUntilImportAck`；增加迁移后目标立即故障 |
| R19 | HotStandbyService、恢复入口 | F12、F13 | `MaterializeReplayedStateIsAdditiveAndIdempotent`；独立验证每条冷重建例外 |
| R20 | Supervisor 退出编排 | F15 | 降级发生在启动期间、Writer 终止、并行线程退出的集成场景 |

已有测试的覆盖范围应按实际输入理解：例如 `partition_router_test.cpp` 的
`LoadSlotOwners` 兼容路径测试，不足以证明显式 RingSlot 的所有迁移语义。
这些验收条件尚不包含固定吞吐、p99、恢复秒数等承诺，数值目标需由业务规模和部署拓扑确定。

## 9 源码依据

[S1]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L1015
[S2]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/include/partition/partition_router.h#L43
[S3]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L992
[S4]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L10449
[S5]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/hot_standby_service.cpp#L214
[S6]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L3596
[S7]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/ha/leadership/master_service_supervisor.cpp#L860
[S8]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/cvm/cvm_controller.cpp#L542
[S9]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_client.cpp#L930
[S10]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/vsegment/vsegment_ha.cpp#L335
[S11]: https://github.com/yyyuanhao426-hash/Mooncake/blob/c577344da08aee9ac2c02aa83a6151b57df0b61c/mooncake-store/src/master_service.cpp#L3701

核心文件索引：

- `mooncake-store/include/cvm/cvm_types.h`：成员、RingMeta、RingSlotAssign 和 ReshardIntent。
- `mooncake-store/include/cvm/slot_hash.h`：tenant/key 哈希、slot/rank 映射及新旧 owner 解析。
- `mooncake-store/src/cvm/cvm_controller.cpp`：bootstrap、角色、配对、接管、watch 和缓存。
- `mooncake-store/src/cvm/etcd_view_store.cpp`：控制记录、lease 关联及 CAS。
- `mooncake-store/src/master_service.cpp`：就绪、读写、迁移、资源视图和恢复。
- `mooncake-store/src/ha/leadership/master_service_supervisor.cpp`：进程服务与主备运行时编排。
- `mooncake-store/tests/slot_hash_test.cpp`、`partition_router_test.cpp`、`ha/master_service_ha_test.cpp`：相关测试。
