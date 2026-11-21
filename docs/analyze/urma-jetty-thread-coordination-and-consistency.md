# URMA Jetty 线程协作、状态流转与一致性保护

## 1. 说明范围与代码基线

- 分析日期：2026-11-18。
- 源码基线：`eacc985721d483b861b42aa6cbba840088c209f9`。
- 范围：`UrmaPollJfc`、URMA AE 线程、发送 Jetty 补充线程、`RetireJfs` 清理线程池，以及关闭调用线程。
- 为说明上下游关系，同时涉及业务提交线程、Worker Batch Get 的 TBB 子任务、`UrmaSendLaneLease`、`UrmaEvent` 和连接侧并发配额。
- 本文记录当前实现，不代表远端分支后续版本，也不把源码中的同步机制等同于已经完成压力测试或形式化验证。

核心关系是：业务线程持有 lane 并提交 WR，Poll 线程接收 WR 完成并结算，AE 线程启动资源异常处理，清理线程池负责 provider 控制操作，补充线程恢复发送池容量，关闭线程负责停止准入和回收依赖。

需要始终区分以下四个事实：

1. 业务请求结束，不代表所有 provider WR 已完成。
2. lane 归还池，不代表物理 Jetty 被删除。
3. 物理 Jetty 退休后不再重新开放，而是删除旧对象并创建替代对象。
4. Jetty 故障处理、连接熔断、Worker 端口事实隔离是不同机制，不能互相代替。

## 2. 源码导航

以下为基线版本的定位锚点；后续版本以函数名检索为准。

| 文件 | 主要内容与入口 |
| --- | --- |
| `src/datasystem/common/rdma/urma_manager.cpp:321` | `UrmaManager::Init()`，创建 Poll/AE 线程 |
| `src/datasystem/common/rdma/urma_manager.cpp:1149` | `ServerEventHandleThreadMain()`，Poll 主循环 |
| `src/datasystem/common/rdma/urma_manager.cpp:2025` | `CheckCompletionRecordStatus()`，CQE 分流 |
| `src/datasystem/common/rdma/urma_manager.cpp:1204` | `CheckAndNotify()`，业务通知与迟到完成处理 |
| `src/datasystem/common/rdma/urma_manager.cpp:1937` | `AcquireSendLaneFromConnection()`，先取 peer 配额再借 Jetty |
| `src/datasystem/common/rdma/urma_manager.cpp:2482` | `PostJettyRw()`，通过 `PostPermit` 提交 |
| `src/datasystem/common/rdma/urma_async_event_handler.cpp:96` | `Run()`，AE epoll 循环 |
| `src/datasystem/common/rdma/urma_async_event_handler.cpp:169` | `HandleJettyErrAsyncEvent()`，异常退休入口 |
| `src/datasystem/common/rdma/urma_resource.cpp:1423` | 活动 lane 的注册、完成、取消、Seal 和退休 |
| `src/datasystem/common/rdma/urma_resource.cpp:1991` | `RetireJettyInternal()`，关闭门禁、摘池、登记退休 |
| `src/datasystem/common/rdma/urma_resource.cpp:1244` | `RetireJettyToError()`，provider modify(ERROR) |
| `src/datasystem/common/rdma/urma_resource.cpp:1270` | `HandleFlushErrDone()`，flush 与删除资格 |
| `src/datasystem/common/rdma/urma_resource.cpp:1641` | `ScheduleDeleteJetty()`，异步删除 |
| `src/datasystem/common/rdma/urma_resource.cpp:1787` | `RefillLoop()`，后台补池 |
| `src/datasystem/common/rdma/urma_resource.cpp:1071` | `Clear()`，资源回收与保守保留 |
| `src/datasystem/common/rdma/urma_resource.cpp:2034` | `BeginShutdown()`、`WaitForPostPermitsDrained()` |
| `src/datasystem/common/rdma/urma_send_lane.h:53` | lease 状态机、WR 计数及一次性结算 |
| `src/datasystem/common/rdma/urma_send_lane.h:283` | `SendJettyPool` 容器 |
| `src/datasystem/common/rdma/urma_resource.h:655` | `UrmaJetty` 生命周期和原子门禁 |
| `src/datasystem/common/rdma/rdma_util.h:61` | `EventWaiter`、`Event` 的等待/通知原语 |
| `src/datasystem/common/util/thread_pool.h:70` | `Submit()`、`Execute()` 的入队语义 |
| `src/datasystem/common/util/thread_pool.cpp:253` | 线程池析构、关闭、Join |

## 3. 200 个 Jetty 的含义与资源所有权

### 3.1 默认配置

`src/datasystem/common/flags/common_flag_define.cpp:66` 定义：

| 配置 | 默认值 | 含义 |
| --- | ---: | --- |
| `urma_send_jetty_lane_pool_size` | 200 | 进程级可复用发送 Jetty 池的目标成员数 |
| `urma_send_lane_count_per_peer` | 8 | 一个 peer 的正常阶段并发 lane 上限，构造连接时取与总池大小的较小值 |
| `urma_send_jetty_lane_refill_extra_size` | 200 | 补池计算时，允许退休/保留发送 Jetty 占用的额外预算 |
| `urma_poll_size` | 8 | 每次向 provider 获取的完成记录数量参数 |
| `urma_event_mode` | false | 默认使用 Poll；开启时走 JFCE 等待及 JFC ACK/rearm 路径 |

200 是 Jetty 数，不是线程数，也不是每个远端各自有 200 个 Jetty。发送 Jetty 的 JFS 深度为 256；队列深度、lane 数、peer 并发额度是不同维度。

### 3.2 所有权关系

```mermaid
flowchart TD
    M["UrmaManager"] -->|unique_ptr| R["UrmaResource"]
    M -->|TBB map 中的 shared_ptr| E["UrmaEvent"]
    R -->|池成员 shared_ptr| J["UrmaJetty"]
    R -->|活动映射 shared_ptr| L["UrmaSendLaneLease"]
    L -->|shared_ptr| J
    L -->|shared_ptr| C["UrmaConnection"]
    E -.->|weak_ptr| L
    R -->|退休/隔离映射 shared_ptr| J
    R -.->|registry 中的 weak_ptr| J
    J -.->|weak_ptr 加 connectionMutex_| C
    J -->|shared_ptr| F["UrmaJfr"]
```

- `UrmaManager` 是进程级单例，拥有 `UrmaResource` 和 AE handler。
- 活动映射 `activeSendLanes_` 保持传输 lease 存活。业务 Event 只弱引用 lease；业务超时删除 Event 不应单独决定传输资源生命周期。
- 池、活动 lease、post permit、退休记录和异步任务可能同时持有 Jetty 强引用，但各自负责不同阶段。
- `jettyRegistry_` 用弱引用按 provider Jetty ID 定位对象，不承担主要保活职责。
- `pendingDeleteJettys_` 与 `quarantinedJettys_` 负责退休期间和控制操作失败后的保活。
- `PostPermit` 持有 Jetty 强引用，使 provider 同步 post 调用期间 wrapper 和句柄不会因引用释放而消失。
- AE handler 保存的 `UrmaResource*`、Jetty 保存的 `resource_` 是非拥有指针，要求资源拥有者覆盖后台线程及 permit 使用期。

来源：`urma_manager.cpp:190`、`urma_resource.h:655`、`urma_resource.h:1304`、`urma_send_lane.h:53`、`urma_resource.h:480`。

### 3.3 三层状态不能混用

| 层次 | 状态如何表达 | 代表什么 |
| --- | --- | --- |
| 池 | `jettys_` 成员与 `idleQueue_` 下标队列 | 是否能被新的逻辑传输借出 |
| 逻辑传输 lease | `sealed_`、`pendingWrs_`、`retireRequested_`、`laneSettled_` 等 | 本次生产是否结束、还有多少 WR、应归还还是退休 |
| 物理 Jetty | `lifecycle_` 与 `postGate_` | 是否准许 provider post，是否满足 modify/delete 条件 |

正常借出和归还不会把物理 Jetty 从 `ACTIVE` 改成某个 `BUSY` 状态。池中的占用由“成员仍在、空闲队列中没有其下标”表达。

## 4. 线程及总体协作关系

| 线程/执行上下文 | 数量 | 直接职责 | 不承担的工作 |
| --- | ---: | --- | --- |
| 初始化调用线程 | 由调用入口决定 | 建 context/JFC/JFCE、清理线程池、预填发送池、启动后台线程 | 不作为常驻逐 Jetty 管理线程 |
| 业务提交/等待线程 | 多个 | 取 peer 配额、借 Jetty、注册 lease、创建 Event、AddWr/post、Seal、超时处理 | 不在普通借用失败时临时扩池 |
| Worker Batch Get TBB 子任务 | 配置决定 | 在一个 RPC 共享 lease 下并发创建/提交 WR | 不各自提前 Seal 整个 RPC lease |
| `UrmaPollJfc` | 1 | 获取 CQE、结算 WR、分类业务结果、处理 flush、通知等待者 | 不直接执行 provider delete |
| `serverAsyncEventThread_` | 1 | 等待 context 异步事件、分发 JETTY/JFC 错误、ACK | 不直接完成业务 Event、不执行同步 provider modify/delete |
| `refillThread_` | 1 | 计算缺口/预算、创建替代 Jetty、发布空闲成员 | 不修复并重新开放旧退休 Jetty |
| `RetireJfs` 线程池 | 懒创建 0～4 个 worker | 执行 modify(ERROR) 与 flush 后的 delete | 不代替 Poll 等待并消费 flush 记录 |
| 关闭调用线程 | 由关闭入口决定 | 停止准入、等待同步 post 退出、Join、清理或保留依赖 | 不把未收敛句柄强行删除 |

`UrmaPollJfc` 显式设置了 OS 线程名称。AE 和 refill 使用 `std::thread`，当前创建代码没有显式设置 OS 线程名；`UrmaRefill` 是 refill 的 Trace 组件名。不要要求进程线程列表必然显示同名 AE/refill 线程。

`UrmaPerf` 另做性能采集，默认关闭时入口直接返回，不参与此处的池借还和退休状态维护。

```mermaid
flowchart LR
    B["业务线程 / TBB 子任务"] -->|提交 WR| P["URMA provider"]
    P -->|普通 CQE / flush| Q["UrmaPollJfc"]
    Q -->|完成通知| B
    P -->|async_fd| A["AE 线程"]
    A -->|JETTY_ERR| R["UrmaResource 退休入口"]
    Q -->|重建策略要求退休| R
    B -->|请求退休 / orphan 达阈值| R
    R -->|发送池缺口| F["refill 线程"]
    R -->|post 排空后提交| T["RetireJfs"]
    T -->|modify ERROR| P
    Q -->|flush 后提交 delete| T
    F -->|创建替代 Jetty| P
```

## 5. 启动顺序与正常业务路径

### 5.1 启动顺序

`UrmaResource::Init()`：

1. 清理旧资源，设置 `shuttingDown_=false`。
2. 创建 context、JFCE 和 JFC。
3. 创建 `ThreadPool(0, 4, "RetireJfs")`；此时没有必须常驻的清理 worker。
4. 为活动 lane 映射预留容量。
5. `PreFillSendJettyPool()` 在池锁外逐个创建目标数量的发送 Jetty，再持池锁加入空闲队列；失败时本次初始化失败。
6. 设置 refill 标志并启动 `refillThread_`。

`UrmaManager::Init()` 在资源初始化完成后启动 `UrmaPollJfc`，绑定 AE 的资源指针并启动 AE 线程。

来源：`urma_resource.cpp:955`、`urma_resource.cpp:1756`、`urma_manager.cpp:384`。

### 5.2 借用、生产和 Seal

```mermaid
sequenceDiagram
    participant B as 业务生产者
    participant C as UrmaConnection
    participant R as UrmaResource
    participant P as URMA provider
    participant Q as UrmaPollJfc
    B->>C: AcquireInflightSlot(剩余 API deadline)
    B->>R: AcquireJetty()
    R-->>B: 空闲有效 Jetty
    B->>R: RegisterActiveSendLane(lease)
    loop 本次逻辑传输的 WR
        B->>B: 创建 Event；lease.AddWr()
        B->>P: 取得 PostPermit 后 post
        P-->>Q: CQE（可早于 post 调用返回）
        Q->>R: CompleteActiveSendLane(local_id, request_id, status)
    end
    B->>R: SealActiveSendLane()
    Note over B,R: Seal 和最后一个 CQE 任意一方可先发生
    R->>R: sealed 且 pendingWrs=0；CAS 领取唯一结算动作
    R->>R: ReleaseJetty 或 RetireJetty
    R->>C: 完成反馈并归还 peer 配额
    Q-->>B: 通过 Event 通知业务结果
```

此图表达依赖条件，不保证所有请求都严格按图中时序执行；尤其 lane 归还与业务通知是两个阶段。

- 先获得连接侧配额，再借全局 Jetty；普通连接默认最多占 8 条 lane。
- peer 配额已满时使用 bthread 条件变量，等待不超过剩余 API deadline；全局池无空闲 Jetty 则直接返回 `K_URMA_TRY_AGAIN`。
- 发送池按 FIFO 出队/入队。池本身不含内部锁，外层 `jettyPoolMutex_` 负责同步。
- `AddWr()` 必须在 post 前执行，避免 provider 完成快于 post 返回而计数尚未建立。
- 未被 provider 接收的 WR 用 `CancelWr()` 结算；gather 链依据 `bad_wr` 区分已接收前缀和未接收后缀。
- `Seal()` 表示不会再生产新 WR；只有 Seal 且计数为零，才允许普通结算。
- CQE 先到、计数先变零时，未 Seal 不归还；Seal 先到、有剩余 WR 时，等待最后一条完成。
- `laneSettled_` 的 CAS 只允许一个调用者得到 `RELEASE` 或 `RETIRE`，其余得到 `NONE`。

Worker Batch Get 在整个 RPC 开始时只借一次 lane，TBB 子任务共享它，全部生产子任务返回后才统一 Seal。允许同一 Jetty 多个同步 post 同时持有 permit；当前门禁解决的是 post 与控制操作的互斥生命周期，同 Jetty 并发 post 的设备安全性仍依赖 provider 契约。

来源：`urma_manager.cpp:1937`、`urma_manager.cpp:2532`、`urma_manager.cpp:3373`、`urma_send_lane.h:79`、`worker_worker_oc_service_impl.cpp:1242`。

## 6. UrmaPollJfc：CQE 处理与业务完成

### 6.1 主循环

`ServerEventHandleThreadMain()` 每轮创建成功集合、失败映射，调用 `PollJfcWait()`，合并到 `finishedRequests_`/`failedRequests_`，最后执行 `CheckAndNotify()`。

- 默认直接 `urma_poll_jfc()`；没有记录时请求 `nanosleep(1us)`。实际唤醒延迟取决于 OS 调度，不是严格的 1 微秒周期。
- Event mode 使用 JFCE 等待，获取记录后对 JFC ACK/rearm，仍由同一个 Poll 线程分类。
- `finishedRequests_`、`failedRequests_` 只由 Poll 线程访问，所以不另加互斥锁；这个单写者假设不能被新增后台调用随意破坏。

来源：`urma_manager.cpp:1149`、`urma_manager.cpp:2123`。

### 6.2 分类顺序

`CheckCompletionRecordStatus()` 对一条完成记录按以下顺序处理：

1. 若是 `URMA_CR_WR_FLUSH_ERR_DONE`，只使用 `local_id` 找待删除 Jetty，执行 `HandleFlushErrDone()`，随后 `continue`。
2. 普通完成记录把端口诊断信息写入对应 Event（如果 Event 仍存在）。
3. 用 `local_id` 和 request ID 先结算传输所有权：普通结果调用 `CompleteActiveSendLane()`；需要重建的错误调用退休路径。
4. 再处理 Pipeline hook 和业务成功/失败分类。
5. `CheckAndNotify()` 设置业务失败状态、执行 `NotifyAllAndGetDisposition()`，通知等待者或消费迟到完成。

flush 的 `user_ctx` 不是有效业务 request ID，不能用来查业务 Event，也不能让 Pipeline hook 先消费它。

普通 Event 已被删除时，仍可根据 Jetty ID、活动 lease 和 request ID floor 结算 lane。Event 的缺失不等同于物理资源已清理。

### 6.3 错误不一律要求退休

`GetUrmaErrorHandlePolicy()` 当前只对状态 9 存在条件化重建策略：

| 记录 | 当前行为 |
| --- | --- |
| CQE 成功 | 结算 WR；满足 Seal/计数条件后归池 |
| CQE4 | 默认错误策略；记失败并结算 WR，不因此直接重建 Jetty |
| CQE9，定义 `BONDP_USER_CTL_SET_CTX_CFG` | 默认错误策略 |
| CQE9，未定义该宏 | `RECREATE_JETTY`，启动物理退休 |
| `FLUSH_ERR_DONE` | 推动退休对象删除资格，与普通业务结果分开 |

失败 WR 可以使业务返回错误，但 lease 仍选择 `RELEASE`。`failedWr_` 会影响成功反馈，不自动等同于 `retireRequested_`。

来源：`urma_manager.cpp:147`、`urma_manager.cpp:2025`、`urma_resource.cpp:1472`。

### 6.4 Event 生命周期和通知

`UrmaEvent` 用 `eventMutex_` 和 bthread 条件变量协调等待线程与 Poll pthread：

| Event 状态 | 后续完成处理 |
| --- | --- |
| `WAITING` | 设置 ready，转 `COMPLETED`，通知等待者 |
| `TIMED_OUT_RETAINED` | 转 `COMPLETED`，由迟到完成路径消费，不恢复旧业务等待者 |
| `TIMED_OUT_DISCARD` | 转 `COMPLETED`，丢弃完成对应的业务通知 |
| `COMPLETED` | 返回 `ALREADY_COMPLETED`，不重复完成 |

只有符合条件的 WRITE（有仍存活的 late-completion observer 且完成注册）才保留超时 Event。当前保留索引上限为 1024，TTL 为 5000 ms；淘汰和过期会从 Event map 删除。其他超时 Event 按原路径删除。

`NotifyAllAndGetDisposition()` 在 Event 锁内选定唯一结果并更新状态，锁外调用 `EventWaiter::Notify()` 和条件变量通知。`EventWaiter` 用自己的 bthread mutex/CV 保护完成队列，避免持 Event 锁执行队列通知。

失败状态和诊断元数据的部分 setter 本身不是原子操作或独立加锁 getter。它们依赖既有的生产/完成顺序及通知发布；不能从“Event 有一个锁”推导所有字段支持任意跨线程并发访问。

来源：`urma_resource.h:312`、`urma_resource.h:340`、`urma_manager.cpp:1271`、`urma_manager.h:1015`、`rdma_util.h:61`。

## 7. AE：资源异常入口

### 7.1 上游与循环

AE 读取 `context->async_fd`，注册 epoll，在一个原生线程中串行处理事件：

```text
epoll_wait(timeout=100ms)
  → get_async_event(context)
  → 为事件设置 TraceId
  → HandleUrmaAsyncEvent(event)
  → ack_async_event(event)
```

100 ms 是无事件时的等待/退出检查周期，不是固定故障处理延迟，也不是遍历 200 个 Jetty 的扫描间隔。成功获取的事件在处理返回后 ACK；handler 返回错误也会走主循环的 ACK。获取失败时记录日志并继续下一轮。

### 7.2 JETTY_ERR 分支

1. 从事件中的本地 raw Jetty 取 `jetty_id.id`。
2. 尝试 `RetireActiveSendLane()`，终结活动 lease、移除活动映射。
3. 活动 lease 命中时，记录连接的 peer-attributed retire，并在应用退休动作时释放 peer inflight 配额。
4. 没有活动 lease 时，再从 registry 查 Jetty，调用 `RetireJetty()`；覆盖空闲发送 Jetty 和接收 Jetty。
5. 已经找不到对象时按可能已清理处理，不按裸 ID 创建替代对象。

AE 不调用 `Event::SetFailed()`/`NotifyAll()`。业务请求的最终返回仍由 CQE 或等待超时决定。AE 已摘除 Jetty 与业务尚未返回可以同时成立。

### 7.3 当前边界

- `JETTY_ERR` 触发单 Jetty 退休，不是收到后重建整个 200 成员池。
- 接收 Jetty 退休清除共享接收引用，不进入发送池补充路径；后续接收对象的创建/交换由原有接收与握手路径完成。
- `JFC_ERR` 当前只记日志，无 JFC 重建或批量 Jetty 恢复动作。
- 其他事件只记录未处理日志。
- AE 不直接发端口健康 Query，也不直接设置 Worker 端口隔离状态。活动 lane 退休可影响连接熔断，但不能据此解释为节点事实隔离。
- `Start()` 创建线程但不收集 `Run()` 返回的 `Status`；当前没有 AE 主循环退出后的自动重启机制。

来源：`urma_async_event_handler.cpp:46`、`:96`、`:156`、`:169`、`:201`。

## 8. 退休控制：原子 postGate 与物理状态机

### 8.1 两类“未完成”计数

| 计数 | 含义 | 归零用于什么 |
| --- | --- | --- |
| lease `pendingWrs_` | 本逻辑传输尚未结算的 provider WR 数 | 普通归还/请求退休的结算条件 |
| Jetty `postGate_` 的 active posts | 正在执行同步 provider post、尚未释放 permit 的调用数 | 准许异步 modify(ERROR)，避免与同步 post 重叠 |
| Jetty `orphanWrs_` | 超时强制归池后遗留的旧代 WR 数 | 迟到完成结算和压力淘汰 |
| connection `PeerState::inflight` | 同 peer 已占用的 lane 数 | peer 并发限额与等待唤醒 |
| `activeSendJettyCount_` | 已借出的有效池成员的辅助计数 | 统计用途，不代替 provider 同步屏障 |

`ActivePostCalls()==0` 不代表所有硬件 WR 完成。它只表示同步 post 函数已经退出；之后由 provider ERROR/flush 契约推动旧 WR 的安全清退。

### 8.2 单个 64 位门禁字

`postGate_` 的布局：

```text
bit 63     closing：禁止新 post permit
bit 62     retire armed：摘池及待删除记录已发布
bit 61     finalizer scheduled：唯一 finalizer 已领取
bit 60..0  active posts：当前同步 provider post 调用数
```

同一个原子字把“取得准入”与“关闭准入”放在一个 CAS 竞争点：

- `TryAcquirePostPermit()`：只在 closing 未设置时 CAS 加一，并保活 Jetty。
- `BeginRetire()`：CAS 设置 closing，发布 `QUIESCING`；只有一个退休者成功。
- `ArmRetireFinalizer()`：待摘池和退休记录发布之后设置 armed。
- `TryScheduleFinalizer()`：要求 closing、armed、active posts 为零且尚未 scheduled，CAS 领取唯一 finalizer。
- 最后一个 permit 释放者也尝试领取 finalizer，覆盖“退休时仍有 post”的情形。

这避免了“先检查 valid，随后另行计数”造成的准入与关闭之间的检查/使用竞态。`IsValid()` 是辅助检查，实际 provider post 必须持 `PostPermit`。

原子 CAS 的 acquire/release 语义用于生命周期交接；统计计数中存在 relaxed 操作，不承担同样的安全发布责任。

来源：`urma_resource.h:655`、`urma_resource.cpp:466`、`urma_manager.cpp:2482`。

### 8.3 退休入口的顺序

`RetireJettyInternal()`：

1. `BeginRetire()` 原子关闭新 post；重复调用直接返回。
2. 对发送 Jetty，持 `activeSendLaneMutex_` 终结并移除仍匹配该对象的 lease。
3. 持 `jettyPoolMutex_` 摘除发送池成员；接收 Jetty 则持 `sharedRecvJettyMutex_` 清除共享引用。
4. 持 `pendingDeleteMutex_` 安装 `PendingDeleteJetty{shared_ptr, traceId}`。
5. 对未关闭的发送资源通知 refill。
6. Arm finalizer；若同步 post 已排空，就提交 `RetireJfs` 任务，否则最后一个 permit 释放者提交。

各容器锁在独立作用域使用，不是一次同时修改所有容器的全局事务。关键顺序是“关闭准入 → 摘池/记录发布 → armed → modify”。

来源：`urma_resource.cpp:1991`。

### 8.4 物理状态转换

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: 创建成功
    ACTIVE --> QUIESCING: BeginRetire / closing CAS
    QUIESCING --> MODIFYING: armed 且同步 post 排空，finalizer 开始
    MODIFYING --> WAIT_FLUSH: modify ERROR 成功
    WAIT_FLUSH --> DELETE_READY: 观察到 FLUSH_ERR_DONE
    DELETE_READY --> DELETING: BeginDelete CAS
    DELETING --> DESTROYED: provider delete 成功
    QUIESCING --> QUARANTINED: finalizer 无法调度
    MODIFYING --> QUARANTINED: modify 失败
    DELETING --> QUARANTINED: delete 失败或清理线程池不可用
```

没有退休对象返回 `ACTIVE` 的转移。替代 Jetty 是新的对象和生命周期。

`ScheduleDeleteJetty()` 先尝试 `BeginDelete()`，再检查清理线程池是否可用；若不可用，代码从已领取的 `DELETING` 进入 `QUARANTINED`。

上述调度失败转移指代码显式检查和处理的返回码分支。`Execute()`/`Submit()` 还可能在分配、入队或创建线程时抛出异常，这些调用点没有统一的局部异常捕获；不能据此声称任意任务提交异常都会进入同一条 quarantine 恢复分支。

来源：`urma_resource.h:678`、`urma_resource.cpp:534`、`:1641`。

## 9. RetireJfs 与 Poll 的 modify/flush/delete 协作

```mermaid
sequenceDiagram
    participant A as AE 或 CQE 退休发起者
    participant R as UrmaResource / Jetty gate
    participant T as RetireJfs
    participant P as Provider
    participant Q as UrmaPollJfc
    A->>R: RetireJetty
    R->>R: 关闭准入、摘池、发布 pending record
    R->>R: 等最后一个同步 post 退出后领取 finalizer
    R->>T: Execute(RetireJettyToError)
    T->>R: QUIESCING → MODIFYING
    T->>P: modify jetty ERROR
    P-->>Q: FLUSH_ERR_DONE（可能早于 modify 返回）
    Q->>R: HandleFlushErrDone(local_id)
    R->>R: flushSeen=true；尝试取得 DELETE_READY
    P-->>T: modify 返回
    T->>R: CompleteModify；检查提前到达的 flushSeen
    Note over T,Q: 两条路径中只有满足状态条件的一方推进删除资格
    R->>T: Submit(delete 任务)，BeginDelete 只成功一次
    T->>P: delete jetty
    T->>R: 成功后清除 registry 和 pending record
```

### 9.1 flush 为什么不能丢

Poll 可在 modify 调用返回前看到 flush。`ObserveFlushErrDone()` 先发布 `flushSeen_=true`，再尝试 `WAIT_FLUSH → DELETE_READY`；当时不处于 WAIT_FLUSH 也保留该事实。

modify 返回成功后，`CompleteModify()` 先进入 WAIT_FLUSH，再检查 `flushSeen_`。因此实现显式覆盖“先 flush”和“后 flush”两种顺序，而不是只允许固定到达次序。

### 9.2 删除资格与对象身份

- `BeginDelete()` 用 CAS 领取一次删除资格，避免多个控制路径重复删除。
- 待删除记录强引用 Jetty，任务也按值捕获 Jetty 强引用与 TraceId。
- `DeleteAfterFlush()` 要求状态为 DELETING 且同步 post 数为零；成功后清空 `raw_` 并发布 DESTROYED。
- `UnregisterJetty(id, expected)` 检查预期 wrapper，避免旧对象移除同 ID 的其他登记。
- 已隔离但未安全删除的对象保留 registry 身份。`RegisterJetty()` 拒绝同一 ID 对应另一个仍存活的 wrapper，避免无代际字段的 flush 身份混淆。
- 没有对应 pending record 的 flush 只被忽略，不凭裸 ID 删除对象。

### 9.3 线程池本身

`Execute()`/`Submit()` 将任务放入队列，再通知 worker；任务在队列锁外执行。`RetireJfs` 最小线程数为零，最大为四，按任务量惰性创建，空闲 worker 可退出。

“最多四个 worker”限制的是同时执行数，不等同于任务队列容量为四。当前这两种提交接口没有以四为队列长度拒绝后续任务的逻辑。

来源：`urma_resource.cpp:1219`、`:1270`、`:1641`、`:1696`，`thread_pool.h:70`，`thread_pool.cpp:65`。

## 10. refill：恢复可用容量而不是复活旧对象

### 10.1 唤醒与计算

`MaybeTriggerRefill()` 在 `refillMutex_` 下设置 `refillNeeded_`，随后通知 CV。循环等待条件是 stop 或 needed，正常情况下也每 50 ms 醒来检查一次。

创建失败后使用独立的 50 ms 失败等待，期间普通 refill 通知不绕过该退避；关闭信号可以中断等待。

补充计算的策略口径为：

```text
target       = urma_send_jetty_lane_pool_size
liveLimit    = target + urma_send_jetty_lane_refill_extra_size
retained     = pendingDelete 中 SEND 数量 + quarantined 中 SEND 数量
liveObserved = poolSize + retained

若 poolSize < target 且 liveObserved < liveLimit：
    deficit = min(target - poolSize, liveLimit - liveObserved)
否则：
    deficit = 0
```

默认 target=200、liveLimit=400 是该算法的预算口径，不代表整个 URMA context 只有这些资源。接收 Jetty、导入目标和其他 provider 对象不在该发送预算统计内。

池统计和退休/隔离统计分别在不同互斥锁下读取，不是一个同时冻结所有状态的全局快照。应将它理解为当前代码的补充策略，而不是从这几行计算单独推出任意并发瞬间的严格句柄上界证明。

### 10.2 创建与发布

- 在池锁外调用 `CreateSendJettyForRefill()`，避免持发送池锁执行 provider 创建。
- 新对象注册 registry 时检查 `shuttingDown_`。
- 加入池前再检查 `shuttingDown_`；只在短池锁作用域内发布新成员。
- 部分创建成功、随后失败时，已创建的部分仍可发布；后续失败等待后重试。
- 池全部占用但成员数已到目标时，不会因 idleCount=0 无限扩容，业务收到资源背压。
- 旧对象在 WAIT_FLUSH/QUARANTINED 时仍占预算，可能使池无法补足目标数量，表现为容量降级而非强行释放不安全句柄。

来源：`urma_resource.cpp:1756`、`:1787`、`:1819`、`:1838`、`:1883`。

## 11. 超时、orphan 与迟到 CQE

### 11.1 超时与 Seal 的双向配合

普通等待超时调用 `ScheduleTimedOutSendLane()` 记录首个超时上下文，随后尝试强制归还。

- 超时先到、尚未 Seal：先记录，Seal 路径再次尝试。
- Seal 先到、仍有未完成 WR：超时路径在观察到 Seal 后同步尝试。
- 已请求退休或当前映射已不是同一个 lease：不强制归还。
- `BUILD_PIPLN_H2D` 构建整体禁用此强制归还；Pipeline lane 还禁用 request-generation 检查。

不需要新增一个逐 Jetty 的超时回收线程。

### 11.2 orphan 转移必须先于复用发布

强制归还在 `activeSendLaneMutex_` 下完成关键交接：

1. 核对活动映射仍指向同一个 lease。
2. 通过一次性结算 CAS 取得 RELEASE。
3. 将剩余 WR 数加到 `jetty->orphanWrs_`。
4. 移除旧活动 lease。
5. 锁外执行归池/释放 peer 配额，或者因 orphan 压力退休。

普通 CQE 完成也先取得活动映射锁。这样它不能在旧 lease 移除和 orphan 记账之间插入，造成 WR 既不属于活动 lease、又没有进入 orphan 的漏记。

当前阈值：orphan >16 告警；转移后数量 ≥32 时退休；发送 JFS 深度为 256。强制归池只恢复逻辑可借容量，不释放未完成 WR 已占的硬件发送队列额度。

### 11.3 新旧请求代际

新 lease 在创建时保存进程 request ID floor。完成记录低于当前 floor，或者没有活动 lease 时，按普通 stale 完成处理，尝试递减旧 orphan，不消耗新 lease 的 pending 数。

需要重建物理 Jetty 的致命 stale CQE 不能简单丢弃：它仍说明同一个物理对象不可继续使用，因此退休当前 Jetty，即使该 Jetty 已被新 lease 复用。

该代际区分依赖非回绕的有效 request ID 使用方式；不能将 Pipeline 的截断 ID 与普通路径等价处理。

来源：`urma_send_lane.h:132`、`:221`，`urma_resource.cpp:1288`、`:1318`、`:1472`，`urma_manager.cpp:2071`。

## 12. 共享数据结构、读写者与保护机制

| 结构/字段 | 所有者及主要读写者 | 保护方式 | 一致性职责 |
| --- | --- | --- | --- |
| `sendJettyPool_` | Resource；业务、Poll 结算、AE 退休、refill、关闭 | `jettyPoolMutex_` | 成员/空闲下标一起更新；FIFO 与去重；移除时修正 swap 下标 |
| `activeSendLanes_` | Resource；业务注册/Seal/超时、Poll 完成、AE 退休 | `activeSendLaneMutex_` | 一个 Jetty 的当前 lease、代际判定、orphan 交接 |
| `pendingDeleteJettys_` | Resource；退休者、Poll flush、RetireJfs、关闭 | `pendingDeleteMutex_` | 退休对象保活、ID 定位、保存 TraceId |
| `quarantinedJettys_` | Resource；控制失败路径、refill 统计、关闭 | 同上 | 保留无法安全删除的对象及预算 |
| `jettyRegistry_` | Resource；创建、AE/CQE 查找、删除、关闭 | `jettyRegistryMutex_` | ID→weak_ptr、禁止不同存活对象占用同 ID |
| `deleteJettyThread_` | Resource；控制任务提交者、关闭 | `deleteJettyThreadMutex_` 的共享/独占锁 | 提交期间池对象存活；关闭时独占替换/析构 |
| ThreadPool `taskQ_` | ThreadPool；任务提交者、RetireJfs worker | 线程池 `mtx_`/`proceedCV_` | 入队、出队、关闭标志；任务本体锁外运行 |
| `sharedRecvJetty_` | Resource；接收/握手、AE 退休、关闭 | `sharedRecvJettyMutex_` | 接收 Jetty 的惰性创建、失效摘除 |
| `sharedJettyJfr_` | Resource；发送 Jetty 创建、关闭 | `sharedJettyJfrMutex_` | context 级共享 JFR 的创建及持有 |
| `postGate_` | Jetty；所有 post 调用者、退休者、最后 permit 释放者 | 一个 `atomic<uint64_t>` CAS 字 | 准入关闭、同步调用计数、armed/scheduled 一致竞争点 |
| `lifecycle_`/`flushSeen_` | Jetty；退休者、RetireJfs、Poll | 原子状态及 CAS | 物理阶段转换、早到 flush 记忆、删除资格 |
| `orphanWrs_` | Jetty；强制归还者、Poll 迟到 CQE | 原子计数；交接依赖活动映射锁 | 旧 WR 记账及阈值判断 |
| `connection_` | Jetty；业务绑定、结算读取 | `connectionMutex_` | weak_ptr 的读写同步；不等价于连接生命周期所有权 |
| lease 的 WR/Seal/settled 标志 | lease；业务与 Poll/AE | 原子字段；资源映射操作另有活动锁 | WR 数、一次性结算、退休意图可见性 |
| lease `timeoutInfo_` | lease；超时调用者、Seal/强制归还者 | `timeoutMutex_`＋原子 timedOut | 只记录首个超时上下文，安全读取字符串等复合字段 |
| `tbbEventMap_` | Manager；业务创建/删除、Poll 查找 | TBB concurrent_hash_map accessor＋shared_ptr | request ID 定位、跨删除期间 Event 保活 |
| Event `ready_`/生命周期/等待者 | Event；等待线程与 Poll | `eventMutex_`＋bthread CV | 完成与超时唯一分支、发布结果与唤醒 |
| EventWaiter 完成队列 | EventWaiter；Poll 通知、业务 WaitAny | bthread mutex/CV | 完成入队与等待者消费 |
| `finishedRequests_`/`failedRequests_` | Manager；仅 Poll | 单线程所有权 | 不需要为 Poll 内部批次分类另加锁 |
| retained timeout map/deque | Manager；超时登记、Poll 消费/修剪、关闭 | `retainedTimeoutMutex_`；原子下次修剪时间 | 保留上限、TTL、避免重复迟到回调 |
| `PeerState` | 连接及同 incarnation 替代连接；业务与结算者 | bthread mutex/CV＋phase/generation 原子 | peer 配额、退休预算、半开探测和旧代反馈约束 |
| refill stop/needed | Resource；退休者、refill、关闭 | 原子标志＋`refillMutex_`/CV | 合并补充通知、失败退避、停止唤醒 |
| `shuttingDown_` | Resource；关闭写，借用/创建/发布读 | 原子；registry/pool 临界区二次检查 | 避免 shutdown 快照之后发布新的可用对象 |
| post drain | Resource；关闭等待、最后 permit 通知 | `postDrainMutex_`/CV＋registry 锁内谓词 | 等同步 post 调用全部退出 |

### 12.1 锁作用域和实际嵌套

当前代码主要通过“锁内选择/改变归属，锁外执行池动作或 provider 控制操作”缩小作用域：

- `CompleteActiveSendLane()`、`SealActiveSendLane()`、`RetireActiveSendLane()` 在活动锁内取得动作，退出后执行 `ApplyActiveSendLaneAction()`。
- `HandleFlushErrDone()` 在 pending 锁内复制强引用，锁外更新原子物理状态并调度删除。
- `ScheduleDeleteJetty()` 先在 pending 锁内复制 TraceId，释放后再取得清理池共享锁。
- Jetty 创建不持发送池锁；删除任务先执行 provider delete，再取得 registry/pending 容器锁更新索引。
- `BeginShutdown()` 在 registry 锁内收集强引用快照，释放 registry 锁后逐个退休，避免持 registry 锁穿过池和退休记录更新。

不能据此声称实现“完全无锁嵌套”。至少有以下需要保留的具体关系：

1. `WaitForPostPermitsDrained()` 的谓词在持 `postDrainMutex_` 时取得 `jettyRegistryMutex_`；反向路径不得在持 registry 锁时等待 post drain。
2. `UrmaEvent::MarkTimedOutLocked()` 在 Event 锁内调用保留登记函数，后者会取得 retained timeout 锁；修剪路径在 retained 锁外删除 Event，避免扩大持锁操作。
3. 清理任务提交期间持 `deleteJettyThreadMutex_` 共享锁，并进入 ThreadPool 入队锁；`Clear()` 持独占锁析构并 Join 清理池。
4. 共享 JFR 的首次创建位于其专用互斥锁内，不能笼统描述为所有 provider 调用都在所有锁外。

尤其“持清理池生命周期独占锁 Join”和“在途任务可能再提交 delete”是关闭时的交互边界。本文记录其现状，不将线程池析构会 Join 推导为全部重入/异常交错均已证明无死锁。

来源：`urma_resource.cpp:1071`、`:1219`、`:1270`、`:1442`、`:1641`、`:2034`，`urma_resource.h:391`，`urma_manager.cpp:1271`。

## 13. 关键竞态与实现中的保护点

| 交错场景 | 若缺少保护会怎样 | 当前实现的保护点 |
| --- | --- | --- |
| CQE 早于 post 返回 | 尚未建账或提前归池 | post 前 AddWr；未 Seal 不普通结算 |
| 最后 CQE 与 Seal 并发 | 双归还或漏归还 | 活动映射锁＋lease 结算 CAS；任一方观察齐条件后完成 |
| 超时早于/晚于 Seal | 未停止生产就复用或永久占用 | 双方都在发布自身状态后尝试强制归还 |
| 超时移除 lease 与迟到 CQE 并发 | orphan 漏记或错误扣新代 | 活动映射锁内先转 orphan 再移除；request ID floor |
| CQE/AE 同时退休同一 Jetty | 重复 modify/delete、重复摘池 | closing CAS、finalizer scheduled CAS、BeginDelete CAS |
| 退休时 provider post 尚未退出 | post/modify 或 post/delete 重叠 | 一个 postGate 字协调 closing 与 active posts；最后 permit 触发 finalizer |
| 最后 permit 在 armed 前已退出 | finalizer 无人提交 | Arm 时也检查 active posts 并尝试提交 |
| flush 早于 modify 返回 | 丢失唯一 flush，永久等待 | pending record 先发布；flushSeen 与 CompleteModify 配合 |
| flush 携带无效 user_ctx | 误完成业务或误入 Pipeline | 在 request hook 前按 local_id 独立处理并 continue |
| 旧致命 CQE 到达新 lease | 把物理故障简单丢弃 | stale fatal 分支仍退休物理 Jetty |
| 旧 wrapper 清理与 ID 重新登记 | 移除替代对象、错误删除 | registry 拒绝同时存活 ID；Unregister 检查 expected wrapper |
| refill 与关闭并发 | 快照后新对象仍加入服务 | shutdown 标志、registry 锁内和池发布前二次检查 |
| modify/delete 不收敛 | 析构误删不安全句柄 | quarantine 强引用；关闭时保留完整 provider 依赖 |

这些是源码中的保护意图及分支，不替代对所有组合交错的专项测试。运行时 provider 对 post、modify、flush、delete 的实际保证仍是必要外部前提。

## 14. 连接侧配额与熔断的配合

连接的 `PeerState` 保存 inflight、retired、phase、generation、retryAfter、backoff。正常 Acquire 等待 bthread CV；结算或退休释放 inflight 并通知一个等待者。

- 默认同 peer 并发额度为 8。
- peer-attributed retire 计数达到 8 后进入 OPEN；不是所有本地创建失败都计入该预算。
- 冷却初始 1 秒，失败时翻倍，上限 30 秒；这不是远端端口健康 Query 的 1～30 秒随机间隔。
- 冷却后需要替代连接进入 HALF_OPEN，仅允许一条 lane 探测。
- 完全成功的探测恢复 CLOSED 并重置预算；失败或超时重新 OPEN。
- 同 incarnation 替代连接共享预算和配额，generation 限制旧连接继续准入或用迟到结果关闭新代半开状态。

AE 命中活动 lease 时记录退休，并通过结算动作归还 peer slot。空闲 Jetty 的 registry 退休分支不等价于又完成一条活动传输。

来源：`urma_resource.cpp:782`、`:847`、`:861`、`:910`、`:929`，`urma_resource.h:1056`。

## 15. 关闭顺序、依赖释放与不能承诺的条件

### 15.1 Manager 停止阶段

`UrmaManager::Stop()`：

1. 停止端口健康 Monitor，清理其 admission 状态。
2. 在 Poll/AE 尚未统一停止前调用 `BeginShutdown()`。
3. `WaitForPostPermitsDrained()` 等待同步 provider post 调用数归零。
4. 设置 `serverStop_=true`。
5. Join perf、Poll，再调用 AE `Stop()` Join。
6. 清除保留超时 Event 索引。

AE 的 `Stop()` 只负责 Join；设置停止标志是 Manager 的责任。AE 对资源使用 raw pointer，所以不能先销毁 context 再 Join AE。

### 15.2 Resource 清理阶段

Manager 析构在 Stop 后清理连接和 Event 等对象，再调用 `UrmaResource::Clear()`：

1. 幂等 `BeginShutdown()` 和同步 post 排空检查。
2. 停止并 Join refill 线程。
3. 在清理池生命周期独占锁下 reset `deleteJettyThread_`。线程池配置为不可丢弃，析构走 ShutDown/Join。
4. 清理共享接收引用、registry、活动 lease、共享 JFR 引用。
5. 收集剩余 pending/quarantined Jetty。
6. 若没有未收敛对象，按正常顺序释放 JFC、JFCE、context。
7. 若仍有未收敛对象，保留 Jetty/JFR 及其 JFC/JFCE/context 依赖直到进程退出，并置 `providerCleanupDeferred_`；Manager 不执行通常的 URMA uninit/卸载。

```mermaid
sequenceDiagram
    participant S as 关闭调用者
    participant R as UrmaResource
    participant B as 在途 post 调用
    participant Q as Poll / AE
    participant F as refill
    participant T as RetireJfs
    S->>R: BeginShutdown()
    R->>F: stop=true；notify
    R->>R: registry 强引用快照；关闭/退休每个 Jetty
    S->>R: WaitForPostPermitsDrained()
    B->>R: 释放最后 permit；必要时提交 finalizer；通知 drain
    R-->>S: 同步 post 全部退出
    S->>Q: serverStop=true；Join
    S->>R: Clear()
    R->>F: Join
    R->>T: reset / ShutDown / Join
    R->>R: 清理索引，检查 pending/quarantined
    alt 全部可正常清理
        R->>R: 释放 JFC / JFCE / context
    else 仍有未收敛对象
        R->>R: 保留完整依赖直到进程退出
    end
```

### 15.3 关闭屏障的准确含义

- `WaitForPostPermitsDrained()` 等的是同步 post，不是所有业务请求返回，也不是所有 WR CQE/flush 全部消费。
- Manager 停止 Poll 时，可能仍有 WAIT_FLUSH/pending 对象；当前实现选择保留，不承诺 shutdown 必然删除所有 provider 对象。
- AE 的 100 ms epoll 等待不构成 Stop 的严格 100 ms 总耗时上限；获取/处理事件和其他 Join 都可能贡献耗时。
- 直接调用 `Resource::Clear()` 内含资源自身的准入/排空保护，但不能替代 Manager 对其 Poll/AE 外部线程的停止责任。
- 本次文档说明不声称关闭路径已完成高并发重入、provider 永不返回、线程创建/任务提交异常等压力验证。

来源：`urma_manager.cpp:233`、`:274`，`urma_resource.cpp:86`、`:1071`、`:2034`，`thread_pool.cpp:253`。

## 16. 日志定位与性能观察

### 16.1 关联键

| 关联键 | 用途 |
| --- | --- |
| `jettyId` / `local_id` | AE、池摘除、modify、flush、delete 的共同对象身份 |
| `urma_request_id` / CQE `user_ctx` | 单 WR 的 Event、等待超时和迟到完成 |
| `floor_urma_request_id` | 判断当前 lease 与旧代 CQE |
| target / remoteInstanceId | 区分远端及远端重启实例 |
| TraceId | 业务或异常链路；pending record 保存 trace 供异步控制任务恢复 |

AE 会为异常事件建立独立 Trace，refill 使用 `UrmaRefill` 组件 Trace。跨这些线程排查，不能只依赖同一业务 TraceId，应同时使用 Jetty ID 和 request ID。

### 16.2 典型日志及准确含义

| 日志 | 说明 |
| --- | --- |
| `[URMA_AE_JETTY_ERR]` | AE 已收到并开始定位对应异常 Jetty |
| `RetireJetty succeeded` | 退休入口返回成功，不等于已经完成 provider delete |
| `[URMA_SEND_LANE_POOL] Removed jetty` | 已从可复用池摘除 |
| `Try modify jetty id ... ERROR` | 清理 worker 即将执行 provider modify |
| `Retired jetty ... waiting for flush` | modify 路径已处理，仍需结合状态/flush 确认删除 |
| `Write flush error done for jetty id` | Poll 看到物理 flush 完成记录 |
| `Unregistered Jetty` | registry 身份已移除；需结合前后错误判断实际路径 |
| `Quarantined URMA Jetty` | 控制操作失败，资源保留且不再服务 |
| `[URMA_SEND_LANE_POOL] Refilled` | 替代 Jetty 已发布入池 |
| `[URMA_SEND_LANE_FORCE_RELEASE]` | 超时 lease 已结算；看 jettyAction 是 release 还是 retire |
| `[URMA_STALE_CQE_DROPPED]` | 普通旧代完成未消耗当前 lease；看 orphanTracked |
| `[URMA_STALE_FATAL_CQE]` | 旧代致命 CQE 仍要求物理退休 |
| `[URMA_AE_JFC_ERR] ... no recovery action` | 当前代码只记录 JFC 错误 |

可在日志根目录只读过滤：

```bash
grep -aRH -E 'URMA_AE|URMA_SEND_LANE_POOL|URMA_RECREATE_JETTY|flush error done|Quarantined URMA Jetty' . --include='*.log'
grep -aRH -E 'URMA_SEND_LANE_FORCE_RELEASE|URMA_SEND_JETTY_ORPHAN|URMA_STALE_.*CQE' . --include='*.log'
```

默认部分借还日志是 VLOG，部分故障日志限流；缺少某一条日志不必然等于该分支没执行。上述命令不读取压缩轮转文件。

### 16.3 热路径与观测边界

- 普通有效成员出队近似常数工作；`Release()` 线性搜索成员及空闲队列，`Remove()` 也会扫描/修正下标，不能把所有池操作写成 O(1)。
- Poll 对每个普通完成会竞争活动 lease 锁；共享 lease 的多个生产者还会更新 WR 原子计数。
- provider 创建在发送池锁外，modify/delete 在后台执行，但预算统计、容器更新和日志仍有锁与调度成本。
- 线程池最多四个 worker 不保证任务等待延迟有固定上界；refill 50 ms 也不保证设备创建在 50 ms 内完成。
- postGate 允许并发提交，但不提供对全部 provider 内部行为的性能保证。

这些是源码层面的成本位置，本次未测量吞吐、尾延迟或锁竞争。

## 17. 对应测试与本次验证范围

| 机制 | 已存在的测试入口 |
| --- | --- |
| Seal＋最后 WR 才归还 | `SendLaneLeaseTest.ReleaseWaitsForSealAndLastWr`、`CompletionBeforeSealDoesNotReleaseEarly` |
| 重复退休/结算 | `SendLaneLeaseTest.RetireWinsAndIsIdempotent`、`ForceReleaseRequiresSealAndCannotReleaseTwice` |
| 准入与退休竞争 | `UrmaJettyGateTest.AcquireFirstDefersFinalizerUntilLastPermitAndArm`、`CloseFirstRejectsAllNewPermits` |
| permit 先于 armed 退出 | `UrmaJettyGateTest.LastPermitReleasedBeforeArmIsFinalizedByArm` |
| 多线程 post 与唯一 finalizer | `ConcurrentPostsAreAdmittedWithoutSerialization`、`ConcurrentFaultSourcesCloseAndScheduleExactlyOnce` |
| 早到/晚到 flush | `UrmaJettyGateTest.EarlyAndLateFlushAreBothRetained` |
| modify 失败不重新开放 | `UrmaJettyGateTest.ModifyFailureStaysQuarantinedAndNeverReopens` |
| 超时复用与迟到 CQE | `UrmaSendJettyFaultTest.TimedOutLaneIsForceReleasedAndLateCqeDoesNotCompleteReplacementLane` |
| 超时先于 Seal | `UrmaSendJettyFaultTest.TimeoutBeforeSealForceReleasesImmediatelyWhenSealArrives` |
| orphan 阈值 | `OrphanWrWarningThresholdKeepsJettyReusable`、`OrphanWrThresholdRetiresJettyAndTriggersRefill` |
| AE 触发退休与补池 | `UrmaSendJettyFaultTest.AsyncJettyErrorRetiresAndRefillsJetty` |
| 补池创建失败后恢复 | `UrmaSendJettyFaultTest.RefillCreateFailuresKeepSurvivingLaneAndRecoverAutomatically` |
| 关闭保留完整依赖 | `UrmaJettyGateTest.ClearWithPendingJettyDefersCompleteProviderDependencyClosure` |

测试文件：

- `tests/ut/client/urma_send_lane_test.cpp`
- `tests/ut/client/urma_jetty_gate_test.cpp`
- `tests/ut/client/urma_send_jetty_fault_test.cpp`
- `tests/ut/client/urma_send_jetty_lifecycle_test.cpp`

部分用例要求 URMA/Mock 构建或可用本地设备，可能按条件跳过。存在用例不等于本次执行过；本次仅新增说明文档，核对源码和文档 diff，不编译、不运行上述测试。

本文描述的池、lease、Event、退休记录均为进程内状态，不形成持久化格式；重启通过 URMA 初始化重新创建资源。文档新增不改变热路径、锁顺序、ABI、配置默认值、故障恢复或关闭行为。
