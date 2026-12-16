# UB 可靠性模块宿主接入指南

适用版本为 Mooncake [21367867](https://github.com/HangCong126/Mooncake/commit/21367867)。本文面向 TENT、YLT 和 SPDK 的传输适配开发者，范围为非 bonding 的 URMA RM 物理路径。

## 1. 模块做什么

**宿主提交逻辑请求，可靠性模块选择物理路径。** 例如，YLT 发送一条 RPC 消息时，只需提供逻辑目标、缓冲区和完成标识。模块决定使用哪条路径和哪一个 Jetty，跟踪硬件是否受理请求，再把完成记录交回原来的 socket。SPDK 可以按同样的方式提交命令消息和数据传输。两者都无需实现路径打分、轮询选路或备用路径列表。

模块处理三件事。

- **选路**。`PathRouter` 根据可达性、健康状态、可用容量和拓扑偏好选择路径。TENT 还提供在途负载、带宽和共享目标压力。预留冲突时，路由器会重新采样其他候选。
- **投递**。设备把逻辑目标和内存段映射到所选路径的物理资源，检查队列额度和资源代次。每条工作请求（WR）都有独立的内部标识，宿主可以复用 `user_ctx`。
- **完成与恢复**。模块结合投递结果、硬件完成记录（CQE）和排空证据，判断本次传输是否已结束。结果不确定时保留资源并停止盲目重发，业务重试由上层协议决定。

### 两个接入入口

| 使用方 | 业务入口 | 路径和资源从哪里来 | 当前状态 |
| --- | --- | --- | --- |
| TENT | `mooncake::tent::ub::Device`，池化 RM 下的虚拟设备名为 `reliable_dev` | TENT 提供拓扑、探测、端点、配额与池资源，调用共享路由器 | 已接入 READ/WRITE |
| YLT、SPDK | `mooncake::ub_reliability::Device`，下文简称 `Device` | 宿主提供已验证的 `Rail` 和对端描述符，设备创建并管理各路径的物理队列 | 已有 C++17 WR 接口和模拟测试，两个宿主的生产适配仍需实现 |

两个入口共享同一个可靠性核心（当前源码目录为 `ub-core/`），其中包括[路径路由器](../../mooncake-transfer-engine/tent/src/transport/ub/ub-core/path_router.cpp)和[投递结算逻辑](../../mooncake-transfer-engine/tent/src/transport/ub/ub-core/include/ub_core/pooled_host_api.h)。两个入口各自持有运行时状态。独立设备可以脱离 TENT 构建。它通过显式方法接收 WR，不会自动拦截应用现有的 `urma_*` 调用。

## 2. 从建连到完成

### 2.1 处理流程图

实线表示本地调用或处理流程。虚线表示宿主通过已有控制通道与对端协调。图中的 YLT 和 SPDK 适配层是建议接入位置。

```mermaid
flowchart TD
    Y["YLT socket<br/>消息与协程回调"] --> D
    S["SPDK qpair<br/>命令、响应与数据"] --> D
    D["独立 Device<br/>逻辑目标与内存段"] --> R
    T["TENT reliable_dev<br/>拓扑、端点与配额"] --> R
    subgraph Core["共享可靠性核心"]
        R["PathRouter<br/>选路或沿用已绑定路径"] --> L{"资源预留与投递检查"}
        L -->|预留冲突| R
        L -->|通过| A["跟踪投递与完成证据"]
        B{"可以安全结算吗？"}
        B -->|仍在执行| F["继续轮询完成队列"]
        B -->|受理不明或证据冲突| X["隔离路径，等待排空证明"]
        X -->|已排空| C["结算一次，归还或退役资源"]
        B -->|可以| C
    end
    L -->|暂无可用资源| W["返回背压或延后处理"]
    A --> N["各自的 URMA 适配层<br/>原生 post 与 poll"]
    N -->|受理结果和 CQE| B
    F --> N
    C --> H["宿主处理完成记录"]
    H -.->|有序连接需要切换| P["确认模块提议，补投接收<br/>双方就绪后恢复消息"]
    classDef device fill:#e1f4ef,stroke:#358777,color:#13574b
    classDef wait fill:#fff3de,stroke:#bd873d,color:#75440e
    class D,R,C device
    class X,W wait
```

**选路频率取决于请求语义。** TENT 在首次解析和命中路径缓存时都调用共享路由器。独立设备建连时优先选择 `topology_rank` 较小的路径，同级初选按输入顺序。只有在尚未绑定有序连接、没有在途操作且当前路径失效时，普通 READ/WRITE 才能自动换路。已投递的请求只有在确认硬件完全未受理时才可能在备用路径上重试。SEND、RECV、WRITE_IMM 及有序操作绑定连接使用的 Jetty。即使配置多个发送 Jetty，也只有无序 READ/WRITE 能在当前路径内使用多个发送槽。

### 2.2 时序图 · 建连与一次 SEND

下面只画本端的资源准备。对端也创建自己的设备，双方各自预投接收并交换就绪信息。控制消息由宿主传递。

```mermaid
sequenceDiagram
    participant H as 宿主适配层
    participant D as 独立 Device
    participant U as 本端 URMA
    participant P as 对端宿主
    H->>D: create(rails, options)
    D->>U: 每条路径创建 JFC、JFR、Jetty
    D->>D: 选择初始路径
    H->>D: registerSegment(configs)
    D-->>H: 逻辑本地段
    H->>D: jettyIds()、activePath()
    H->>P: 交换路径 ID、Jetty 信息及初始路径
    P-->>H: 对端路径和目标描述符
    H->>D: importJetty(peers)
    D-->>H: 逻辑目标
    H->>D: postJfrWr 或 postJettyRecvWr
    D->>U: 预投接收缓冲区
    H->>P: 本端接收已就绪
    P-->>H: 对端接收已就绪
    H->>D: postJettySendWr(wr, bad_wr)
    D->>D: 映射段、取额度、记录内部 token
    D->>U: 投递物理 SEND
    D-->>H: 返回已消费的 WR 范围
    loop 宿主持续驱动进度
        H->>D: pollJfc(count, records)
        D->>U: 轮询物理 JFC
        U-->>D: CQE
        D-->>H: 逻辑完成，恢复 user_ctx
    end
    H->>H: 发送回调或接收分发，补投接收
```

JFC 是完成队列，JFR 是接收队列，Jetty 是收发端点。一次 `post` 返回成功表示设备接管了 WR。发送缓冲区何时可复用由完成记录决定，RPC 或 NVMe 命令何时完成由对应协议决定。

### 2.3 时序图 · 有序消息故障切换

```mermaid
sequenceDiagram
    participant H as 本端宿主
    participant D as 本端 Device
    participant P as 对端宿主及其 Device
    H->>D: reportFault(id) 或轮询发现故障
    H->>P: 暂停旧连接上的新业务
    loop 双方分别排空旧请求
        H->>D: pollJfc
        D-->>H: 终态完成，或继续等待排空证明
    end
    H->>D: proposedPath()
    D-->>H: 模块提议的路径 ID
    H->>P: 交换提议和新 epoch
    P-->>H: 对端提议与确认
    alt 两端提议一致且非零
        H->>D: activate(id, epoch)
        D->>D: 重新验证路径、队列及 epoch
        D-->>H: 成功或拒绝过期确认
        H->>P: 仅在双方激活成功后补投接收并交换就绪
        P-->>H: 就绪后恢复消息
    else 提议不同或没有可用路径
        H->>H: 保持暂停，更新探测证据或重建连接
    end
```

`proposedPath()` 返回零时继续驱动进度。宿主传递模块的提议，不自行指定备用路径。`activate` 只验证本地条件，设备无法代替宿主完成跨进程握手。对端尚未就绪时不能开始发送。双方提议长期不一致时，由连接管理层走重连流程。

## 3. 宿主接口总表

下表覆盖 [独立设备公开头文件](../../mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/include/ub_reliability/device.h) 的 20 个公开方法和两个回调。`实现` 表示宿主提供逻辑，`调用` 表示调用模块。建连、静默和就绪通知复用宿主的控制通道，表中的这些动作没有对应的库函数。

| 阶段 | 宿主动作 | 接口或数据 | 何时用 | 关键约束及结果 |
| --- | --- | --- | --- | --- |
| 初始化 | 提供 | `Rail`、`Options` | 必需 | 每条路径一个物理上下文和一组 RM 队列配置，按稳定顺序传入 |
| 初始化 | 实现 | `Options::probe(PathId) → bool` | 可选 | `pollJfc` 周期调用，返回当前健康状态。空闲软故障可由后续健康探测恢复 |
| 初始化 | 实现 | `Options::drained(PathId, jetty*, jfr*, jfc*) → bool` | 不确定投递的排空需要 | 逐发送槽查询。须证明关联的发送、共享接收和完成队列不会再有相关 DMA 或 CQE 后才能返回真 |
| 初始化 | 调用 | `Device::create(rails, options)` | 必需 | 返回 `unique_ptr<Device>`，配置无效或资源创建失败返回空指针 |
| 建连 | 调用 | `jettyIds()` | 建连、重建后 | 每条路径一个对外 Jetty ID。空列表表示当前不可发布 |
| 建连 | 实现 | 描述符交换、就绪通知 | 必需 | 对齐双方路径 ID，交换端点、令牌和需要的内存段，确认初始活动路径和接收就绪 |
| 建连 | 调用 | `importJetty(peers)` | 有发送或单边操作 | 传入每条路径对应的 `Peer`，返回逻辑 `urma_target_jetty_t*`，失败返回空指针 |
| 内存 | 调用 | `registerSegment(configs)` | 使用本地缓冲区 | 各路径传入同一虚拟地址和相同非零长度，返回逻辑 `urma_target_seg_t*` |
| 内存 | 调用 | `descriptors(local)` | 将本地段提供给对端 | 返回每条路径的 `urma_seg_t`，非法句柄或非本地注册段返回空列表 |
| 内存 | 调用 | `importSegment(remote)` | 单边操作、SEND_INVALIDATE | 每条路径一个 `RemoteSegment`，长度相同且非零。返回逻辑远端段，失败返回空指针 |
| 发送 | 调用 | `postJettySendWr(wr, &bad)` | 消息或单边操作 | 输入 `urma_jfs_wr_t*`，支持链表。`wr.tjetty` 使用本设备的逻辑目标 |
| 接收 | 调用 | `postJfrWr(wr, &bad)` | 通过 JFR 接收 | 输入 `urma_jfr_wr_t*`，预投接收并在消费后补投 |
| 接收 | 调用 | `postJettyRecvWr(wr, &bad)` | 通过 Jetty 接收 | 另一种接收入口。与 JFR 共用接收队列，同一缓冲区只投递一次 |
| 进度 | 调用 | `pollJfc(count, records)` | 运行、故障、退出期间 | 输出 `urma_cr_t[]`，返回记录数、零或负错误码。持续驱动完成、探测、超时和排空 |
| 诊断 | 调用 | `activePath()` | 建连核对、诊断 | 返回当前绑定的 ID，停止后为零。路径是否健康另查 `pathState` |
| 诊断 | 调用 | `pathState(id)` | 故障恢复 | 返回 `kReady`、`kFaulted`、`kDraining`、`kRetired`、`kAwaitingPeer` 或 `kMissing` |
| 故障 | 调用 | `reportFault(id)` | 宿主收到外部故障事件 | 报告出错路径，触发隔离。有在途操作时继续轮询 |
| 故障 | 调用 | `rebuildPath(id)` | 退役路径需要复用 | 先排空两个方向并释放所有已导入的目标 Jetty。成功后重新交换 Jetty ID、导入对端目标 |
| 故障 | 调用 | `proposedPath()` | 有序连接迁移 | 返回本端模块提出的路径 ID。零表示暂时无提议 |
| 故障 | 实现 | 两端静默、提议和 epoch 交换 | 有序连接迁移 | 双方排空并确认同一提议、新的连接代次和接收就绪。宿主负责传递及校验控制消息 |
| 故障 | 调用 | `activate(id, peer_epoch)` | 确认模块提议 | `peer_epoch` 必须严格递增。成功后连接按有序模式运行，重新预投接收 |
| 完成 | 实现 | 业务回调、缓冲区归还、协议恢复 | 必需 | 按方向、状态及业务上下文分发。发送完成与收到业务响应是两个事件 |
| 释放 | 调用 | `releaseSegment(segment)` | 释放逻辑本地或远端段 | 仍被引用时返回 `EBUSY`，由设备选择注销或取消导入 |
| 释放 | 调用 | `unimportJetty(target)` | 释放逻辑对端目标 | 仍被引用时返回 `EBUSY`，重建前释放全部旧目标 |
| 关闭 | 调用 | `beginStop()` | 分阶段停止 | 拒绝新投递，启动停止流程。继续调用 `pollJfc` 并处理返回记录 |
| 关闭 | 调用 | `close()` | 销毁前 | 自动启动停止流程。`EBUSY` 时保留设备、上下文和缓冲区并继续轮询，直到返回零 |

### 3.1 配置与句柄

- `Rail.id` 是非零、连接内唯一的 `PathId`。`context` 是共享持有的 `urma_context_t`。宿主负责 SDK 初始化、上下文的正确释放器和外部事件通道的生命周期。不要让两个所有者分别删除同一个 context。
- `Rail.jfc.depth`、`jfr.depth`、`jetty.jfs_cfg.depth` 都要大于零。JFR 和 JFS 的 `trans_mode` 均为 `URMA_TM_RM`，不传 Jetty 组。每条路径有一个 JFC 和一个共享 JFR，全部发送槽和接收共享该路径的 JFC 深度。预投接收时给发送留出额度。
- `Options.logical_id` 默认 1，写入逻辑完成的 `local_id`。`send_jettys_per_rail` 默认 1。两者均须非零。`send_timeout` 默认 0 毫秒，表示关闭发送超时检查。`probe_interval` 默认 1000 毫秒。两个回调均在 `pollJfc` 中同步执行，应不阻塞、不抛异常、不重入同一设备。
- 建连时将 `jettyIds()[i]` 与宿主持有的 `rails[i].id` 配对。按路径 ID 对齐对端信息，再按本地路径顺序组织 `Peer{jetty, token}` 和 `RemoteSegment{segment, token, flag, address}`。`Peer.jetty` 要声明 `URMA_JETTY` 和 RM 模式。跨进程交换可序列化描述符，指针只在本进程有效。
- WR 使用同一设备返回的逻辑句柄。远端 SGE 的地址按首条路径描述符的基址加偏移填写，模块将相同偏移映射到实际选中路径。WR 和 SGE 描述符由模块复制，数据缓冲区由宿主保活到安全完成。

### 3.2 WR 格式及返回约定

| 操作 | 关键字段 | 限制 |
| --- | --- | --- |
| `SEND`、`SEND_IMM` | `send.src`，立即数用 `send.imm_data` | 可用空 SGL 发送零字节，非空 SGE 使用本地注册段 |
| `SEND_INVALIDATE` | `send.src`、`send.tseg` | `send.tseg` 使用已导入的远端段 |
| `READ` | `rw.src` 远端，`rw.dst` 本地 | 远端恰好一个 SGE，两侧总字节数相等且非零 |
| `WRITE`、`WRITE_IMM` | `rw.src` 本地，`rw.dst` 远端，立即数用 `rw.notify_data` | 同样要求远端单 SGE。`WRITE_IMM` 需要对端接收就绪 |
| 接收 | `urma_jfr_wr_t::src` | 使用本地注册段，按完成记录的 `completion_len` 交付实际数据 |

普通整型状态接口成功返回 0，错误通常为正错误码。`pollJfc` 使用负错误码，例如 `-EINVAL`、`-ESHUTDOWN`。**投递时必须传入有效的 `bad_wr` 输出指针。** 成功时它为空，失败时指向原链中第一条未被消费的 WR。假设链为 A、B、C，返回 `EAGAIN` 且 `bad_wr` 指向 B，宿主保留 A 的完成上下文，等额度恢复后只从 B 重试。链表成环会返回 `ELOOP`。

| 观察到的结果 | 宿主处理 |
| --- | --- |
| `EAGAIN` | 驱动完成，稍后重试未消费部分。不要将队列背压报告为链路故障 |
| `EINVAL`、`ENOTSUP` | 检查句柄、地址、长度、SGE 和 opcode。当前不支持原子操作、驱动扩展、旁路门铃或 `user_tseg` |
| `ENETDOWN`、`ENOTCONN` | 暂停相关投递，检查健康状态与对端握手。单边操作自动换路后，消息和接收也需要先确认新路径 |
| `activate` 返回 `EBUSY`、`ESTALE` | 前者继续排空，后者重新核对路径提议与代次。不要强制覆盖模块决定 |
| 受理结果不确定 | 设备已接管该 WR，宿主不能再次投递。等待排空证据，可能收到 `URMA_CR_WR_FLUSH_ERR`。由业务协议判断远端是否执行 |
| `close` 返回 `EBUSY` | 继续轮询并重试关闭。无法证明 DMA 和 CQE 已结束时保留资源。此时析构设备会触发 `std::terminate` |

模块按发送、接收两个方向分别保持 FIFO，`cr.flag.bs.s_r` 为 0 表示发送，为 1 表示接收。`cr.user_ctx` 恢复宿主原值。`complete_enable=0` 的发送也会内部跟踪，成功时不向宿主交付记录，出错时仍返回记录。此类缓冲区应保留至后续有序且请求完成通知的操作结束，或确认排空。

## 4. YLT 如何接入

建议从 [Mooncake 固定的 YLT URMA 版本](../../mooncake-common/FindYLT.cmake) 中的 [urma_socket.hpp](https://github.com/HaoyuWang2001/yalantinglibs/blob/43948ffbcad7b75bba0bd5b12f7b940edaa66cf8/include/ylt/coro_io/urma/urma_socket.hpp) 和 [urma_buffer.hpp](https://github.com/HaoyuWang2001/yalantinglibs/blob/43948ffbcad7b75bba0bd5b12f7b940edaa66cf8/include/ylt/coro_io/urma/urma_buffer.hpp) 入手。保持 RPC 编解码、协程调度、收发回调队列和 socket 对外接口。在 `urma_socket_shared_state_t` 中为每个独立有序连接持有一个 `Device`。

| 现有位置 | 适配动作 |
| --- | --- |
| socket 创建 JFC、JFR、Jetty | 保留设备发现与上下文管理，把原队列参数填入各 `Rail`，改调 `Device::create`。同一条连接只维护一套队列 |
| 握手和 `remote_jetty_` | 把单路径交换扩展为按路径 ID 交换描述符。`remote_jetty_` 保存导入的逻辑目标，改用 `unimportJetty` 释放 |
| `urma_buffer.hpp` 的缓冲池注册 | 将池内存按路径注册，`buffer.seg` 保存逻辑段。多 socket 共用底层内存时，分别管理每个设备的注册句柄 |
| `fill_recv_queue`、`post_recv` | 继续从池取缓冲区。用 `postJfrWr` 预投，已消费的 WR 对应缓冲区进入 `recv_queue_`。留出发送所需的 JFC 额度 |
| `post_send` | 保留 `URMA_OPC_SEND`、`complete_enable=1` 和原回调。零长度使用空 SGL，普通消息使用一个本地 SGE。提交成功后保留对应的 `pending_send` |
| `poll_completion` | 改调 `pollJfc`。按 `s_r` 分派到 `send_callbacks_` 或 `recv_queue_`，按方向出队，接收侧检查长度并补投 |
| 事件循环和关闭 | 首版可沿用定时轮询。公开接口没有提供物理 JFC 的 rearm 方法，原有单 JFC 事件循环不能直接照搬。关闭时继续驱动完成，最后销毁设备 |

下面的 C++17 示例只提交一条 SEND。调用方已完成资源注册及对端就绪确认，并串行执行提交、回调入队和完成分发，防止完成先于回调入队。

```cpp
#include <ub_reliability/device.h>
#include <cstdint>

int postMessage(mooncake::ub_reliability::Device& device,
                urma_target_jetty_t* peer, urma_target_seg_t* local,
                std::uint64_t address, std::uint32_t length,
                std::uint64_t cookie) {
    urma_sge_t sge{address, length, local, nullptr};
    urma_jfs_wr_t wr{};
    wr.opcode = URMA_OPC_SEND;
    wr.flag.bs.complete_enable = 1;
    wr.user_ctx = cookie;
    wr.tjetty = peer;
    wr.send.src = length ? urma_sg_t{&sge, 1} : urma_sg_t{};
    urma_jfs_wr_t* bad = nullptr;
    return device.postJettySendWr(&wr, &bad);
}
```

对单条 WR，返回 0 后保存发送缓冲区和回调，等待逻辑完成。遇到 `EAGAIN` 时将本次请求留在待发队列。YLT 可以继续对多条 SEND 使用相同的 `user_ctx`，依靠发送 FIFO 匹配回调。一次本地 SEND 完成只允许回收这次发送的资源，RPC 的响应仍由接收路径交付。

## 5. SPDK 如何接入

以下建议针对 [SPDK NVMe/URMA 实验分支的传输设计](https://github.com/yyyuanhao426-hash/spdk/blob/e12b7cb213a9c1a2a22b99ab4732c8c11f95032c/doc/nvme_urma_transport.md)。该分支用 TCP 交换端点描述符，命令与响应可走 TCP 或 URMA SEND/RECV，数据载荷经 URMA READ/WRITE 搬运。当前独立设备只覆盖 RM，首轮对接建议选用主机内存、连续缓冲区和每个有序 qpair 一个设备。

### 5.1 接入位置和分工

1. **在 SPDK 的 URMA 传输层增加 C++17 封装。** 建议在 `lib/urma/` 用不透明句柄和 `extern "C"` 转接创建、注册、导入、投递、轮询、故障处理和关闭。捕获 C++ 异常并转换为约定的错误码。该封装需要新增，库目前只提供 C++ API。Mooncake 的 [SPDK initiator 调用方](../../mooncake-store/src/nof/spdk_initiator.cpp) 继续提交 NVMe 请求，实际 WR 转换放在 SPDK 传输层。
2. **保留协议状态。** `lib/nvme/nvme_urma.c` 维护 initiator 的 qpair、CID 和待完成命令。`lib/nvmf/urma.c` 维护 target 请求、后端执行和响应。`user_ctx` 可携带一个在本次传输结束前稳定有效的请求标识，关联 qpair、连接代次、CID 和传输阶段。
3. **明确队列所有权。** 可复用物理 context，但 `Device` 会创建自己的 JFC、JFR、Jetty。现有按 context 共享队列的实现要调整，新的 poll group 逐设备调用 `pollJfc`。不要让原生 poller 再消费同一批 CQE。若必须继续复用既有 JFC/JFR，当前公开 API 缺少队列注入能力。
4. **扩展连接和内存交换。** 由原控制通道交换多路径 Jetty 和内存段描述符。注册缓存按设备和内存生命周期隔离。原有 memory provider 继续负责 pin/unpin，GPU、NPU、DMA-BUF 等需要单独验证。跨代重建时淘汰旧的目标映射。

### 5.2 命令、响应和数据如何映射

表中的 READ/WRITE 方向以发起 URMA 操作的一端为准。以 target 主动搬运载荷的实现为例，**NVMe WRITE 对应 target 发起 URMA READ，NVMe READ 对应 target 发起 URMA WRITE**。

| 业务阶段 | 发送或发起方 | 独立设备调用 | SPDK 继续负责 |
| --- | --- | --- | --- |
| 命令 capsule | initiator | `postJettySendWr` 提交 SEND，target 提前 `postJfrWr` | 组装命令、分配 CID、维护 outstanding 请求 |
| NVMe WRITE 数据 | target | `READ`，从 initiator 的远端段读到 target 本地段 | READ 成功后才将完整数据交给后端写入 |
| NVMe READ 数据 | target | 后端读取成功后执行 `WRITE`，从 target 本地段写到 initiator 的远端段 | 确认数据传输状态后生成响应 |
| 响应 capsule | target | `postJettySendWr` 提交 SEND，initiator 预投接收 | initiator 解析响应、核对 CID 和状态后完成命令 |
| 超时、断连、退出 | 双端 | 暂停投递，轮询至排空，再协调切换或关闭设备 | 管理 abort、重连、命令最终状态和内存归还 |

建议按两个步骤联调。

- **先验证载荷。** 保持 TCP capsule 路径，先接通 `registerSegment`、`descriptors`、`importSegment` 和 READ/WRITE，核对目标端、发起端的数据及错误传播。
- **再验证消息。** 两端切换到 SEND/RECV，保留原协议的帧格式、接收深度和 inline 能力检查。接收完成后先补投再交付协议层。按协议使用命令帧或多个本地 SGE，设备不会替 SPDK 编码 NVMe 命令。启用有序消息后，不能再假定同一设备上的单边操作可以独立换路。

### 5.3 示例 · target 搬运一个连续数据段

下面的函数位于建议新增的 C++ 适配层。`local` 引用 target 已注册的缓冲区，`remote` 引用导入的 initiator 段，二者长度相同。`cookie` 关联该命令的传输阶段。

```cpp
#include <ub_reliability/device.h>
#include <cstdint>

enum class NvmeIo { Read, Write };

int postTargetData(mooncake::ub_reliability::Device& device,
                   urma_target_jetty_t* initiator, NvmeIo io,
                   urma_sge_t local, urma_sge_t remote, std::uint64_t cookie) {
    const bool pull = io == NvmeIo::Write;
    urma_jfs_wr_t wr{};
    wr.opcode = pull ? URMA_OPC_READ : URMA_OPC_WRITE;
    wr.flag.bs.complete_enable = 1;
    wr.user_ctx = cookie;
    wr.tjetty = initiator;
    wr.rw.src = {pull ? &remote : &local, 1};
    wr.rw.dst = {pull ? &local : &remote, 1};
    urma_jfs_wr_t* bad = nullptr;
    return device.postJettySendWr(&wr, &bad);
}
```

传输完成与命令完成要分开处理。例如，initiator 发出的 WRITE 命令已收到本地 SEND 成功，但响应到达前断链。此时 target 可能已执行写入。即使新路径已经就绪，也应由 SPDK 根据命令状态处理恢复，不能仅凭传输超时重放该命令。

## 6. TENT 已有适配和内部接口

TENT 已经有自己的运行时。接入 YLT 和 SPDK 时，使用第 3 节的独立设备即可，无需实现以下 TENT 接口或再次构造 `Candidate`。

| 所在层 | 由谁实现或调用 | 接口及职责 |
| --- | --- | --- |
| [TENT 宿主](../../mooncake-transfer-engine/tent/include/tent/transport/ub/device.h) | TENT 实现 `DeviceHost` | `segments`、`publish`、`locateMemory` 提供元数据及内存位置。`setBootstrapHandler`、`setProbeHandler`、`bootstrap`、`probeBootstrap` 对接控制通道 |
| TENT 设备 | `UbTransport` 调用 | `install`、`addMemoryBuffer`、`allocateSubBatch`、`submitTransferTasks`、`getTransferStatus`、`freeSubBatch`、`removeMemoryBuffer`、`uninstall` |
| [路径决策](../../mooncake-transfer-engine/tent/src/transport/ub/ub-core/include/ub_core/path_router.h) | 适配层提供事实，模块决策 | `planResolution` 确定首次解析顺序和预算。`select` 读取状态并要求适配层预留指定资源，预留失败由模块重选 |
| [投递与租约](../../mooncake-transfer-engine/tent/src/transport/ub/ub-core/include/ub_core/pooled_host_api.h) | TENT 的 `PooledPlane` 和 `JettyLaneService`，或独立设备内部实现 | `PooledHost` 负责 `post`、`abandonAttempt`。`PooledLanePool` 负责 `tryLease`、`claimPost`、`releaseUnused`、`requestFence` |
| 共享核心 | 两个适配层内部调用 | `PooledReliability::submit` 接收路由器已决定的路径，复核健康与代次。`onCompletion`、`onFence` 和 `progress` 汇总证据并结算 |

## 7. 构建与验收

独立构建保留 `ub-reliability/` 与 `ub-core/` 两个同级源码目录。以下命令从 Mooncake 仓库根目录运行。`URMA_ROOT` 指向 UMDK SDK 或 URMA 头文件目录。

```sh
cmake -S mooncake-transfer-engine/tent/src/transport/ub/ub-reliability \
      -B build/ub-device -DURMA_ROOT="$URMA_ROOT" -DBUILD_UNIT_TESTS=ON
cmake --build build/ub-device
ctest --test-dir build/ub-device --output-on-failure
```

在 Mooncake 构建中开启 `USE_UB_RELIABILITY=ON`，宿主链接 `ub_reliability_device`。若 CMake 只找到头文件，最终应用还需提供 `liburma` 的符号。仅启用 `ub_reliability_portable` 时没有原生 WR 接口。更多选项见 [独立库构建说明](../../mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/README.md)。

| 验收场景 | 可核对的行为 |
| --- | --- |
| 模块选路 | 两条以上路径，非首条路径拓扑更优。宿主不传路径即可发送。路径被隔离或预留失败后，模块重选或返回背压 |
| YLT 回调 | 零字节和普通 SEND、重复 `user_ctx`、收发交错和接收补投，每条已消费请求只交付一次 |
| SPDK 请求 | 分别核对命令帧、响应帧、数据方向、CID、错误传播和缓冲区保活。仅本地 SEND 完成时命令仍在等待响应 |
| 故障切换 | 旧完成未排空、提议不同、过期 epoch、单边自动换路后提交消息，都不能绕过握手 |
| 资源退出 | 模拟未知受理和延迟 CQE，排空前无法销毁设备。排空后关闭成功，回调和内存引用全部归还 |

仓库内 [设备测试](../../mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/device_test.cpp) 和 [核心测试](../../mooncake-transfer-engine/tent/src/transport/ub/ub-reliability/tests/pooled_host_api_test.cpp) 覆盖模拟 WR、选路和故障恢复。表中的真实 RPC、NVMe 命令、物理链路故障和硬件排空证明仍需在两端完成联调。
