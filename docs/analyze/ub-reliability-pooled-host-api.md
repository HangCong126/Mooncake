# 非 bonding 池化可靠性模块宿主接口文档（TENT / YLT / SPDK）

| 项目 | 内容 |
| --- | --- |
| 状态 | 便携接口与池化 lane 已实现；provider 契约已与 bonding 策略解耦；TENT 生产池化路径已接入；YLT / SPDK 适配尚未实现 |
| 接口头文件 | `mooncake-transfer-engine/ub-reliability/include/ub_reliability/pooled_host_api.h`（配套头文件与命名空间映射见 §2.1） |
| 实现 | `mooncake-transfer-engine/ub-reliability/src/pooled_host_api.cpp` |
| 构建目标 | `ub_reliability_portable`（接口与证据引擎）；`ub_reliability_pool`（Jetty 池 / JFC credit / claim / 排空）；`ub_reliability_pooled_runtime`（池化 plane / ready-path 选择 / 路径注册 / 探测状态机）；`ub_reliability_device`（完整设备运行时，可独立链接）；TENT 专属的 `tent_ub_native_adapter`（含 BONDP） |
| 验证目标 | `ub_reliability_host_api_test`（仅链接 `ub_reliability_portable`） |
| 适用宿主 | TENT（本期接入）、Yalanting URMA RPC（YLT）、SPDK NVMe/URMA |
| 相关文档 | [模块 README](../../mooncake-transfer-engine/ub-reliability/README.md) · [链路级可靠性模块化改造方案](tent-ub-link-reliability-modularization-design.md) · [完成门设计](tent-ub-w2-completion-gate-design.md) · [异步排空设计](tent-ub-async-drain-design.md) |

> **当前落地状态**：`PooledReliability` 是可脱离 TENT 编译的设备内部契约和尝试证据引擎；`PooledLanePool` 由池化模块的 `JettyLaneService` 实现。TENT 对外只暴露一个虚拟设备 `reliable_dev`（`ub_reliability::kDeviceName`），物理设备与路径选择都在该设备内部完成；其池化提交与完成经 `reliable_dev` 内部的 `PooledPlane` 接入，RC、非池化 RM 和 bonding 仍由 TENT 专属 runtime 处理。真实 URMA adapter（包括原有 BONDP 分支）现由 `tent_ub_native_adapter` 编译；公共池目标不编译它。公共池目标的头文件只消费 provider 中立契约 `ub_reliability/provider_adapter.h`（`mooncake::ub_reliability::provider`），TENT 的 bonding 策略扩展仅保留在兼容头 `ub_reliability/urma_adapter.h`，不在其 include 闭包内。YLT 与 SPDK 尚无 `reliable_dev` 设备入口和原生适配实现，必须各自提供 provider 能力、post 受理和排空证据。本接口的目标范围是**物理、非 bonding、池化的发送路径**。

---

## 1. 模块定位与职责边界

业务调用者只向 `reliable_dev` 提交请求；设备内部选路、取得池租约并提交原生 WR。本文列出的 `PooledHost` 和 `PooledReliability::submit` 是设备内部的适配接口，不要求 TENT、YLT、SPDK 的业务调用者构造 `Candidate`。模块把一次池化发送 WR 的「提交—完成—归还/退役」收敛到**便携核心**与**模块池化 lane 服务**两层。

| 角色 | 实现位置 | 职责 |
| --- | --- | --- |
| **宿主适配层**（TENT 中为 `PooledPlane`；YLT / SPDK 各自实现） | 宿主适配侧，实现 `PooledHost` | 承接可靠性运行时已选定的物理路径与对端身份；发布该路径及健康变化；持有完整原生描述符、业务配额、WR 布局、原生 post/poll、缓冲区与业务重试；把已选路径和池服务直接交给便携核心，`PooledHost` 只实现原生 post 与未提交时的业务回滚。TENT 的物理选路由 `reliable_dev` 内部的 `UbWorkers`/`PathRegistry`/probe 完成，上层只看到虚拟设备。 |
| **便携核心**（`PooledReliability`） | `ub_reliability_portable`（`ub_reliability/pooled_host_api.h` + `src/pooled_host_api.cpp`） | 纯状态机与证据裁决：拒绝未校验或过期的路径发布；复核已选路径的健康与代际；post 前分配 `AttemptToken` 并登记票据；保留受理状态 / CQE / fence 证据；一次性裁决租约归还还是退役。**不持有也不操作 Jetty、JFC、池或 URMA adapter**。 |
| **模块池化 lane 服务**（`JettyLaneService`，实现 `PooledLanePool`） | 同一 `ub-reliability` 模块内的 `ub_reliability_pool`（`jetty_lane_service.cpp` 等） | 持有并操作真实池化资源：`SendJettyPool`、共享 JFC `JfcCreditLedger`、`JettyDrainController`、provider `UrmaAdapter`；`tryLease` 取发送 Jetty 与 JFC credit，`claimPost` 在池锁下做最终门禁，`releaseUnused` 完整回滚，`requestFence` 调度异步排空；`Lease::pin` 保持宿主 attempt 存活到结算。 |

> **关于「只向 TENT 暴露 `reliable_dev`」与「谁发布物理路径」**：TENT 的传输选择层只看到 `reliable_dev` 虚拟设备（`Device::virtualDeviceName()` 返回 `ub_reliability::kDeviceName`），它不接触物理 NIC、拓扑或路径表，也不调用 `publishPath`。物理路径候选来自 `reliable_dev` 内部的 `UbWorkers`/`PathRegistry`/probe 校验（如 `businessPathUsable`）与就绪路径选择；位于 `UbWorkers` 内的 `PooledPlane` 把已经选定的物理 `UbPostPath` 映射为 `PathPublication`（由 `pathIdFor` 生成稳定 `PathId`、`endpoint_generation` 作 generation、`next_evidence_epoch_` 作 evidence_epoch，并设 `verified_physical=true`）再调用 `core.publishPath`。便携核心不包含路径表、拓扑或探测代码（它必须能脱离这些依赖编译），所以必须由持有原生路径事实的适配层来发布 `PathPublication`；在 TENT 里这个适配层位于 `reliable_dev` 内部，而不是 TENT 外层 runtime。YLT/SPDK 尚未有对应的 `reliable_dev` 封装，需由各自的 `PooledHost` 适配层完成同样的校验与发布。

> **池化 lane 属于可靠性模块，但不属于 `PooledReliability` 核心对象**：适配层调用 `submit(selected_path, request, lane_pool, host)`，直接把池服务传给核心；核心再回调 `tryLease` / `claimPost` / `releaseUnused` / `requestFence`，自身不持有池资源。在 TENT 中，`PooledPlane` 同时持有 `JettyLaneService lane_service_` 与 `PooledReliability core_`，将 `lane_service_` 直接传入；便携核心与池服务仍由不同编译目标提供。

```mermaid
flowchart LR
    TENT["TENT 运行时<br/>只看虚拟设备 reliable_dev"]
    YLT["YLT 适配层<br/>SEND · 协程/socket"]
    SPDK["SPDK 适配层<br/>NVMe 命令 · qpair/poll group"]
    HOST["PooledHost 适配层（TENT 为 reliable_dev 内部 PooledPlane）<br/>post / abandonAttempt"]

    subgraph MOD["ub-reliability 模块"]
      CORE["便携核心 PooledReliability<br/>ub_reliability_portable<br/>publishPath · submit(已选路径, 池服务)<br/>onCompletion · onFence · tryFinalize"]
      LANE["池化 lane 服务 JettyLaneService<br/>ub_reliability_pool · 实现 PooledLanePool<br/>tryLease / claimPost / releaseUnused / requestFence"]
      POOL["SendJettyPool · 共享 JFC credit<br/>JettyDrainController · provider UrmaAdapter"]
      CORE -->|"tryLease / claimPost / requestFence"| LANE
      LANE --> POOL
    end

    TENT --> HOST
    YLT --> HOST
    SPDK --> HOST
    HOST <--> CORE
```

### 1.1 边界上的硬约束

- `pooled_host_api.h` 及其便携核心**不出现** TENT、YLT、SPDK、JSON、RPC 或原生 URMA 类型；只包含标准库与 `post_acceptance.h`。
- 池实现头文件（`jfc.h`、`send_jetty_pool.h`、`jetty_drain_controller.h`、`jetty_lane_service.h`）只包含 provider 中立契约 `provider_adapter.h`，不包含 `urma_adapter.h`；bonding 策略声明（`BondingMode`/`BondingLevel`/`BondingOptions`/`BondingUrmaAdapter`/`configureBonding`）只出现在该 TENT 兼容头中。
- 核心只持有 WR 的 `AttemptToken`、路径代际、保活引用（`Lease::pin`）、受理与完成证据及租约；不持有任务票据、`Slice`、业务配额、WR 操作码或业务结果。
- `Request::host_cookie` 核心**从不解引用**；宿主保留它及所有被引用缓冲区，直到拿到并应用 `Settlement`。
- 接收侧资源（SEND/RECV 的接收队列、credit、预投递）始终归宿主所有；本接口只池化**发送**侧资源。

---

## 2. 集成方式

### 2.1 头文件与命名空间

```cpp
#include "ub_reliability/pooled_host_api.h"
using namespace mooncake::ub_reliability;
```

要求 **C++20**（模块其他公共头文件使用了 C++20 特性）。

当前版本的头文件、命名空间与依赖边界如下：

| 头文件 | 命名空间 | 内容 / 边界 |
| --- | --- | --- |
| `ub_reliability/pooled_host_api.h` | `mooncake::ub_reliability` | 本接口：`PooledHost`、`PooledLanePool`、`PooledReliability`、`Lease`、`Settlement` 等；可脱离 TENT 编译 |
| `ub_reliability/post_acceptance.h` | `mooncake::ub_reliability` | `PostAcceptance{kNotAccepted,kAccepted,kUnknown}`；便携核心、池实现头与 provider adapter 共享同一枚举 |
| `ub_reliability/reliable_device.h` | `mooncake::ub_reliability` | `PathScore` 与 `betterPathScore` |
| `ub_reliability/provider_adapter.h` | `mooncake::ub_reliability::provider` | provider 中立原生契约：`UrmaAdapter`、`Context`/`Jfc`/`Jetty` 等句柄、`WorkRequest`/`Completion`/`PostOutcome`/`PostResult`/`DeleteOutcome` 等 DTO；**不含 bonding 声明** |
| `ub_reliability/provider_contract.h` | `mooncake::ub_reliability::provider` | 版本化能力声明 `ProviderContract`、`LengthSemantics` 与 `checkPooledAsyncDrainContract` |
| `ub_reliability/jfc.h`、`send_jetty_pool.h`、`jetty_drain_controller.h`、`jetty_lane_service.h` | 仍声明于 `mooncake::tent::ub` | 通过 `using mooncake::ub_reliability::provider::...` 引入 provider 类型；不包含任何 `tent/*` 头，命名空间旧名属后续清理项（见 §10） |
| `ub_reliability/urma_adapter.h` | `mooncake::tent::ub` | **TENT 兼容头**：转发 provider 契约，并追加 `BondingMode`/`BondingLevel`/`BondingOptions`/`BondingUrmaAdapter`/`configureBonding`、`createDefaultUrmaAdapter()` 与 Jetty reset 遥测声明；provider 中立适配器不需要包含它 |
| `tent/include/tent/transport/ub/ub_probe_views.h`、`ub_transport.h` | `mooncake::tent::ub` | TENT 宿主的拓扑/段/配置视图适配与传输入口，属于 `tent_xport_ub` |

> `ub_reliability/pooled_plane.h` 声明 `PooledPlane`（`UbWorkers` 持有，实现 `PooledHost`），其源文件在 `ub-reliability/src/pooled_plane.cpp`，由 `ub_reliability_pooled_runtime` 编译。它是 `reliable_dev` 内部的适配层，用于把模块内部已选定/校验的物理 `UbPostPath` 发布给便携核心并执行原生 READ/WRITE post；TENT 上层只看到 `reliable_dev` 虚拟设备，不参与物理路径发布。

### 2.2 CMake 链接

```cmake
add_subdirectory(mooncake-transfer-engine/ub-reliability) # 或既有上层工程已引入
target_link_libraries(your_device_adapter PRIVATE ub_reliability_device)
```

- `ub_reliability_portable` 是 `STATIC`、`POSITION_INDEPENDENT_CODE ON`，编译 `src/pooled_host_api.cpp` 与模块自有的 `src/status.cpp`；依赖只有 `ub_reliability_headers`（传递 include 目录 `${ub-reliability}/include`）与 `glog::glog`（与其他 YLT/SPDK/bonding 路径共用的基础日志库），不依赖 URMA 或 TENT。
- `ub_reliability_device` 是完整设备静态库，链接模块池化目标和公共核心；`ub_reliability_device_link_test` 仅链接模块目标及公共基础库，不链接任何 `tent_*` 目标。`Device` 构造时必须由宿主注入 provider adapter；TENT 在 `UbTransport` 中选择默认原生 adapter。
- `ub_reliability_pool` 编译池化发送 lane、credit、claim 与排空实现（`jetty_lane_service.cpp`、`send_jetty_pool.cpp`、`jfc.cpp`、`jetty_drain_controller.cpp`、`control_executor.cpp`、`jetty_refill_coordinator.cpp`、`jetty_retire_worker.cpp`、`native_budget.cpp`、`tombstone.cpp`），链接 `ub_reliability_portable`、`glog::glog`（以及可选 `SpDiag::spdiag_lib`）。它不编译真实 URMA/BONDP adapter，也不链接 `tent_common` 或 `Urma::urma`。池头文件（`jfc.h`、`send_jetty_pool.h`、`jetty_drain_controller.h`、`jetty_lane_service.h`）统一包含 provider 中立契约 `ub_reliability/provider_adapter.h`（命名空间 `mooncake::ub_reliability::provider`），`PostAcceptance` 与 `provider_contract.h` 也已归入模块中立命名空间；TENT 的 bonding 策略扩展仅保留在兼容头 `ub_reliability/urma_adapter.h`（`BondingMode`/`BondingLevel`/`BondingOptions`/`BondingUrmaAdapter`/`configureBonding`，以及 `createDefaultUrmaAdapter()` 等 TENT 工厂/遥测声明）。YLT / SPDK 仍需各自实现 provider adapter 并做原生联调。
- `Status` 由模块提供（`include/ub_reliability/status.h` + `src/status.cpp`，`mooncake::ub_reliability::Status`）；`mooncake::tent::Status` 是兼容别名，`tent/include/tent/common/status.h` 仅转发并保留 CUDA/HIP/Ascend 检查宏，`tent_common` `PUBLIC` 链接 `ub_reliability_portable` 获取其实现，不再编译 `tent/src/common/status.cpp`。
- `tent_ub_native_adapter`（`tent/src/transport/ub/CMakeLists.txt`）仅编译 TENT 真实 URMA/BONDP adapter（`tent/src/transport/ub/urma_adapter.cpp`，`RealUrmaAdapter : BondingUrmaAdapter`，链接 `ub_reliability_pool` 与 `Urma::urma`）；`ub_reliability_pooled_runtime` 独立编译 PooledPlane、ready-path 选择、路径注册表与探测状态机；`ub_reliability_device` 编译 Device、Workers 的其余部分和 bootstrap 等混合运行代码，并消费模块目标文件；`tent_ub_runtime` 仅保留兼容接口目标；`tent_xport_ub` 编译 `ub_transport.cpp` 并链接 `tent_ub_runtime`、`tent_common` 与 `tent_ub_native_adapter`。公共池目标不依赖它们。
- 不定义 `USE_UB` 时也定义 `ub_reliability_portable` 与 `ub_reliability_pool`。YLT / SPDK 可直接实现 `UrmaAdapter`/`PooledHost` 并链接这两个目标；池实现头文件不再引入 TENT 的 bonding 策略声明。

### 2.3 独立验证

```bash
# 仅需模块头文件路径、两个源文件与 glog
g++ -std=c++20 -Wall -Wextra -I mooncake-transfer-engine/ub-reliability/include \
    mooncake-transfer-engine/ub-reliability/src/pooled_host_api.cpp \
    mooncake-transfer-engine/ub-reliability/src/status.cpp \
    mooncake-transfer-engine/ub-reliability/tests/pooled_host_api_test.cpp \
    -lglog
```

该命令不依赖 TENT、URMA 或 C++ 测试框架；需要本机具备 glog 头文件与库。CMake 下 `BUILD_UNIT_TESTS=ON` 时注册 ctest 用例 `ub_reliability_host_api_test`。

---

## 3. 一次发送尝试的心智模型

```text
t0 物理选路    reliable_dev 内部可靠性运行时选定一条路径，适配层将路径与池服务交给核心
t1 tryLease    核心复核路径后，在池内取发送 Jetty/JFC credit，返回 Lease(pin, lane_context, context_incarnation, lane_generation)
t2 复核        核心复查 stopping 与候选仍 eligible（未过期/未故障）
t3 claimPost   模块 lane 服务在池锁下按当前 error/stop epoch 做最终门禁
t4 登记 token  核心分配 AttemptToken 并入表（必须先于原生 post，以接住早到 CQE）
t5 post        宿主在 post 线程构造并提交原生 WR，回送 PostAcceptance
t6 poll        JFC 唯一 poll 者收到业务 CQE：onHandlerEnter → onCompletion → onHandlerExit
t7 finalize    宿主在轮询批次结束后 tryFinalize → Settlement，按 disposition 归还或退役租约、释放配额与 credit、投递逻辑结果
t8 fence       若 needsFence 为真：requestFence → 模块 lane 服务启动原生 flush/drain → 完成时 onFence → 再 tryFinalize
```

```mermaid
sequenceDiagram
    participant H as 宿主适配层
    participant C as PooledReliability
    participant L as JettyLaneService（模块）
    participant P as SendJettyPool / 共享 JFC / URMA provider

    H->>C: publishPath(verified_physical, generation, evidence_epoch, health)
    H->>C: submit(selected_path, request, lane_service, host)
    C->>C: 复核已选路径的健康与代际
    C->>L: tryLease(path, request)
    L->>P: SendJettyPool::tryLease + JFC credit 预留
    L-->>C: Lease{pin, lane_context, context_incarnation, lane_generation}
    C->>C: 复查 stopping / eligible
    C->>L: claimPost(path, lease)
    L->>P: 池锁下复核 stop/error epoch
    L-->>C: true
    C->>C: 分配 token 并登记 Attempt
    C->>H: post(token, path, request, lease)
    H->>P: 构造并提交原生 WR
    P-->>H: 同步受理状态（kAccepted / kNotAccepted / kUnknown）
    H-->>C: PostAcceptance
    C-->>H: SubmitResult{kSubmitted, token, path}
    P-->>H: 业务 CQE
    H->>C: onHandlerEnter(token)
    H->>C: onCompletion(token, success, completed_length)
    H->>C: onHandlerExit(token)
    H->>C: tryFinalize(token, pool_open)
    C-->>H: Settlement{execution, lease_disposition, responsibility_ended, lease}
    alt 需要 fence
        H->>C: needsFence(token) == true
        H->>C: requestFence(token)
        C->>L: requestFence(token, lease)
        L->>P: beginAsyncRetire / 启动原生 flush / drain
        P-->>H: 排空完成
        H->>C: onFence(token)
        H->>C: tryFinalize(token, pool_open)
    end
    H->>P: 按 disposition 归还或退役租约，释放配额/credit
```

---

## 4. 类型与枚举速查

### 4.1 基础别名与枚举

| 类型 | 定义 | 说明 |
| --- | --- | --- |
| `PathId` | `uint64_t` | 路径标识，`0` 非法；在实例内唯一。 |
| `AttemptToken` | `uint64_t` | 核心分配的非零尝试令牌，从 1 单调递增；宿主只保存和回传，不解释。 |
| `PathHealth` | `kEligible` / `kFaulted` | 路径健康状态；`kFaulted` 发布的瞬间会将同路径在途票据标为 `faulted`。 |
| `Operation` | `kRead` / `kWrite` / `kSend` | 业务 WR 类型，透传给宿主用于构造 WR；**核心目前不解释该值**。 |
| `PostAcceptance` | `kNotAccepted` / `kAccepted` / `kUnknown` | 原生 post 的三态受理证据，见 §6.3。 |
| `Execution` | `kNotExecuted` / `kSucceeded` / `kFailed` / `kUnknown` | 结算时的逻辑执行结论。 |
| `LeaseDisposition` | `kReturn` / `kRetire` | 租约处置：归还池（有条件）或永久退役。 |
| `LengthPolicy` | `kRequireExact` / `kSuccessImpliesFullLength` | 对「成功 CQE 未上报长度」的接受策略；后者仅在有原生协议/provider 契约证明整条命令已完成且无字节计数时使用。 |
| `SubmitCode` | `kSubmitted` / `kUnavailable` / `kStopping` | `submit` 的结果码。 |

### 4.2 数据结构

**`PathPublication`** — 路径发布事件，由宿主控制面/探测恢复调用：

| 字段 | 类型 | 默认 | 含义与约束 |
| --- | --- | --- | --- |
| `id` | `PathId` | 0 | 非 0。 |
| `generation` | `uint64_t` | 0 | 资源/目标代际，非 0；新代际表示目标重建，旧代际在途尝试会被标 `faulted`。 |
| `evidence_epoch` | `uint64_t` | 0 | 证据纪元，非 0；同一代际内必须单调递增才能覆盖已有发布。 |
| `verified_physical` | `bool` | false | 必须为 true，否则 `publishPath` 拒绝。 |
| `health` | `PathHealth` | `kFaulted` | 发布为 `kEligible` 才可被选路；`kFaulted` 用于隔离，也会打标在途尝试。 |

**`Candidate`** — 可靠性运行时已选定的物理路径：

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | `PathId` | 路径标识；必须已发布且 `verified_physical`、`health==kEligible`、`generation` 与发布一致。 |
| `generation` | `uint64_t` | 所选路径的资源代际；不一致时本次提交不可用。 |

**`Request`** — 一次逻辑发送请求：

| 字段 | 类型 | 默认 | 含义与约束 |
| --- | --- | --- | --- |
| `host_attempt_id` | `uint64_t` | 0 | 宿主侧尝试标识，**必须非 0**（为 0 时 `submit` 直接返回 `kUnavailable`）。会原样回填到 `Settlement`。 |
| `length` | `uint64_t` | 0 | 本次 WR 期望传输的完整字节数；用于校验 CQE 上报的 `completed_length`。 |
| `operation` | `Operation` | `kRead` | 透传给宿主（`tryLease` / `post`），核心不解释。 |
| `host_cookie` | `void*` | nullptr | 宿主任意 cookie；核心不访问。宿主须保证其在 `Settlement` 应用完成前有效。 |
| `lane_context` | `void*` | nullptr | 宿主绑定到本次尝试的 lane 上下文；核心不访问，原样传给 `PooledLanePool` 回调与 `Lease::lane_context`。 |
| `length_policy` | `LengthPolicy` | `kRequireExact` | 缺省要求 CQE 上报长度且等于 `length`。 |

**`Lease`** — 一次尝试占用的原生资源租约：

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `pin` | `std::shared_ptr<void>` | 保持宿主 attempt 上下文与全部原生引用存活；`pin` 的析构本身**不代表** Jetty 可安全归还。 |
| `lane_context` | `void*` | 透传给 `PooledLanePool` 的每次回调，用于定位本次尝试的模块 lane 状态；核心不访问。 |
| `context_incarnation` | `uint64_t` | 非 0 才有效。 |
| `lane_generation` | `uint64_t` | 非 0 才有效。 |
| `valid()` | `bool` | `pin && context_incarnation != 0 && lane_generation != 0`。 |

**`SubmitResult`**：

| 字段 | 含义 |
| --- | --- |
| `code` | `kSubmitted`：已分配 token 并调用过 `post`；`kUnavailable`：已选路径不合格、未取得租约或未通过门禁；`kStopping`：实例正在停止。 |
| `token` | `code==kSubmitted` 时非 0，后续所有该尝试的调用都用它作键。 |
| `path` | 命中的 `PathId`。 |

**`Settlement`** — `tryFinalize` 的结算单：

| 字段 | 含义 |
| --- | --- |
| `token` | 对应 `AttemptToken`（已从核心表移除）。 |
| `host_attempt_id` | 回填自 `Request`。 |
| `path` | 本次尝试所用路径。 |
| `execution` | 逻辑执行结论：`kNotExecuted` / `kSucceeded` / `kFailed` / `kUnknown`。 |
| `lease_disposition` | `kReturn`（有条件归还池）或 `kRetire`（永久退役）。 |
| `responsibility_ended` | 为 true 表示 fence 或终态 CQE 已证明原生责任结束；**只有此时宿主才可释放缓冲区与 credit**。 |
| `lease` | 原样移出的租约对象，由宿主应用处置。 |

---

## 5. 宿主与模块回调契约

所有回调都在**核心锁外**、在调用 `PooledReliability` 方法的那个线程上同步执行，因此回调内可以重入核心方法（例如在 `tryLease` 内调用 `publishPath`，或像 `post` 内联 `onCompletion`）。全部回调**不得抛异常**；`post` 若抛异常，核心捕获并按 `kUnknown` 受理处理。

### 5.1 `PooledHost`（宿主适配层实现，只含原生 post 与业务回滚）

| 方法 | 调用时机 | 返回值 / 宿主必须做的事 |
| --- | --- | --- |
| `post(AttemptToken token, const Candidate& path, const Request& request, const Lease& lease) -> PostAcceptance` | token 已登记之后，由 `submit` 的调用线程同步执行（即宿主 post 线程）。 | 构造并提交原生 WR；返回三态受理证据。允许在**返回前**通过 `PooledReliability::onCompletion(token, ...)` 内联投递 CQE（token 已登记，核心能归属）。若抛异常由核心按 `kUnknown` 处理。 |
| `abandonAttempt(const Request& request)` | 核心已经释放了本次尝试的未使用租约之后调用，用于回滚宿主侧业务预留。 | 释放宿主业务配额/outstanding 等预留，并执行业务层的 defer/取消/重试决策。本次 `submit` 返回 `kUnavailable`；后续重试必须创建新业务尝试。**不得**再次释放模块 lane（核心已调用 `PooledLanePool::releaseUnused`）。 |

### 5.2 `PooledLanePool`（模块 `JettyLaneService` 实现，持有池化发送 lane）

| 方法 | 调用时机 | 返回值 / 实现必须做的事 |
| --- | --- | --- |
| `tryLease(const Candidate& path, const Request& request) -> std::optional<Lease>` | `submit` 复核已选路径后调用一次。 | 从模块 `SendJettyPool` 取发送 Jetty 并预留共享 JFC credit；返回 `std::nullopt` 表示该路径当前拿不到容量，本次返回 `kUnavailable`，由可靠性运行时在下一次尝试中重新选路。返回无效 `Lease`（`!valid()`）时核心调用 `releaseUnused` 与 `abandonAttempt`。成功时必须保证 `pin` 保活宿主 attempt、`lane_context` 指向本次尝试的 lane 状态。 |
| `claimPost(const Candidate& path, const Lease& lease) -> bool` | 租约复核通过后、登记 token/调用 `post` 之前。 | 在**池锁内**重读池的当前 stop/error epoch，确认租约仍可 post；返回 false 则核心调用 `releaseUnused` 与 `abandonAttempt`，并结束本次请求。必须紧跟原生 post 之前执行，使故障后不会再 post。 |
| `releaseUnused(Lease lease)` | ① `tryLease` 返回了无效租约；② 取租后复查发现 stopping 或路径不再 eligible；③ `claimPost` 返回 false；④ `claimPost` 已通过但登记 token 前实例进入停止/失效竞态（token 分配失败）。 | 释放该租约已取得的全部模块预留（JFC credit、发送 Jetty 归还或退役、宿主 admission permit）。场景 ④ 中也必须释放「已 claim 但未 post」的资源。核心随后调用 `host.abandonAttempt(request)` 并结束本次 `submit`。 |
| `requestFence(AttemptToken token, const Lease& lease) -> bool` | 核心 `requestFence(token)` 判定需要 fence 且尚未请求过时调用。 | 安排原生 flush/drain 操作（TENT 为 `SendJettyPool::beginAsyncRetire`）。返回 `true` 表示已成功安排；返回 `false`（或抛异常）时核心清除 `fence_requested`，允许后续重试。**只有**原生 DMA 与完成责任全部结束、持有 provider 证明时，才可调用 `PooledReliability::onFence(token)`。 |

补充要求：

- 单路径规则：一次 `submit` 只处理一个已选物理路径；租约不足或门禁失败时本次结束，后续重选由可靠性运行时的新业务尝试负责。
- 宿主实现必须保证 `post` 的失败路径不产生「无法证明」的归还：provider 无法证明排空时，模块服务应保留租约并 fail-closed。
- 控制 marker 不得作为业务 `onCompletion` 上报；只上报真实业务 CQE。
- 上报的 `completed_length` 必须等于 `Request::length`；只有适配层依据已验证的原生契约设置了 `LengthPolicy::kSuccessImpliesFullLength` 才允许缺省长度。

---

## 6. `PooledReliability` 接口参考

`PooledReliability` 是线程安全的最终类（内部单把 `mutex_`）。一个实例维护自己的 `paths_` 表与 `attempts_` 表，通常对应一个池化域（每个 Context 池或每设备域由宿主决定），生命周期须覆盖所有未结算 token。

### 6.1 路径发布与已选路径提交

#### `bool publishPath(const PathPublication& path)`

- 拒绝条件（返回 `false`）：`id==0`、`generation==0`、`evidence_epoch==0`、`verified_physical==false`；实例处于 stopping；与已有发布相比 `generation` 更小，或 `generation` 相同且 `evidence_epoch` 不大于已有值。
- 接受后：`generation` 与 `evidence_epoch` 单调前进（同代际可用更高 `evidence_epoch` 重新发布健康状态，用于探测恢复）。
- **副作用**：若发布 `health==kFaulted`，同 `PathId` 的所有在途尝试标 `faulted=true`；若 `generation` 发生变化，同 `PathId` 上 `path_generation != 新 generation` 的在途尝试标 `faulted=true`（新目标代际绝不「治愈」旧在途 WR）。

#### `SubmitResult submit(const Candidate& selected_path, const Request& request, PooledLanePool& lane_pool, PooledHost& host)`

一次调用对应可靠性运行时已经选定的**一条物理路径、一个原生 WR**。池服务由适配层直接传入；核心不再遍历候选，也不在本次调用内重新选路。

1. `request.host_attempt_id == 0` → `kUnavailable`；已停止 → `kStopping`；路径未发布、故障或代际不匹配 → `kUnavailable`。
2. 调用 `lane_pool.tryLease(selected_path, request)`；返回 `std::nullopt` → 本次 `kUnavailable`（若期间停止则 `kStopping`）。返回无效租约 → `releaseUnused`、`host.abandonAttempt`，返回 `kUnavailable`。
3. 复查 `!stopping_ && eligible(selected_path)`；不满足 → 释放未用租约并回滚业务预留。
4. `lane_pool.claimPost(selected_path, lease)` 做最终门禁；返回 false → 同样释放和回滚。
5. 再次复查后分配 `AttemptToken`、登记尝试和 `lane_pool` 指针；登记失败 → 释放和回滚。
6. 在核心锁外调用 `host.post(token, selected_path, request, lease)`，记录受理三态；抛异常按 `kUnknown` 处理。
7. 返回 `SubmitResult{kSubmitted, token, selected_path.id}`。

**`kSubmitted` 只表示 `post` 已被调用**，包括返回 `kNotAccepted`/`kUnknown` 或抛出；该尝试仍须按 token 结算。token 登记先于 `post`，可接住内联 CQE。失败后的重新选路由可靠性运行时另起业务尝试处理。

### 6.2 完成与故障证据

#### `void onCompletion(AttemptToken token, bool success, std::optional<uint64_t> completed_length)`

- 由 JFC 唯一 poll 所有者在业务 CQE 到达时调用。
- token 未知（已结算/被移除）→ `lateCompletions()` 加一，无其他效果。宿主必须把迟到 CQE 继续路由到原生池的 tombstone/quarantine 路径。
- 第一次完成记录 `success` 与 `completed_length`；后续重复完成只累加 `completions` 计数（不覆盖结果），`completions > 1` 视为矛盾/重复证据，需要 fence。

#### `void onHandlerEnter(AttemptToken token)` / `void onHandlerExit(AttemptToken token)`

- 标记当前尝试正在被业务完成处理分支使用（`handlers` 计数 +1/-1）。
- `handlers != 0` 时 `tryFinalize` 返回 `std::nullopt`，防止租约在回调栈仍访问可复用状态时被归还。
- 宿主应在派发业务完成回调前 `onHandlerEnter`，返回后 `onHandlerExit`（建议用 RAII 保证配对）；控制 marker 不要包进来。

#### `void reportFault(AttemptToken token)`

- 将指定尝试标记 `faulted=true`：后续即使成功也不会 `kReturn`，并按需触发 fence；token 不存在时无操作。
- 路径级故障通常由 `publishPath(faulted)` 统一打标，此接口供宿主对单次尝试报告局部故障证据。

#### `void onFence(AttemptToken token)`

- 标记 `fenced=true`。只在宿主已用 provider 证明本次尝试的原生 DMA 与完成责任全部结束后调用。
- 未知 token 无操作；不区分是否曾 `requestFence`（宿主也可在原生证据已存在时直接调用）。

### 6.3 Fence 判定

#### `bool needsFence(AttemptToken token) const`

判定顺序（`needsFenceLocked`）：

| 状态 | 结果 |
| --- | --- |
| 未知 token / `post` 尚未返回 / 已 `fenced` | `false` |
| `acceptance==kNotAccepted && completions==0` | `false`（证明零受理且无 WR 在途） |
| `acceptance==kAccepted && completions==1` | `false`（已有唯一真实 CQE） |
| `acceptance==kUnknown` | `true` |
| `acceptance==kNotAccepted && completions>=1` | `true`（矛盾证据） |
| `acceptance==kAccepted && completions==0` | `faulted` 或 `stopping_` 时为 `true`，否则 `false`（继续等 CQE） |
| `acceptance==kAccepted && completions>1` | `true`（重复/矛盾 CQE） |

#### `bool requestFence(AttemptToken token)`

- token 不存在、已请求过（`fence_requested`）、或当前 `needsFence` 为 false → 返回 `false` 且不调用宿主。
- 置 `fence_requested=true`，复制租约后在锁外调用该尝试记录的 `lane_pool->requestFence(token, lease)`。
- 池服务返回 `false`（或抛异常）且此刻尚未 `fenced` → 清除 `fence_requested` 以便重试，返回 `false`。
- 返回池服务是否成功安排的布尔值。池服务可在 `requestFence` 内同步调用 `onFence`。

### 6.4 结算

#### `std::optional<Settlement> tryFinalize(AttemptToken token, bool pool_open)`

- 返回 `std::nullopt` 的条件：token 不存在；`post_returned == false`；`handlers != 0`；或落入下表「需 fenced」分支而 `fenced == false`。
- 返回 `Settlement` 时该 token 已从核心表移除，宿主必须**恰好应用一次**。

裁决表（前提：`post_returned==true` 且 `handlers==0`）：

| 证据 | 执行结论 `execution` | `responsibility_ended` | `lease_disposition` |
| --- | --- | --- | --- |
| `kNotAccepted` 且 `completions==0` | `kNotExecuted` | `true` | `kReturn`（当且仅当 `!faulted && pool_open && !stopping_`），否则 `kRetire` |
| `kAccepted` 且 `completions==1`，且 `success` 且（`completed_length` 存在并等于 `request.length`，或缺失长度但 `length_policy==kSuccessImpliesFullLength`） | `kSucceeded` | `true` | `kReturn`（当且仅当 `!faulted && pool_open && !stopping_`），否则 `kRetire` |
| `kAccepted` 且 `completions==1`，但失败或长度不符 | `kFailed` | `true` | `kRetire` |
| 其他：`kUnknown` 受理；或 `kNotAccepted` 却有 CQE；或 `kAccepted` 有 0 个 CQE；或重复/矛盾 CQE | `kUnknown`（**必须先 `fenced`**，否则返回 `nullopt`） | `true` | `kRetire` |

补充：

- `pool_open` 是宿主给的池快照。核心返回 `kReturn` 只是**条件性**通过；宿主在应用 `kReturn` 时必须持池锁重新检查本池的 stop/error epoch，若已失效则改为退役该成员。
- `kReturn` 的前提是 `!faulted && pool_open && !stopping_`：任一不成立都只能退役。

### 6.5 停止、退出与观测

#### `void beginStop()`

- 幂等。置 `stopping_=true`；此后 `publishPath` 返回 `false`、`submit` 返回 `kStopping`；所有未结算尝试不再能获得 `kReturn`；对 `kAccepted && completions==0` 的尝试 `needsFence` 变为 `true`。
- 不主动取消/排空在途 WR；已有证据仍通过 `onCompletion` / `onFence` / `tryFinalize` 结算。

#### `std::vector<AttemptToken> openAttempts() const`

- 返回当前未结算的 token 列表（无序）。退出流程：`beginStop` → 继续 poll 与推进 fence/结算 → 直到 `openAttempts()` 为空，才可销毁 Context、JFC、poller、回调和借用的缓冲区。

#### `uint64_t lateCompletions() const`

- 对未知 token 调用 `onCompletion` 的累计次数（用于发现结算后迟到 CQE / 重复投递）。

---

## 7. 宿主接入要求与三类宿主映射

### 7.1 通用宿主实现清单

1. **路径身份与发布**：适配层承接已校验的物理路径与对端身份后，用稳定 `PathId`、非零 `generation`、单调 `evidence_epoch` 发布 `PathPublication`；未校验物理路径必须被拒绝；探测恢复可发布更新纪元后的 `kEligible`。在 TENT 中这一步由 `reliable_dev` 内部的 `PooledPlane` 完成（路径来自模块 `UbWorkers`/`PathRegistry`/probe，非 TENT 外层 runtime）；YLT / SPDK 的适配层需自行验证并发布。
2. **已选路径提交**：各宿主的可靠性运行时先为每个原生发送 WR 选定一条允许的物理路径；适配层构造一个 `Request` 和对应 `Candidate`，把池服务直接传给 `submit`。核心复核路径身份、健康和代际，不在本次调用内切换路径。
3. **池租约与门禁**：模块 `JettyLaneService` 在 `tryLease` 中取发送 Jetty 与共享 JFC credit，在 `claimPost` 中于池锁下复核 error/stop epoch，并在 `Lease::pin` 中保活宿主 attempt。
4. **提交与完成**：`post` 返回精确的 `kAccepted`/`kNotAccepted`/`kUnknown`；`kNotAccepted` 只在有零原生受理证明时使用；对真实业务 CQE 按 `onHandlerEnter` → `onCompletion` → `onHandlerExit` 上报；控制 marker 不上报。
5. **排空与退出**：对 `needsFence` 的 token 调 `requestFence`，拿到 provider 证明后才 `onFence`；`tryFinalize` 返回后应用处置并只释放一次配额/credit；`beginStop` 后持续推进直到 `openAttempts()` 为空。

### 7.2 宿主差异表

| 宿主 | `Request` / `post` 形态 | 必需适配工作 | 约束/备注 |
| --- | --- | --- | --- |
| **TENT** | 一个 UB 分片 WR；`UrmaAdapter` 提交 READ/WRITE，`UbWorkers` 分发 CQE。TENT 上层只看到 `reliable_dev` 虚拟设备。 | 由 `reliable_dev` 内部的 `PooledPlane`（`UbWorkers` 持有，源码由 `ub_reliability_pooled_runtime` 编译在 `ub-reliability/src/pooled_plane.cpp`）实现 `post`/`abandonAttempt`：把已选物理 `UbPostPath` 发布给核心，直接传入 `JettyLaneService`，构造并提交 READ/WRITE，应用 `Settlement`；额度/outstanding/K 槽、`SendJettyPool` 租约、共享 JFC credit、claim、`JettyDrainController` 排空由模块 `JettyLaneService` 实现；`DeviceHost`（ControlService/SegmentManager）、`Topology`/`SegmentDesc`/`Config` 适配器与 bootstrap RPC 留在 `tent_xport_ub`。 | TENT 池化生产分支经 `core.submit(...)` 进入核心，结算通过 `Settlement` 应用；RC / 非池化 RM 仍走旧门控。 |
| **YLT（Yalanting URMA RPC）** | 业务侧只向 `reliable_dev` 提交 SEND 请求；socket/协程仍是请求完成的所有者。 | 设备内部先选定一条物理路径；适配层提供 SEND 可用的池 profile、接收 credit 与对端 bootstrap，把路径和池服务传给内部 `submit`；映射 provider 受理状态与 CQE；在结算完成前保持协程与缓冲区存活。 | SEND 接收侧资源归宿主；必须先验证发送 Jetty 的绑定、连接内顺序与排空满足池契约，再接入池化。适配代码放在 `FindYLT.cmake` 对应的传输侧。 |
| **SPDK（NVMe/URMA）** | 业务侧只向 `reliable_dev` 提交 NVMe 命令；qpair/poll group 拥有回调线程。 | 设备内部先选定一条物理路径；在 SPDK URMA 传输边界接入，提供经过验证的逐命令受理与 fence 契约，把路径及对应池服务传给内部 `submit`，将 qpair 原生资源映射为 `Lease`。 | Store 的 `SpdkInitiator` 包装无法仅凭命令返回码推断 Jetty 所有权或安全退役；capsule/abort/qpair 退出/内存域保活继续由 SPDK 管理；对 C 调用方可加窄 C 包装。 |

### 7.3 适配器骨架示例

```cpp
// Module side: reuse ub_reliability::JettyLaneService (or an equivalent
// PooledLanePool implementation for another transport's native lane).
// Host side posts the native WR and rolls back host business reservations.
struct MyHost final : PooledHost {
    PooledReliability& core;
    JettyLaneService lane;

    PostAcceptance post(AttemptToken token, const Candidate& path,
                        const Request& req, const Lease& lease) override {
        auto r = nativePost(lease, req, token); // 内联 CQE 时直接 core.onCompletion(token, ...)
        return r.proven_zero ? PostAcceptance::kNotAccepted
             : r.accepted   ? PostAcceptance::kAccepted
                            : PostAcceptance::kUnknown;
    }

    void abandonAttempt(const Request& req) override {
        releaseHostQuotaAndDefer(req);       // 只回滚宿主业务预留
    }
};

// The reliability runtime has already selected one physical path.
auto result = core.submit(selected_path, request, host.lane, host);
```

---

## 8. 边界场景与不变量

| 场景 | 核心行为 | 宿主责任 |
| --- | --- | --- |
| CQE 早于 `post` 返回（内联或并发） | token 已登记，`onCompletion` 正常记账；`post` 返回前 `tryFinalize` 返回 `nullopt` | 允许在 `post` 内调用 `onCompletion`；不要提前 finalize |
| `post` 抛出异常 | 受理按 `kUnknown` 记录，`post_returned=true`，`submit` 仍返回 `kSubmitted` | 通过 `needsFence`/`requestFence` 排空后 `onFence`，再 `tryFinalize` 得 `kUnknown`/`kRetire` |
| 选路后、post 前路径故障 | `publishPath(kFaulted)` 标在途 `faulted`；取租后复查不复用该候选并 `releaseUnused` | 不在故障 epoch 上继续 post |
| 目标代际变化 | 旧代际在途尝试标 `faulted`；旧代际候选被过滤；新代际需重新选路 | 使用新 generation 构造候选 |
| 成功 CQE 但长度缺失且策略为 `kRequireExact` | `kFailed` + `kRetire`（不会 `kReturn`） | 仅在原生契约证明整条完成时才设 `kSuccessImpliesFullLength` |
| 重复 / 矛盾 CQE | `completions>1` 或 `kNotAccepted` 却有 CQE → 需 fence → `kUnknown`/`kRetire` | 核对是否上错了控制 marker；可在 `reportFault` 辅助 |
| 结算后迟到 CQE | `lateCompletions` 递增，不改变任何租约 | 继续走原生池 tombstone/quarantine，不得直接复用资源 |
| 回调处理中尝试 finalize | `handlers != 0` → `nullopt` | `onHandlerExit` 后再 finalize |
| 停止期间仍有在途 | `beginStop` 后不接受新提交、不再 `kReturn`；需要时强制 fence | 循环推进 `openAttempts` 的 poll/fence/finalize 直到为空 |
| `requestFence` 调度失败 | 清除 `fence_requested`，允许重试 | 返回 false 后稍后再次调用 `requestFence` |
| provider 无法证明排空 | 核心保持在途（`tryFinalize` 持续 `nullopt`） | fail-closed：保留租约与缓冲区，不归还、不销毁依赖 |

---

## 9. 验证与覆盖

现有 `mooncake-transfer-engine/ub-reliability/tests/pooled_host_api_test.cpp` 以 `FakeHost` 覆盖：

| 测试 | 覆盖契约 |
| --- | --- |
| `testPhysicalGateAndSelectedPath` | 未校验物理路径拒绝、仅处理传入的已选路径、`tryLease` 拒绝即结束本次提交、内联 CQE、成功 `kReturn` |
| `testUnknownAndStopRequireFence` | `kUnknown` 需 fence、fence 前 finalize 被拒、`beginStop` 后 `openAttempts`/`kStopping`、`requestFence`、`kUnknown` + `kRetire`、迟到 CQE 计数 |
| `testContradictionAndDuplicate` | `kNotAccepted` 却收到 CQE、重复 CQE 均强制 fence 并退役 |
| `testRollbackAndPathFault` | 零受理回滚 `kNotExecuted` + `kReturn`；故障发布后成功也退役；新代际需新 generation 候选 |
| `testFaultBetweenSelectionAndPost` | `tryLease` 期间发布故障 → 不再 post、`releaseUnused`、返回 `kUnavailable` |
| `testFenceRetryAndHandlerLifetime` | `requestFence` 失败重试、`handlers` 计数阻塞 finalize、fence 后 `kRetire` |
| `testUnreportedLengthNeedsProviderProof` | 缺省策略下缺长度 → `kFailed`/`kRetire`；`kSuccessImpliesFullLength` 下 → `kSucceeded`/`kReturn` |
| `testClaimFailureReleasesSelectedLane` | 取得租约后 `claimPost` 返回 false → `releaseUnused` + `abandonAttempt` + `kUnavailable` |

除单测外，各宿主正式上线前还需要各自的原生集成验证（TENT 真实/模拟 URMA 数据通路；YLT SEND 顺序与协程保活；SPDK qpair 包装与联调），这些不在便携目标范围内。

---

## 10. 现状与待办

1. **TENT**：池化提交、完成和退役主链已接入 `PooledReliability` + `JettyLaneService` + `PooledPlane`；TENT 对外仍只暴露 `reliable_dev` 虚拟设备，`PooledPlane` 位于 `reliable_dev` 内部（`UbWorkers` 持有）负责把选定物理路径交给核心并执行原生 post。PooledPlane、ready-path 选择、路径注册表与探测状态机已由 `ub_reliability_pooled_runtime` 独立编译；混合的 Device/Workers 其余部分与 bootstrap 由 `ub_reliability_device` 编译，`tent_ub_runtime` 仅保留兼容目标名；原有真实 URMA/BONDP adapter（`tent/src/transport/ub/urma_adapter.cpp`，`RealUrmaAdapter : BondingUrmaAdapter`）由 `tent_ub_native_adapter` 编译，BONDP 逻辑未改。旧的 RC、非池化 RM 和 bonding 分支仍在混合 runtime 中；TENT 兼容头 `urma_adapter.h` 仍在模块目录，后续可继续清理兼容边界。需要在真实/模拟 URMA 环境复测池化路径和既有 bonding 路径。
2. **YLT / SPDK**：可直接实现 `PooledHost` 并链接 `ub_reliability_portable`。池实现头文件的 provider 契约已拆为 `mooncake::ub_reliability::provider::UrmaAdapter`（`provider_adapter.h`），TENT bonding 扩展不在其包含闭包内；YLT / SPDK 需实现各自 provider adapter（报告 `ProviderContract` 并在需要异步排空时通过 `checkPooledAsyncDrainContract`），补齐 §7.2 的受理、CQE、排空证据及资源保活，并做原生联调。现阶段不能仅凭公共库链接宣称完成接入。另：池头文件自身的类型命名空间与 include guard 仍沿用 `mooncake::tent::ub` / `TENT_*` 旧名（见 §2.1），属后续命名清理项，不影响 provider 依赖边界。
3. 接口本身的演进：本头文件为宿主无关契约，新增字段或语义变更需同时评审 TENT、YLT、SPDK 三方适配；`PooledReliability` 的线程模型、`Settlement` 一次性语义、`tryFinalize` 的 `pool_open` 复核规则，以及取得租约后失败即 `abandonAttempt` 结束请求的语义属于不可破坏的不变量。
