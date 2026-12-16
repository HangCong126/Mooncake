# 非 bonding 池化可靠性模块接入接口

本文面向 TENT、YLT、SPDK 的传输适配开发者，只讨论**已验证的物理路径上的池化发送**。业务侧应只向 `reliable_dev` 提交请求；下文的 `PooledHost`、`PooledReliability::submit` 是设备内部接口，不应暴露给三方业务调用者。TENT 已接入该虚拟设备；YLT、SPDK 的设备适配尚未实现。RC、非池化 RM 和 BONDP 不走本文接口。

## 流程图：模块结构与实现边界

```mermaid
flowchart TB
    T["TENT 业务调用者"]
    Y["YLT 业务调用者<br/>待接入"]
    S["SPDK 业务调用者<br/>待接入"]
    subgraph M["ub-reliability 模块"]
        V["reliable_dev：设备入口<br/>ub_reliability_device"]
        R["设备内部选路<br/>UbWorkers · PathRegistry · probe"]
        H["内部 PooledHost 适配层<br/>PooledPlane"]
        C["PooledReliability<br/>路径与尝试证据 · 一次性结算"]
        L["JettyLaneService：实现 PooledLanePool<br/>租约 · claim · 排空"]
        P["SendJettyPool · JFC credit<br/>JettyDrainController"]
        C -->|"调用池回调"| L
        L --> P
    end

    N["宿主原生 provider 适配器<br/>provider::UrmaAdapter 或等价实现"]
    T --> V
    Y --> V
    S --> V
    V --> R
    R -->|"已选物理路径"| H
    H -->|"发布路径 · 提交 · 上报 CQE/故障"| C
    C -->|"post · abandonAttempt"| H
    H -->|"构造/提交原生 WR"| N
    P -->|"创建/回收 Jetty · 排空"| N
```

三方业务调用者都应只看到虚拟设备 `reliable_dev`；**选路在设备内部完成**。`PooledPlane` 把选定路径和模块池服务一起传给公共核心，再执行原生 post。公共核心由 `ub_reliability_portable` 提供，模块池服务由 `ub_reliability_pool` 提供。TENT 已有宿主可见的 `Device` 接口；YLT、SPDK 尚需各自接入同等设备入口。TENT 的 BONDP 实现编译在 `tent_ub_native_adapter`，不属于公共池目标。

这里的 `Candidate` 是 `reliable_dev` **内部物理路径**的 `PathId` 与代际，不是虚拟设备 `reliable_dev` 本身。TENT 上层不会构造或传递这个 `Candidate`。

TENT 的选路入口位于 `reliable_dev` 内部的 `UbWorkers`；ready-path 选择代码和 `PathRegistry` 由模块池化目标编译，`Device`/`Workers` 的其余实现由 `ub_reliability_device` 编译。YLT、SPDK 接入时也应让设备内部的可靠性运行时选定物理路径，业务调用者不传 `Candidate` 或 `PooledLanePool`。公共 `PooledReliability` 复核内部已选路径并管理本次 WR 的租约、受理证据和结算。

**当前构建归属**：`ub_reliability_device` 是完整设备静态库，链接 `ub_reliability_pooled_runtime`、`ub_reliability_pool` 和 `ub_reliability_portable`；独立链接测试不使用 TENT 目标。TENT 的 `tent_ub_runtime` 只保留兼容目标名，原生 BONDP adapter 仍在 `tent_ub_native_adapter`。为压低与 `sy-supercache-snapshot-1113` 的冲突，`Device`/`Workers` 等混合源文件暂留 `tent/src/transport/ub/`，但由模块目标编译；其中旧的 RC、非池化 RM 和 bonding 分支没有改动。旧命名空间和 YLT/SPDK 原生 provider 适配仍待处理；独立链接成功不等于三方接入已经完成。

## 顺序图：TENT 的一次发送尝试

```mermaid
sequenceDiagram
    autonumber
    participant T as TENT 上层
    participant R as reliable_dev 内部选路
    participant H as PooledPlane：PooledHost
    participant C as PooledReliability
    participant L as PooledLanePool
    participant N as 原生 provider

    T->>R: 把业务 slice 交给 reliable_dev
    R->>R: 检查就绪路径、探测健康、配额与负载
    R->>H: 选定物理 UbPostPath
    H->>C: publishPath(已选物理路径与健康状态)
    H->>C: submit(selected_path, request, lane_service, host)
    C->>L: tryLease(selected_path, request)
    L-->>C: Lease
    C->>L: claimPost(selected_path, lease)
    L-->>C: 可提交
    Note over C: 登记 AttemptToken，先于原生 post
    C->>H: post(token, selected_path, request, lease)
    H->>N: 提交一个原生 WR
    N-->>H: 受理证据
    H-->>C: PostAcceptance
    C-->>H: SubmitResult(kSubmitted, token)

    alt 收到真实业务 CQE
        N-->>H: CQE(token, status, length)
        H->>C: onHandlerEnter(token)
        H->>C: onCompletion(token, success, length)
        H->>C: onHandlerExit(token)
    else 受理不明、故障或退出时仍有未完成 WR
        H->>C: needsFence(token) / requestFence(token)
        C->>L: requestFence(token, lease)
        L->>N: 异步排空
        N-->>L: DMA 与完成责任已结束的证明
        L->>C: onFence(token)
    end

    H->>C: tryFinalize(token, pool_open)
    C-->>H: Settlement 或暂不可结算
    Note over H: 恰好应用一次 Settlement；按要求归还或退役 lane
```

`submit` 只处理一条已选物理路径。若路径不合格或池暂时无法提供租约，本次返回 `kUnavailable`；取得租约后若复核失败，核心调用 `releaseUnused`、`abandonAttempt` 并结束本次提交。重新选路由 `reliable_dev` 的下一次业务尝试处理。`post` 被调用后，即使受理结果为 `kNotAccepted` 或 `kUnknown`，也由返回的 token 继续结算。

## 接口总表

“实现”表示接入方要写代码；“调用”表示接口由模块实现，接入方负责在正确时机调用；“模块提供”表示复用 `ub_reliability_pool` 时无需重写。

| 序号 | 接口 | 接入方动作 | 用途 |
| --- | --- | --- | --- |
| I01 | `PooledHost::post` | 实现 | 构造并提交一个原生 WR，返回受理证据 |
| I02 | `PooledHost::abandonAttempt` | 实现 | 未 post 时回滚宿主业务预留 |
| I03 | `PooledLanePool::tryLease` | 模块提供 | 取得发送 Jetty、JFC credit 与保活租约 |
| I04 | `PooledLanePool::claimPost` | 模块提供 | 原生 post 前做最终门禁 |
| I05 | `PooledLanePool::releaseUnused` | 模块提供 | 归还未 post 的租约 |
| I06 | `PooledLanePool::requestFence` | 模块提供 | 调度有原生证明的异步排空 |
| I07 | `PooledReliability::publishPath` | 调用 | 发布路径身份、代际与健康状态 |
| I08 | `PooledReliability::submit` | 调用 | 提交一条已选路径与对应池服务，取得 token |
| I09 | `PooledReliability::onHandlerEnter` | 调用 | 标记完成处理开始 |
| I10 | `PooledReliability::onHandlerExit` | 调用 | 标记完成处理结束 |
| I11 | `PooledReliability::onCompletion` | 调用 | 上报真实业务 CQE |
| I12 | `PooledReliability::reportFault` | 按需调用 | 上报单次尝试的局部故障 |
| I13 | `PooledReliability::needsFence` | 调用 | 查询是否还需要原生排空证明 |
| I14 | `PooledReliability::requestFence` | 调用 | 令模块 lane 服务调度排空 |
| I15 | `PooledReliability::onFence` | 有证明后调用 | 上报原生责任已经结束 |
| I16 | `PooledReliability::tryFinalize` | 调用 | 取得一次性结算结果 |
| I17 | `PooledReliability::beginStop` | 调用 | 停止接收新尝试 |
| I18 | `PooledReliability::openAttempts` | 调用 | 退出时枚举尚未结算的 token |
| I19 | `PooledReliability::lateCompletions` | 按需调用 | 观测未知或迟到的 CQE |
| I20 | `provider::UrmaAdapter` | 复用模块池时实现 | 对接本宿主的原生资源、post、poll 与排空证据 |

**接入工作**：YLT、SPDK 的业务侧接入 `reliable_dev` 设备入口；设备内部适配层负责选物理路径、实现 `PooledHost::post`/`abandonAttempt`、资源保活与核心调用链，并把路径和池服务传给内部 `submit`。复用模块现有 Jetty 池时，实现 provider adapter 并绑定 `JettyLaneService`；池回调已由模块实现。若原生 lane 与 Jetty 池不兼容，须自行提供满足同一契约的 `PooledLanePool`。TENT 的 BONDP 扩展不进入公共池接口。

## 接口逐项说明

以下类型除 I20 外均声明在 `ub_reliability/pooled_host_api.h` 的 `mooncake::ub_reliability` 命名空间；I20 声明在 `ub_reliability/provider_adapter.h` 的 `mooncake::ub_reliability::provider` 命名空间。

### I01 `PooledHost::post`（宿主实现）

`PostAcceptance post(AttemptToken token, const Candidate& path, const Request& request, const Lease& lease)`：在已登记 token、通过最终 claim 后，构造并提交**一个**原生 WR。`kAccepted` 需要受理证明，`kNotAccepted` 需要零受理证明，其余情况返回 `kUnknown`。允许原生 CQE 在此方法返回前内联到达并调用 I11；应避免抛异常，核心会把异常视为受理不明并要求排空证明。宿主持有 WR、缓冲区及业务记录直到 I16 的结算被应用。

### I02 `PooledHost::abandonAttempt`（宿主实现）

`void abandonAttempt(const Request& request)`：租约已由核心调用 I05 释放且没有执行原生 post 时，回滚业务配额、outstanding、任务许可等请求级预留，并安排业务 defer、取消或重试。不可再次释放模块 lane；回调后本次 `submit` 结束，重试必须创建新的业务尝试。

### I03 `PooledLanePool::tryLease`（模块提供）

`std::optional<Lease> tryLease(const Candidate& path, const Request& request)`：从池中取得发送 Jetty 和共享 JFC credit。`std::nullopt` 表示容量不足或暂不可用，本次提交返回 `kUnavailable`，由可靠性运行时在后续尝试中重新选路；非空但无效的租约会触发 I05 与 I02。有效 `Lease` 的 `pin`、`context_incarnation`、`lane_generation` 必须非空/非零，`pin` 保活宿主上下文。

### I04 `PooledLanePool::claimPost`（模块提供）

`bool claimPost(const Candidate& path, const Lease& lease)`：原生 post 前在池同步边界复查 stop、成员代际及故障 epoch。返回 `false` 时核心调用 I05、I02 并结束本次提交；此时不得 post。

### I05 `PooledLanePool::releaseUnused`（模块提供）

`void releaseUnused(Lease lease)`：回滚已经取得但未 post 的池资源，包括 Jetty 租约、JFC credit 和 lane 服务持有的许可。即使 I04 已成功、随后因停止竞态未能登记 token，也必须能完整回滚。

### I06 `PooledLanePool::requestFence`（模块提供）

`bool requestFence(AttemptToken token, const Lease& lease)`：安排异步排空；返回 `true` 仅表示**已安排**，不等于排空完成。返回 `false` 时核心允许稍后重试。只有 provider 证明该 lane 的 DMA 与完成责任均已结束，才能调用 I15。

### I07 `PooledReliability::publishPath`（宿主调用）

`bool publishPath(const PathPublication& path)`：负责选路的可靠性运行时先核验物理设备、对端身份和路径健康，再由适配层发布稳定 `PathId`、非零 `generation`、递增的 `evidence_epoch` 及 `verified_physical=true`。TENT 中这是 `UbWorkers`/probe 选路后由 `PooledPlane` 完成的内部步骤。未校验、旧代际或过期证据会被拒绝；`kFaulted` 会标记该路径在途尝试，新代际不会恢复旧代际在途 WR。不要把 bonding 聚合设备作为物理候选发布。

### I08 `PooledReliability::submit`（宿主调用）

`SubmitResult submit(const Candidate& selected_path, const Request& request, PooledLanePool& lane_pool, PooledHost& host)`：选路层提供一条物理路径后，每个原生 WR 创建一个 `Request`，`host_attempt_id` 必须非零并标识本次尝试。核心复核该路径的健康与代际，调用池服务的 `tryLease`、`claimPost`，登记 token 后调用宿主的 `post`。当前由 `reliable_dev` 内部的 `PooledPlane` 传入已选路径和 `JettyLaneService`；TENT 上层不接触它们。`kSubmitted` 表示已经进入 token 结算链，**不表示原生 post 成功或业务完成**；即使 `post` 返回 `kNotAccepted` 也应推进结算。`kUnavailable` 与 `kStopping` 表示本次未进入 post，业务重试需另起尝试处理。

### I09 `PooledReliability::onHandlerEnter`（宿主调用）

`void onHandlerEnter(AttemptToken token)`：处理真实业务完成回调前标记进入。它阻止 I16 在回调仍访问租约或缓冲区时归还资源；控制 marker 不应进入此链。

### I10 `PooledReliability::onHandlerExit`（宿主调用）

`void onHandlerExit(AttemptToken token)`：完成处理分支退出时与 I09 配对，建议用 RAII 保证异常或早退时也执行。计数未归零时 I16 返回空。

### I11 `PooledReliability::onCompletion`（宿主调用）

`void onCompletion(AttemptToken token, bool success, std::optional<uint64_t> completed_length)`：只上报真实业务 CQE，不上报 token 为 0 的 flush/control marker。若 provider 不给长度，仅在其契约确实证明成功即全长时，把 `Request::length_policy` 设为 `kSuccessImpliesFullLength`；否则应提供精确长度。重复 CQE 是矛盾证据，需要 I15 的 fence 才能安全结算。

### I12 `PooledReliability::reportFault`（宿主按需调用）

`void reportFault(AttemptToken token)`：标记单次尝试的局部故障，阻止租约归还。路径级故障应通过 I07 发布 `kFaulted`，由核心统一影响同一路径的在途 token。

### I13 `PooledReliability::needsFence`（宿主调用）

`bool needsFence(AttemptToken token) const`：查询现有受理、CQE、故障与停止证据是否还不足以安全结束原生责任。未知受理、矛盾/重复 CQE，以及故障或退出时仍未完成的已受理 WR，需推进 I14；不要把 `false` 理解成可以跳过 I16。

### I14 `PooledReliability::requestFence`（宿主调用）

`bool requestFence(AttemptToken token)`：核心在锁外调用该 token 记录的池服务 `requestFence`。`false` 可能表示当前不需要、已经请求过、或安排失败；安排失败后可重试。

### I15 `PooledReliability::onFence`（拿到证明后调用）

`void onFence(AttemptToken token)`：provider 确认不再有 DMA 和完成责任后上报；可由模块 lane 服务在异步排空回调中调用。不能仅凭超时、已发起 flush 或 `requestFence` 返回 `true` 就调用。

### I16 `PooledReliability::tryFinalize`（宿主调用）

`std::optional<Settlement> tryFinalize(AttemptToken token, bool pool_open)`：证据未齐、post 尚未返回或完成处理仍在执行时返回空。非空结果会移除 token，宿主必须恰好应用一次：按 `execution` 决定业务结果，按 `lease_disposition` 归还或退役 lane，随后释放缓冲区与业务预留。`pool_open` 只是快照；应用 `kReturn` 时还须在池锁下重查 stop/error epoch，失效则改为退役。

### I17 `PooledReliability::beginStop`（宿主调用）

`void beginStop()`：拒绝新路径发布和新尝试，并禁止在途租约再归还。它不自动完成排空；退出流程仍须继续 poll、fence 和结算。

### I18 `PooledReliability::openAttempts`（宿主调用）

`std::vector<AttemptToken> openAttempts() const`：枚举尚未结算的 token。退出时先 I17，再持续处理 CQE、I13～I16，直至列表为空，之后才能销毁 pool、poller、provider、回调和缓冲区所有者。

### I19 `PooledReliability::lateCompletions`（宿主按需调用）

`uint64_t lateCompletions() const`：统计对未知或已结算 token 上报的 CQE。它是诊断指标；迟到 CQE 的原生资源处置仍需宿主池的 tombstone/quarantine 路径承担。

### I20 `provider::UrmaAdapter`（复用模块池时实现）

`provider_adapter.h` 提供 provider 中立的 `UrmaAdapter`、句柄、`WorkRequest`、`Completion`、`PostOutcome` 等类型。实现者至少要覆盖其**纯虚方法**；按职责分组如下，准确签名以头文件为准：

| 分组 | 纯虚方法 | 接入要求 |
| --- | --- | --- |
| 能力与生命周期 | `available`、`nativeApiVersion`、`nativeSegmentDescriptorSize`、`initialize`、`shutdown`、`discoverDevices` | 返回真实设备与 ABI 信息；失败不能伪装成可用 |
| Context/JFC | `openContext`、`closeContext`、`createJfc`、`deleteJfc` | 原生对象由 adapter 管理；删除失败时保留句柄供重试 |
| 内存与 Jetty | `registerLocalSegment`、`unregisterLocalSegment`、`importRemoteSegment`、`unimportRemoteSegment`、`createJetty`、`deleteJetty`、`bindJetty`、`unbindJetty`、`resetJetty` | 保持注册内存与在途 WR 的生命周期；不得在 DMA 未结束时回收 |
| 数据与完成 | `post`（`vector<WorkRequest>` 版本）、`poll`、`quiesceJetty` | 精确报告已受理数量、真实 CQE 与同步排空证据 |
| 原生句柄 | `Context`、`Jfc`、`LocalSegment`、`RemoteSegment`、`Jetty`，按需 `RemoteTarget` | 为返回的各类句柄实现 `valid()` 和该类型声明的身份、描述符、事件 FD 等纯虚访问方法；失败释放时保留句柄供重试 |

生产池化模式还必须提供实际可验证的 `providerContract()`，并实现异步排空相关的 `modifyJettyError`、`classifyEntityMarker`、`flushJettyOnce`、`finishDrain`；默认实现会失败关闭，`checkPooledAsyncDrainContract` 不通过时不可启用该模式。使用 RM 目标的宿主还需实现 `importRemoteTarget`/`unimportRemoteTarget` 和对应的 RM `post` 或 `postDetailed`；`postOne` 有单 WR 默认转发实现，可按原生语义覆盖。必须正确分类 `PostAcceptance`。`normalizeCompletionLength` 必须遵守报告的长度语义；能区分删除结果时实现 `deleteJettyWithOutcome`。需要导出本地 Jetty 描述符时实现 `exportJettyContext`。这些方法可能由 post、poll、后台排空和退出线程并发调用，必须保证句柄生命周期与线程安全。

TENT 专有的 `BondingOptions`、`BondingUrmaAdapter` 和 `configureBonding` 位于 `ub_reliability/urma_adapter.h`，不是 I20 的公共池契约；YLT/SPDK 接入不需要实现它们。

## 接入前核对

1. 每个候选都是已校验的物理、非 bonding 路径；路径代际和证据纪元能随故障、恢复和重建更新。
2. 每次 `submit` 对应一个原生发送 WR；宿主保活 `host_cookie`、缓冲区、对端描述符与回调对象直到结算。
3. provider 能区分已受理、零受理和未知受理，并能为未知情况提供可验证的排空证明；证明不足时保留资源，不擅自归还。
4. 业务 CQE、控制 marker、重复或迟到 CQE 有不同路由；关闭时 `openAttempts()` 归零后才销毁原生资源。

更细的状态裁决表、边界场景和 TENT 实现映射见[现有接口参考](ub-reliability-pooled-host-api.md)。
