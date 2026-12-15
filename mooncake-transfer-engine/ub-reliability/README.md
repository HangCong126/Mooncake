# Physical pooled UB host interface

`include/ub_reliability/pooled_host_api.h` is the common C++ entry for a
physical, non-bonding, pooled **send** path. `ub_reliability_portable` builds it
without TENT, YLT, SPDK, JSON, RPC or native URMA headers. The interface is
usable by the three hosts through their own `PooledHost` implementations;
the pooled send lane itself (Jetty pool lease, shared-JFC credit, post-right
claim and provider-verifiable async drain) is a module capability exposed via
`PooledLanePool` and implemented by `JettyLaneService`.

The module owns three build layers. `ub_reliability_portable` holds the
`PooledReliability` host contract plus `Status` (`ub_reliability/status.h`,
with `mooncake::tent::Status` kept as a compatibility alias). The reusable
`ub_reliability_pool` target holds `SendJettyPool`, `JfcCreditLedger`,
`JettyDrainController`, `JettyLaneService` and the URMA provider adapter; its
public headers include no `tent/*` header and it does not link `tent_common`,
so YLT and SPDK hosts can link it directly. The full `ub_reliability` target
adds the device, workers, pooled plane (`pooled_plane.{h,cpp}`), probe and
bootstrap implementation; it includes no `tent/*` header and links only the
two targets above plus generic logging/diagnostics libraries, not
`tent_common`. A host (TENT, YLT, SPDK) adapts its own topology, segment
directory and config store to `UbTopologyView`/`UbSegmentView`/
`UbSegmentLookup`/`UbConfigView` and publishes its local segment through
`UbSegmentEditor`; TENT's adapters live in
`tent/include/tent/transport/ub/ub_probe_views.h`. TENT's pooled data path
enters `PooledReliability` through the module-owned `PooledPlane`. RC and
unpooled RM records keep the legacy completion gate. YLT and SPDK are not
integrated today.

## Boundary

| Owner | Responsibilities |
| --- | --- |
| Host adapter | Verify physical device and peer identity; publish legal candidate paths; exchange full native descriptors; own business quotas, WR layout, native post/poll, buffers and business retry. Implements `PooledHost` (`lanePoolFor`, `post`, `abandonAttempt`). |
| Module lane service (`JettyLaneService`, `PooledLanePool`) | Own the `SendJettyPool` and shared-JFC credit ledger; acquire a send Jetty and JFC credit in `tryLease`, perform the pool's final `claimPost` gate, release unused reservations and schedule the async drain fence. Host attempt context stays pinned in `Lease::pin` until settlement. |
| Portable core | Reject unverified and stale path publications, rank healthy host-approved candidates, assign a token before post, retain acceptance/CQE/fence evidence, and decide once whether a lease may return or must retire. |

`PooledLanePool::tryLease` and `claimPost` are separate because the latter
must re-read the pool's error epoch immediately before native post. A fault
arriving after the final gate marks the attempt faulted; it cannot return to
the pool. All callbacks run outside core locks and must not throw from
`lanePoolFor`, `abandonAttempt`, `tryLease`, `claimPost`, `releaseUnused` or
`requestFence`. If `post` throws, the core records unknown acceptance and
requires a verified fence.

## Call sequence

1. The adapter validates the provider's physical identity and publishes each
   path with a stable `PathId`, nonzero generation and monotonically increasing
   evidence epoch. An unverified physical path is rejected. Probe recovery may
   publish a healthy state with a newer evidence epoch; changing the resource
   generation faults older in-flight attempts.
2. The host creates one `Request` per native send WR. It supplies only paths
   that its control plane, topology, memory registration and peer access rules
   allow. `rankPaths` filters faulted/stale paths and applies the existing
   `PathScore` order. `submit` attempts leases in that order.
3. `submit` asks the host for a `PooledLanePool` (`lanePoolFor`), obtains a
   lease from the module lane service, calls its `claimPost`, registers an
   `AttemptToken`, then calls `post`. A CQE may arrive during `post`; it is
   attributed to the already registered token. `post` reports one of
   `kAccepted`, `kNotAccepted` or `kUnknown`. The adapter may use
   `kNotAccepted` only with proof of zero native acceptance.
4. The host poller calls `onHandlerEnter`, `onCompletion` and `onHandlerExit`
   for a real business CQE. Control markers are never passed as business
   completions. A reported completion length must equal `Request::length`.
   An unreported length succeeds only when the adapter set
   `LengthPolicy::kSuccessImpliesFullLength` from a verified native contract;
   otherwise it is a failed attempt and the lane retires.
5. After the poll batch, the host calls `tryFinalize`. The returned
   `Settlement` transfers the pinned lease to the host. It applies return or
   permanent retire, releases its quota and credit once, then delivers the
   logical result. A missing settlement means the host retains all resources.
   A `kReturn` verdict is conditional: the native pool rechecks its current
   stop/error epoch while applying it and retires a stale member.
6. If `needsFence` is true, the host calls `requestFence`; the core dispatches
   it to the module lane service, which starts the native flush/drain. Only a provider-proven end of DMA and
   completion responsibility permits `onFence`. A failed request can be
   retried. `beginStop` closes new submissions; the host advances fences and
   settlements until `openAttempts` is empty before destroying contexts,
   pollers, callbacks or borrowed buffers.

| Evidence at finalization | Execution | Lease action |
| --- | --- | --- |
| Proven zero acceptance, no real CQE | Not executed | Return if pool remains open and path unfaulted; otherwise retire |
| Accepted, one successful CQE with valid length evidence | Succeeded | Return if pool remains open and path unfaulted; otherwise retire |
| Accepted, one failed or wrong-length CQE | Failed | Retire |
| Unknown acceptance, contradictory or duplicate CQE, or accepted WR without CQE during drain | Unknown after fence | Retire |

The host must finish dispatching the current poll batch before calling
`tryFinalize`; otherwise a duplicate CQE from that batch could arrive after a
lease has already returned. A later CQE is counted by `lateCompletions` and
must also be routed through the native pool's tombstone/quarantine path.

## Adapters

| Host | `Request` and `post` | Required adapter work |
| --- | --- | --- |
| TENT | One UB slice WR; `UrmaAdapter` posts READ/WRITE and `UbWorkers` dispatches CQEs. | `PooledPlane` implements only `lanePoolFor`/`post`/`abandonAttempt`: it binds the candidate to module `JettyLaneService`, publishes physical paths, posts the READ/WRITE WR and applies `Settlement`. Leases, shared-JFC credit, claim and `JettyDrainController` drain live in `JettyLaneService`. TENT supplies only the host adapters (`DeviceHost`, `TentTopologyView`/`TentLocalTopology`/`TentSegmentView`/`TentSegmentLookup`/`TentSegmentEditor`, `Config : UbConfigView`) in `tent_xport_ub`. |
| YLT URMA RPC | One SEND WR; its socket/coroutine remains the owner of request completion. | Supply a SEND-capable pool profile, receive credit and peer bootstrap, map provider post acceptance and CQEs, and keep coroutine/buffers alive through settlement. Its transport is fetched in `FindYLT.cmake`, so adapter code belongs with that transport. |
| SPDK NVMe/URMA | One NVMe command on a qpair; qpair/poll group owns callback threading. | Integrate at the SPDK URMA transport boundary, expose a verified per-command acceptance and fence contract, and map the qpair's native resources to `Lease`. The Store's `SpdkInitiator` wrapper cannot infer Jetty ownership or safe retirement from a command return code alone. |

An adapter whose provider cannot prove a required drain fence must retain the
lease and fail closed on unknown acceptance or shutdown. SEND receive-side
resources remain host-owned; this interface pools the sending Jetty only.

## Build and verification

The standalone test target `ub_reliability_host_api_test` compiles and links
only `ub_reliability_portable`. It covers physical-path rejection, ranking,
inline CQE, zero-acceptance rollback, duplicate and contradictory CQEs,
faulted generations, unknown acceptance, fence and stop. The target can also
be compiled directly with a C++20 compiler and the module's `include` path
(`src/pooled_host_api.cpp` + `src/status.cpp`).

`ub_reliability_pool` depends only on `ub_reliability_portable`, the URMA
provider headers/library and generic logging/diagnostics libraries. Its
headers were checked to compile without any `tent/include` path, and the pool
sources can be partially linked without unresolved TENT symbols. The probe
topology layer (`probe_types.h`, `probe_peer_registry.h`, `probe_topology.h`)
likewise includes no TENT header: `types.h` defines the module-owned `NicId`,
`SegmentID` and host-neutral `UbTopologyView` / `UbSegmentView` interfaces.
`ub_reliability` builds the device, workers, pooled plane, probe and bootstrap
sources without any `tent/include` path and without `tent_common`; TENT's
host-only pieces (`DeviceHost` over `ControlService`, `Topology`/`SegmentDesc`/
`Config` adapters and bootstrap RPC) live in `tent_xport_ub`. Bonding/BONDP
code is deliberately untouched and remains a parallel path; the reliability
module neither modifies nor relies on it. The TENT pooled submit/poll path
routes through this interface and the TENT integration tests cover its
behavior. Remaining migration work is the separate YLT and SPDK adapters and
their native integration tests. The current target split keeps the portable
API, pooled lane core and full device/worker implementation independently
usable without TENT headers or libraries while those migrations proceed.
