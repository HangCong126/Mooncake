# Physical pooled UB host interface

This directory exposes the UB send path to external hosts. It sits beside
`bonding/` under `tent/src/transport/ub/`. The implementation lives in the UB
transport, with declarations under `tent/include/tent/transport/ub/`. TENT
compiles those files directly. It does not include or link this API.

The parent Transfer Engine build registers the following CMake interfaces
after TENT when `USE_TENT` and `USE_UB` are enabled.

| External target | Implementation | Entry point |
| --- | --- | --- |
| `ub_reliability_portable` | `tent_ub_portable` | `ub_reliability/pooled_host_api.h` for attempt tracking and settlement |
| `ub_reliability_pool` | `tent_ub_pool` | `ub_reliability/jetty_lane_service.h` for send Jetty leases, shared-JFC credit and drain |
| `ub_reliability_device` | `tent_ub_runtime` | `ub_reliability/device.h` for the full device, workers, path selection and probes |

The public headers re-export TENT types. Rebuild consumers when upgrading
from the former standalone archives. The device accepts a provider supplied
by the host. It needs neither the TENT control plane nor the native adapter.
TENT supplies both through `tent_xport_ub`. The BONDP policy is implemented
in `../bonding/native_policy.h` and used by `../urma_adapter.cpp`.
YLT and SPDK still need their own host and provider adapters.

## Boundary

| Owner | Responsibilities |
| --- | --- |
| Host adapter | Verify physical device and peer identity; publish the selected path; exchange full native descriptors; own business quotas, WR layout, native post/poll, buffers and business retry. Implements `PooledHost` (`post`, `abandonAttempt`). |
| Module lane service (`JettyLaneService`, `PooledLanePool`) | Own the `SendJettyPool` and shared-JFC credit ledger; acquire a send Jetty and JFC credit in `tryLease`, perform the pool's final `claimPost` gate, release unused reservations and schedule the async drain fence. Host attempt context stays pinned in `Lease::pin` until settlement. |
| Portable core | Reject unverified and stale path publications, recheck the selected physical path, assign a token before post, retain acceptance/CQE/fence evidence, and decide once whether a lease may return or must retire. |

`PooledLanePool::tryLease` and `claimPost` are separate because the latter
must re-read the pool's error epoch immediately before native post. A fault
arriving after the final gate marks the attempt faulted; it cannot return to
the pool. All callbacks run outside core locks and must not throw from
`abandonAttempt`, `tryLease`, `claimPost`, `releaseUnused` or
`requestFence`. If `post` throws, the core records unknown acceptance and
requires a verified fence.

## Call sequence

1. The adapter validates the provider's physical identity and publishes each
   path with a stable `PathId`, nonzero generation and monotonically increasing
   evidence epoch. An unverified physical path is rejected. Probe recovery may
   publish a healthy state with a newer evidence epoch; changing the resource
   generation faults older in-flight attempts.
2. The reliability runtime selects one physical path per native send WR and
   creates one `Request`. `submit` rechecks the selected path's health and
   generation; path discovery and load scoring stay in the reliability runtime.
3. The adapter passes its `PooledLanePool` directly to `submit`, which obtains a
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
| TENT | One UB slice WR; `UrmaAdapter` posts READ/WRITE and `UbWorkers` dispatches CQEs. | `UbWorkers` inside `reliable_dev` selects one physical path. `PooledPlane` passes that path and `JettyLaneService` to the core, implements `post`/`abandonAttempt`, publishes path health and applies `Settlement`. Leases, shared-JFC credit, claim and `JettyDrainController` drain live in `JettyLaneService`. TENT host adapters (`DeviceHost`, topology/segment/config views) live in `tent_xport_ub`. |
| YLT URMA RPC | The caller submits one SEND request to `reliable_dev`; its socket/coroutine remains the owner of request completion. | Inside the device, select one physical path and pass it with the lane service to the internal `submit`. Supply a SEND-capable pool profile, receive credit and peer bootstrap, map provider post acceptance and CQEs, and keep coroutine/buffers alive through settlement. Its transport is fetched in `FindYLT.cmake`, so adapter code belongs with that transport. This device integration is not implemented yet. |
| SPDK NVMe/URMA | The caller submits one NVMe command to `reliable_dev`; qpair/poll group owns callback threading. | Inside the device, select one physical path and pass it with the lane service to the internal `submit`. Integrate at the SPDK URMA transport boundary, expose a verified per-command acceptance and fence contract, and map the qpair's native resources to `Lease`. The Store's `SpdkInitiator` wrapper cannot infer Jetty ownership or safe retirement from a command return code alone. This device integration is not implemented yet. |

An adapter whose provider cannot prove a required drain fence must retain the
lease and fail closed on unknown acceptance or shutdown. SEND receive-side
resources remain host-owned; this interface pools the sending Jetty only.

## Build and verification

With unit tests enabled, `ub_reliability_host_api_test` links only the portable
core. It checks path generations, inline completion, duplicate evidence,
rollback, fencing and stop. `ub_reliability_device_link_test` verifies that an
external host can link the device without the native provider or the TENT
control plane. The TENT UB tests exercise the same implementation directly.
