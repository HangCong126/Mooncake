# Standalone UB reliability device

`ub_reliability_device` provides an explicit C++17 interface over URMA RM.
It owns the queues and completion tracking for one logical connection. It has
no TENT includes, targets, initialization or control-plane dependencies.
Existing applications opt in through their transport adapter. This library
does not register a system provider or intercept URMA calls.

## Shared engine

The sibling `ub-core/` directory is the single C++17 implementation of path
selection, lane reservation and claim checks, path generations, post acceptance,
CQE evidence, drain requests and settlement. It has no SDK or host dependency.
The two adapters each own their runtime state. They never share native handles.

| Build | Path used for pooled RM |
| --- | --- |
| TENT with `USE_UB_RELIABILITY=ON` | `PooledPlane` and `JettyLaneService` link the same `ub_reliability_portable` archive as the standalone device. |
| TENT with the option off | `tent_ub_portable` compiles the common source directly. The `ub-reliability/` directory and native SDK adapter are optional. |
| Standalone | `ub_reliability_device` links `ub_reliability_portable` and owns the physical queues. |

The module's `PathRouter` plans endpoint discovery, filters unreachable or
unhealthy entries, ranks available paths and requests a reservation by index.
If a reservation races, it refreshes the inventory and tries alternatives.
The TENT cache and cold resolver use this same router. Native SEND and RECV
callers submit logical WRs without a physical path argument.

TENT supplies its topology, probe evidence, quotas, exclusive leases and
asynchronous retirement callbacks. The standalone device supplies its peer
epoch, shared send slots and native poller. An ambiguous post can wait for
the TENT deadline or start draining immediately on the standalone device.
Both require proof before releasing memory. A fault followed by recovery
during lease acquisition still invalidates the original claim.

## Build

For a source build outside Mooncake, copy `ub-core/` and `ub-reliability/`
as siblings. A standalone installation combines their public headers under
one include directory. Rebuild consumers after updating the shared types.

From this directory, point `URMA_ROOT` at an installed SDK or the directory
containing `urma_api.h`, `urma_types.h` and `urma_opcode.h`.

```sh
cmake -S . -B build -DURMA_ROOT=/path/to/umdk -DBUILD_UNIT_TESTS=ON
cmake --build build
ctest --test-dir build --output-on-failure
cmake --install build --prefix "$PWD/dist"
```

The native archive uses the SDK's C functions. If CMake cannot find
`liburma`, the final executable must supply it. The test executable implements
those functions in process and requires only the headers. For the
SDK-independent attempt state machine alone, set
`-DUB_RELIABILITY_DEVICE=OFF` and link `ub_reliability_portable`.

In Mooncake enable `-DUSE_UB_RELIABILITY=ON` alongside `WITH_TE`. Both
`USE_TENT` and `USE_UB` can be off. Link `ub_reliability_device` from the
adapter. The earlier TENT forwarding headers and device type aliases have
been removed. Existing TENT users keep their native headers and targets.

## Connecting

1. Call `Device::create` with one verified physical `Rail` per path. Each
   entry carries a shared context, JFC/JFR/Jetty configuration, a unique
   nonzero path ID, explicit queue depths and RM transport mode. The device
   creates one JFC and shared JFR per rail and attaches its Jettys to them.
   The module chooses the initial rail by topology rank, breaking ties in
   inventory order. Use one device per ordered socket or qpair. The host
   retains the SDK runtime and any event channels.
2. Exchange `jettyIds()` using the existing authenticated bootstrap channel.
   Match physical paths by ID before passing the ordered peer descriptors
   to `importJetty`. All vector arguments follow the local rail order.
   Confirm that both peers agree on `activePath()` before enabling messages.
3. Register the same memory range in each context with `registerSegment`.
   Exchange `descriptors(local)` and call `importSegment` for one-sided
   traffic. Use the logical handle's first-rail address plus byte offset.
   The device translates both the address and segment for each selected
   physical rail. Logical handles belong to this device only.
4. Post receives before publishing readiness to the peer. Drive
   `pollJfc` regularly, including during failure, recovery and shutdown.
   The adapter owns buffer lifetime, control messages and protocol completion.

## Posting work

The following sketch assumes a connected device, a logical target and a
registered local segment. A zero-length SEND can use an empty source SGL.

```cpp
urma_sge_t sge{address, length, local, nullptr};
urma_jfs_wr_t wr{};
wr.opcode = URMA_OPC_SEND;
wr.tjetty = peer;
wr.flag.bs.complete_enable = 1;
wr.user_ctx = cookie;
wr.send.src = length ? urma_sg_t{&sge, 1} : urma_sg_t{};
urma_jfs_wr_t* bad = nullptr;
int rc = device->postJettySendWr(&wr, &bad);
```

| Entry point | Contract |
| --- | --- |
| `postJettySendWr` | READ, WRITE, WRITE_IMM, SEND, SEND_IMM and SEND_INVALIDATE. Supply registered local SGEs and one imported remote SGE for READ/WRITE. Invalidate uses an imported segment. |
| `postJfrWr`, `postJettyRecvWr` | Receive SGEs refer to registered local memory. Each receive is posted once on the active rail. |
| `pollJfc` | Returns the number of logical records or a negative error. Preserves FIFO separately for sends and receives. Restores the host cookie even when several WRs share it. |
| `releaseSegment`, `unimportJetty` | Return `EBUSY` while referenced by a queued operation. |

The library copies descriptors, never payloads. A linked chain is submitted
one WR at a time. On failure `bad_wr` identifies the first unconsumed input
WR. An ambiguous native result consumes that WR and requires a fence.
Never replay the consumed prefix. The device requests internal completion
even for unsignalled work and suppresses successful unsignalled records.
Keep those buffers valid through an ordered signalled completion or drain.
Bare user segments, driver extensions, bypass doorbells, atomics and RC
are outside this interface.

For a YLT-style socket, post the receive queue via `postJfrWr`, submit SEND
with zero or one SGE, and dispatch callbacks in completion order. For a
storage adapter, pass the command capsule and optional payload as SGEs.
Keep qpair and CID ownership in the adapter. A local send completion only
settles transport ownership. The NVMe command still needs its response.
The tests exercise these WR layouts with a fake provider. They do not
exercise a live YLT peer or SPDK controller.

## Scheduling, failure and shutdown

* Set `send_jettys_per_rail` to pool multiple send Jettys for unordered
  READ/WRITE. Each has its own depth and shares the JFC budget with
  receives. A transition to ordered traffic can return `EAGAIN` until
  the pool is idle. Messaging and ordering flags pin the advertised Jetty.
* A definite rejection can switch idle, one-sided traffic to a healthy
  rail. Lower `Rail::topology_rank` wins among available alternatives, with
  cyclic order breaking ties. Until the peer confirms that switch, SEND,
  WRITE_IMM and receive posting return `ENOTCONN`. Backpressure returns to
  the caller. A fault, timeout, ambiguous acceptance or contradictory
  completion never causes blind replay.
  Use `reportFault` for external events. Optional peer health checks and
  send deadlines run during polling. Callbacks must be nonblocking,
  nonthrowing and must not reenter this device.
* Polling starts asynchronous error flush. A terminal CQE settles a known
  accepted request. Ambiguous posts and duplicate completions require
  `Options::drained` to prove the end of DMA and completion responsibility
  for every slot, including the shared receive queue. Without that proof
  the device retains ownership. A timeout is never a fence. Unknown results
  surface as `URMA_CR_WR_FLUSH_ERR` and require protocol-level recovery.
* Inspect `pathState` during recovery. Quiesce the old connection, drain
  records and exchange the module's `proposedPath()` value. Zero means no
  proposal is ready. Only when both proposals match, confirm the ID and a
  fresh peer epoch via `activate` on both ends. An obsolete or mismatched
  proposal cannot redirect a queue. Keep the connection quiesced while
  proposals differ. Repost receives before resuming messages. For a retired
  rail, release old peer handles, call `rebuildPath`, then repeat descriptor
  exchange and import before activating the new queue generation.
* To stop, call `beginStop`, poll to dispatch outstanding records, then
  retry `close` until successful. Do not destroy an active device. Its
  destructor terminates on failed close to prevent silently freeing memory
  while the provider may still own DMA.
