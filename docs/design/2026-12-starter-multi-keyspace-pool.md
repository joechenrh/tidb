# Starter Multi-Keyspace Runtime Pool

- Author(s): [Ruihao Chen](https://github.com/joechenrh)
- Discussion PR: TBD
- Tracking Issue: TBD

## Table of Contents

* [Introduction](#introduction)
* [Motivation or Background](#motivation-or-background)
    * [Agentic Workload Characteristics](#agentic-workload-characteristics)
    * [Empirical Failure Modes of Naive Alternatives](#empirical-failure-modes-of-naive-alternatives)
    * [Multi-Tenant Cost and SLO Comparison](#multi-tenant-cost-and-slo-comparison)
* [Detailed Design](#detailed-design)
    * [Deployment Positioning and Configuration Gate](#deployment-positioning-and-configuration-gate)
    * [Explicit Runtime Separation: PodRuntime and Per-Keyspace Runtimes](#explicit-runtime-separation-podruntime-and-per-keyspace-runtimes)
    * [Shared Resource Boundaries and Key Design Trade-offs](#shared-resource-boundaries-and-key-design-trade-offs)
    * [Shared Cluster Transport, GC Visibility Contract, and Etcd Watch Demultiplexing](#shared-cluster-transport-gc-visibility-contract-and-etcd-watch-demultiplexing)
    * [Lifecycle Management, MySQL Routing, and Internal RPCs](#lifecycle-management-mysql-routing-and-internal-rpcs)
    * [MultiKS Domain, LazyDDL, LazyStats, and Shared Isolated Caches](#multiks-domain-lazyddl-lazystats-and-shared-isolated-caches)
    * [Noisy-Neighbor Guardrails and Intra-Tenant Admission](#noisy-neighbor-guardrails-and-intra-tenant-admission)
    * [Three-Tier System Variable Isolation and Homogeneous Admission](#three-tier-system-variable-isolation-and-homogeneous-admission)
    * [External Workload Coordination and DXF Offload](#external-workload-coordination-and-dxf-offload)
    * [Global-State Elimination and Diagnostic Table Isolation](#global-state-elimination-and-diagnostic-table-isolation)
    * [Two-Tier Promotion Between Shared Pool and Dedicated Pods](#two-tier-promotion-between-shared-pool-and-dedicated-pods)
    * [Engineering and Code Style Principles](#engineering-and-code-style-principles)
    * [Compatibility Checklist](#compatibility-checklist)
* [Test Design](#test-design)
    * [Functional Tests](#functional-tests)
    * [Scenario Tests](#scenario-tests)
    * [Compatibility Tests](#compatibility-tests)
    * [Benchmark Tests](#benchmark-tests)
* [Impacts & Risks](#impacts--risks)
* [Investigation & Alternatives](#investigation--alternatives)
* [Unresolved Questions](#unresolved-questions)

## Introduction

This document specifies the **Starter Multi-Keyspace Runtime Pool** architecture for TiDB NextGen (`deploy-mode = "starter"`). It enables a single stateless `tidb-server` process to simultaneously serve standard MySQL client connections for hundreds to thousands of independent TiKV API v2 keyspaces over a single MySQL port, while sharing one underlying PD/TiKV transport, per-endpoint-set etcd pools, and process-wide caches. Its design goal is keyspace-level storage, schema, privilege, transaction, and system-variable isolation with ~70 ms lazy hydration, per-tenant memory/concurrency guardrails, and idle eviction that reclaims the tenant `Domain` object graph (while shared caches decay via TTL/LRU). Remaining production gates are tracked explicitly in the [Production Readiness Roadmap](#production-readiness-roadmap-prototype---cloud-starter).

## Motivation or Background

### Agentic Workload Characteristics

AI agent and ephemeral sandbox workloads differ structurally from traditional SaaS OLTP tenants:

1. **Massive cardinality with extreme sparsity**: Platforms host 10,000 to 1,000,000+ isolated agent workspaces, of which >95–99% are idle at any instant and many live for only 2–30 minutes. Idle compute and memory cost per tenant must approach zero.
2. **Low mean QPS with sharp bursts**: An active agent averages 0.05–0.5 QPS across 1–3 connections, punctuated by 5–30 QPS tool-call bursts. Statistical multiplexing across multi-core processes absorbs bursts far better than rigid per-tenant CPU quotas.
3. **High DDL and metadata ratio**: Agents frequently run `SHOW TABLES`, `DESCRIBE`, `CREATE TABLE`, and `ALTER TABLE` during exploration, requiring isolated namespaces without cross-tenant DDL lock contention.
4. **Sub-200 ms wake latency and rapid lifecycle**: Cold-wake latency directly adds to the agent's first tool call; a 2.33 s full SQL bootstrap or 2.5 s cold Pod start degrades interactive responsiveness.
5. **Keyspace-native storage lifecycle**: Independent keyspace prefixes naturally support instant branching/forking, per-tenant PITR/backup, keyspace-level GC, and zero-data-copy promotion.

### Empirical Failure Modes of Naive Alternatives

Benchmarks against a live local API v2 PD + TiKV cluster (16 vCPU, 62 GiB RAM, Linux cgroup v2) ruled out both single-tenant micro-Pods and naive in-process multi-domain hosting:

* **0.1C cgroup-throttled micro-Pods fail SLOs**: Hard-capping a lightweight TiDB container at 0.1 CPU (`CPUQuota=10%` on a 100 ms CFS period) leaves only 10 ms of CPU time per 100 ms window. Whenever SQL compilation, GC marking, or background polling exceeds 10 ms, the kernel freezes the process for the remaining 90 ms. Even at 50% average quota utilization, DML P99 degraded **30x** (4.84 ms -> 144.37 ms; 268.3 ms under 53 QPS burst), warm startup slowed **9.0x** (279 ms -> 2,498 ms), and a 160 MiB memory limit triggered kernel OOM kills (`SIGKILL`).
* **Baseline idle overheads**: A default TiDB server spends **2,331 ms** on initial SQL bootstrap and idles at 37.2 mC CPU / 283.7 MiB RSS (41.5 MiB live Go heap, 340 goroutines). CPU profiling of idle single-tenant nodes showed that 75% of lightweight idle CPU came from periodic internal SQL loops (`dxf/framework/taskexecutor` polling and `runaway.Manager.RunawayWatchSyncLoop`), while heap profiling showed fixed per-instance allocations (`LockFreeCircularPool` 8.2 MiB, `ristretto` cache counters, slow-query cache, and static virtual schema copies).
* **Naive multi-`Domain` panics and leaks**: Opening a second full `Domain` in one process immediately panicked in DXF Prometheus metric registration, mutated shared `vardef` process-global atomics and `globalInfoSyncer`, and created unshared `TiKVDriver` instances costing **+38 goroutines, +1.60–1.77 MiB heap/stack, and +0.75–1.0 mC idle CPU per keyspace**.
* **Single-keyspace logical multi-tenancy (`DATABASE`-per-agent)**: Testing 200 to 600 databases (3,000 tables) inside one keyspace degraded 8-way concurrent DDL P50 latency by **3x** (80.5 ms -> 240.0 ms), doubled restart time (356 ms -> 718 ms), caused namespace collisions (`CREATE DATABASE`), and prevented keyspace-level branching, independent GC, and zero-copy promotion.

### Multi-Tenant Cost and SLO Comparison

Extrapolating from the measured pure-SQL compute constant (~2.55 mC/QPS) for 10,000 agents (1,000 in a 10-minute active window at 0.2 QPS average, 200 QPS aggregate):

| Architecture | Pods | Reserved CPU | Reserved RAM | Cold Wake | Active DML P99 / DDL | Keyspace Isolation & Zero-Copy Promotion |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **A. Baseline 1 Pod/Active Tenant + Standby (0.5C/512MB)** | 1,050 | 502.5 C | 518.4 GB | 356 ms (warm) | 4.8 ms / 91 ms | Yes / Yes |
| **B. Hard-Capped 0.1C/256MB Pod** | 1,050 | 101.0 C | 262.4 GB | 2,498 ms | 144–268 ms / 674–1,066 ms | Yes / Yes |
| **C. Logical Multi-Tenancy (DB-per-Agent)** | 5 | 5.0 C | 4.5 GB | <5 ms | 5 ms / 240+ ms (DDL contention) | No / No |
| **D. Naive Multi-KS (Full Domain + Unshared TiKV)** | 20 | 41.8 C | 28.0 GB | ~150–300 ms | ~5–10 ms | Yes / Yes |
| **E. Starter Multi-KS Pool (Recommended)** | **2 (HA)** | **4.0 C** | **2.5 GB** | **13–70 ms** | **4.8 ms / ~80 ms** | **Yes / Yes (Two-Tier)** |

At 100,000 agents (10,000 active, 2,000 QPS aggregate), the Multi-KS Pool needs ~10 Pods (20.0 C / 21.5 GB) versus 5,025 C / 5,184 GB for 1-Pod-per-tenant (~250x CPU and ~240x memory savings).

## Detailed Design

```text
Clients (<ks>.<user> or connect_attrs["keyspace"])
   │
   ▼
TiProxy / Gateway (consistent-hash routing by keyspace; SessionToken migration)
   │
   ├── Tier 1: Multi-Keyspace Pool Pod (deploy-mode = "starter", NextGen)
   │     ├── Server + MultiKeyspaceDriver (4 KB MultiKSReaderSize, pooled I/O bufs)
   │     ├── PodRuntime (fixed shared infrastructure + Manager lifecycle)
   │     │     ├── multiks.Manager (singleflight hydrate, placement Reserve/Drain/Revoke, TTL/LRU eviction)
   │     │     ├── ClusterTransport -> tikv.SharedCluster (1 PD, 1 TiKV RPCClient, 100k-capped RegionCache, Oracle*, SafeTS*)
   │     │     ├── Shared Etcd Pool (1 client + watch demux per distinct endpoint set, refcounted views)
   │     │     ├── MultiKeyspaceRUDispatcher (Pod-level ResourceControlInterceptor -> per-KS ResourceGroupController)
   │     │     ├── Pod-level LoadSigningCertLoop (shared SessionToken cert, KeyspaceID-bound tokens)
   │     │     ├── Shared Isolated CoprCache & ScopedInstancePlanCache
   │     │     └── Shared Read-Only Virtual Schemas (INFO/PERF/METRICS_SCHEMA)
   │     └── runtimeEntry[1..N] (hydrated on demand in Manager; Domain.multiKS graph reclaimed on eviction)
   │           ├── MultiKS Domain (Domain.multiKS: LazyDDL, LazyStats, MapCache, multiKSBindingCache)
   │           ├── CloudTenantContext (PlacementEpoch, ResourceGroup, Tenant/Project/Cluster/Export IDs)
   │           ├── KeyspaceVars (per-tenant atomic sysvars) + InfoSyncer + SessionMgr
   │           ├── ksMemTracker + ksQuerySem / ksHeavyQuerySem
   │           └── extworkload.Manager (per-keyspace GCV2 / TTL / Auto-Analyze RPCs)
   │
   └── Tier 2 (Optional Promotion): Dedicated Standby Light TiDB Pod
```

### Deployment Positioning and Configuration Gate

Multi-keyspace pool mode is restricted to **Starter** deployments (`deploy-mode = "starter"` in NextGen builds, `kerneltype.IsNextGen()` and `deploymode.IsStarter()`):

* **Config validation (`pkg/config/config.go`)**: `Config.Valid()` rejects any `[multi-keyspace]` option when `DeployMode != deploymode.Starter` (`"multi-keyspace can only be configured when deploy-mode is starter"`), rejects enabling `MultiKeyspace.Enabled` simultaneously with a single-tenant `KeyspaceName`, `Standby.StandByMode`, or `KeyspaceActivateMode`, and rejects disabling DDL through any switch (`multi-keyspace.run-ddl = false`, `instance.tidb_enable_ddl = false`, CLI `--run-ddl=false`, or legacy top-level `run-ddl = false`).
* **Startup sequence (`cmd/tidb-server/main.go`)**: `InitializeConfig()` applies CLI flag overrides (`enforceCmdArgs`) and runs `cfg.Valid()` before storing the global config, so CLI flags (`--multi-keyspace`, `--keyspace-name`, `--deploy-mode`, `--run-ddl`) pass through the same `Config.Valid()` boundary.

Key `[multi-keyspace]` settings (`pkg/config/config.go`) and their defaults:

| Setting | Default | Purpose |
| :--- | :---: | :--- |
| `enabled` | `false` | Enables `PodRuntime` and `MultiKeyspaceDriver` (`--multi-keyspace`). |
| `idle-timeout` | `"5m"` | Warm-idle TTL after `active_conns` drops to `0` (`--multi-keyspace-idle-timeout`). |
| `max-active-keyspaces` | `1000` | Maximum hydrated keyspaces; triggers LRU eviction of idle tenants (`--multi-keyspace-max-active`). |
| `shared-transport` | `true` | Enables `sharedClusterTransport` and pooled etcd/watch demultiplexing. |
| `run-ddl` / `lazy-ddl` | `true` / `true` | The pool requires DDL enabled across all switches (`multi-keyspace.run-ddl`, `instance.tidb_enable_ddl`, legacy `run-ddl`). Keep `lazy-ddl = true` to defer worker startup until the first DDL statement. |
| `ddl-idle-timeout` | `"30s"` | Cancels idle DDL owner campaign (`sleeping`) without stopping DDL workers (`0s` disables). |
| `per-query-mem-quota-mb` | `64` | Default statement memory cap when tenant has not overridden `tidb_mem_quota_query`. |
| `per-keyspace-mem-quota-mb` | `256` | Aggregate concurrent query memory cap per co-hosted keyspace (`0` disables). |
| `per-keyspace-max-concurrency` | `8` | Heavy-query concurrency cap per keyspace (`0` disables). |
| `shared-copr-cache-mb` / `shared-plan-cache-mb` | `64` / `64` | Process-wide keyspace-namespaced Coprocessor and Instance Plan cache budgets. |
| `lazy-stats` | `true` | Enables singleflight on-demand per-table/column/index statistics loading. |

### Explicit Runtime Separation: PodRuntime and Per-Keyspace Runtimes

To eliminate implicit `1 process == 1 tenant` assumptions, `pkg/multiks` separates node-level and tenant-level ownership:

* **`PodRuntime` (fixed per-process control plane)**: Instantiated once via `multiks.NewPodRuntime` in `runMultiKeyspaceServer()` (`cmd/tidb-server/main.go`). It owns `multiks.Manager` (`PodRuntime.Manager()`), whose lifecycle directly owns the shared `*driver.ClusterTransport` (wrapping `tikv.SharedCluster`), `*store.EtcdPool`, and `*MultiKeyspaceRUDispatcher` (installed once via `tikv.SetResourceControlInterceptor` and removed on `Close()`). `PodRuntime` also starts a single Pod-level `LoadSigningCertLoop` (`+0 goroutines/KS`) for `AuthTiDBSessionToken` signing, and coordinates deterministic teardown in `PodRuntime.Close()` (`Manager.Close()` followed by `copr.CloseSharedCoprCache()`). While manager and transport instances are fixed per pod, shared caches (`RegionCache` capped at 100k regions, `CoprCache`, `PlanCache`) and etcd entries per unique endpoint set scale with active and historical workload.
* **Per-keyspace `runtimeEntry` in `Manager` (1 per hydrated keyspace)**: Tracks `keyspace`, optional `CloudTenantContext` (with `PlacementEpoch`, `ResourceGroup`, and Cloud tenant/cluster IDs), active connection refcount, active-query count (distinguishing `active` vs. `connected_idle`), hydration/idle timestamps, scoped `kv.Storage` view, and MultiKS `*domain.Domain` (created directly outside global `domap`, aggregating MultiKS-only state into `Domain.multiKS *multiKSDomainState`, and owning `InfoSyncer`, `InfoSchema`, `BindHandle`, `StatsHandle`, `extworkload.Manager`, isolated `*vardef.KeyspaceVars`, and per-tenant diagnostic collectors `StmtSummaryMap`, `DeadlockHistory`, and `TrxHistoryRecorder`), leased to active connections via `Handle` (`Keyspace()`, `Store()`, `Domain()`, `TenantContext()`, `Release()`). On eviction, `Manager` unregisters the tenant from `MultiKeyspaceRUDispatcher`, invokes `closeRuntimeFn` to tear down the keyspace's `Domain` (executing registered LIFO `closeHooks`), `extworkload.Manager`, and `Storage` view, and drops the `runtimeEntry`, allowing Go's garbage collector to reclaim the tenant `Domain` object graph; entries already cached in shared `RegionCache` / `CoprCache` decay separately via TTL/LRU.

### Shared Resource Boundaries and Key Design Trade-offs

Multi-keyspace pooling separates process resources into three distinct sharing classes rather than treating all infrastructure as unconditionally shareable:

| Sharing Class | Resources | Enforcement & Trade-off |
| :--- | :--- | :--- |
| **1. Unconditionally Shared** | Physical TiKV gRPC pool, store topology, health feedback, read-only virtual schemas, bounded `CoprCache`/`PlanCache` (keyspace-tagged) | Pure cluster/infrastructure state with zero tenant semantics; keyspace tags isolate cache hits. |
| **2. Conditionally Shared (Admission-Gated)** | `RegionCache`, `Oracle`, `SharedSafeTSCache`, `EtcdPool` | Shared only when explicit invariants hold: `RegionCache` stores raw physical keys internally (`getPhysicalRegionWithRLock`) while public getters return decoded, `bytes.Clone`-isolated snapshots (`GetCachedRegionWithRLock`) and every mutation/routing path checks `regionBelongsToView`; `SharedCluster.OpenKeyspaceStore` verifies `tso_keyspace_group_id` matches the shared oracle's TSO group at `NewKVStore` and rejects mismatched keyspaces; `NewCodecPDClientWithKeyspace` requires `KeyspaceState_ENABLED`, API v2 identity, and matching keyspace name; `EtcdPool` shares one client + watch demux per distinct etcd endpoint set with per-view refcount reclamation. |
| **3. Strictly Tenant-Isolated** | `TxnSafePoint` cache, `Domain` (`InfoSchema`, `BindHandle`, `StatsHandle`, `KeyspaceVars`), SQL diagnostic tables (`STATEMENTS_SUMMARY`, `SLOW_QUERY`, `DEADLOCKS`, `TRX_SUMMARY`, `TIKV_REGION_STATUS`, `TIKV_REGION_PEERS`), `SessionManager`, `extworkload.Manager` | Never shared across tenants. PD HTTP region diagnostics go through a single keyspace-aware boundary on `helper.Helper` (`clipRegionToRange`) rather than scattered per-executor filters. |

Key architectural trade-offs:
* **Shared physical `RegionCache` + decoded views vs. per-tenant `RegionCache`**: Eliminates per-keyspace region-GC / liveness / health-feedback goroutines and duplicate region metadata, at the cost of enforcing `regionBelongsToView` on every mutation/routing path and returning cloned decoded snapshots on public getters.
* **Per-fetch detached cursor admission vs. holding slots while idle**: `multiKSQuerySlot` releases the initial execute slot on `TryDetach()` and wraps the detached cursor in `admittedCursorRecordSet` so each `Next(ctx, req)` re-acquires admission. Idle open cursors cannot starve `ksQuerySem`/`globalHeavyQuerySem`, while active `COM_STMT_FETCH` scans remain bounded.
* **Rejecting `run-ddl = false` vs. read-only pool pods**: Until a dedicated external DDL worker service exists, multi-keyspace mode rejects disabling DDL across all config/CLI switches so hydrated tenants cannot silently stall on unowned DDL jobs.
* **Two-tier promotion vs. one-size-fits-all pool**: Keeping Tier 1 focused on sparse/bursty homogeneous keyspaces (`MDL=ON`, matching collation, single TSO group) keeps the MultiKS runtime simple; sustained heavy or heterogeneous tenants promote with zero data copy to Tier 2 Dedicated Pods.

### Shared Cluster Transport, GC Visibility Contract, and Etcd Watch Demultiplexing

* **Explicit `ClusterTransport` (`pkg/store/driver/shared_transport.go`)**: `driver.NewClusterTransport` creates a `ClusterTransport` owned by `multiks.Manager` wrapping a `tikv.SharedCluster` (single API-v1 `pd.Client`, `pdhttp.Client`, codec-free `tikv.Client` (`RPCClient`), 100k-capped physical-key `RegionCache`, `Oracle`, and `SharedSafeTSCache`). `ClusterTransport.OpenKeyspaceStore(keyspaceName)` validates keyspace `ENABLED` state, API v2 identity, name match, and TSO keyspace-group compatibility, then opens tenant stores directly against that `SharedCluster`, wrapping the shared client in a zero-goroutine `keyspaceCodecClient` (attaching `tikv-keyspace-id` gRPC metadata on unary RPCs and applying `codec.EncodeRequest`/`DecodeResponse`) and a `CodecPDClient` keyspace view (`borrowedClients`). Note: `BatchCommands` currently multiplexes onto the shared codec-free stream without a per-stream `tikv-keyspace-id` header (protobuf request contexts still carry keyspace IDs; tracked for NextGen storage protocol verification).
* **GC Visibility & SafePoint Contract (`client-go/tikv/kv.go`, `pkg/store/driver/shared_transport.go`)**:
  1. Shared-transport stores pass `tikv.NewMockSafePointKV()` (avoiding per-keyspace etcd connections) and fetch `TxnSafePoint` per keyspace from PD via `pdClient.GetGCStatesClient(ksID).GetGCState(KeyspaceScope=ksID)`.
  2. Each tenant `KVStore` retains its own independent `TxnSafePoint` visibility cache checked on reads (`CheckVisibility(startTS)`).
  3. Cache refresh is on-demand (`WithLazyTxnSafePoint`): 10 s freshness TTL, 5 s refresh timeout, 1 s failure cooldown, and 90 s max staleness before returning `PDServerTimeout`.
  4. **PD requirement**: Because `MockSafePointKV` has no etcd endpoints, legacy etcd safe-point fallback is unsupported; clusters MUST serve PD's `GetGCState` API.
  5. **Separation of concerns**: Client-side `TxnSafePoint` visibility enforcement is independent of external GCV2 scheduling (`extworkload.Manager`).
* **Explicit `EtcdPool` and Watch Demux (`pkg/store/etcd.go`)**: `store.NewEtcdPool()` manages pooled `clientv3.Client` instances owned by `multiks.Manager` (one client and `sharedEtcdWatchDemux` per distinct etcd endpoint set) and passed explicitly to `BootstrapSessionMultiKS` and `ddl.StartOwnerManagerWithEtcdPool`. `EtcdPool.Acquire(store)` borrows `clientv3.NewCtxClient` views (one namespaced to the keyspace prefix, one unprefixed). `nonClosingEtcdLease` and `nonClosingEtcdWatcher` make `Close()` a no-op on the shared connection while binding watch lifetimes to `view.Ctx()` via `context.AfterFunc`. Exact-key current-revision watches under `/keyspaces/tidb/` subscribe to `sharedEtcdWatchDemux`, which multiplexes co-hosted keyspace watches on that endpoint set onto a single etcd prefix `Watch` stream and strips prefixes on dispatch. On disconnect or subscriber overflow, the MultiKS cache loop re-subscribes first, then immediately reloads the affected privilege or system-variable cache.

### Lifecycle Management, MySQL Routing, and Internal RPCs

#### Keyspace Lifecycle, Placement Fencing & RU Dispatch (`pkg/multiks/manager.go`, `placement.go`, `ru_dispatcher.go`)

```text
[Cold] --(first Acquire / singleflight)--> [Hydrating] --(success)--> [Active (activeQueries > 0)]
  ▲                                                                        │        ▲
  │                                               queries finish (conns>0) ▼        │ query starts
  │                                                                 [ConnectedIdle] │
  │                                                       last conn closes │        │ Acquire
  │                                                                        ▼        │
  ├──(IdleTimeout / MaxActive LRU / /evict)─────────────────────────── [WarmIdle (activeConns == 0)]
  │                                                                        │
  └──(Revoke(epoch) / Drain completes)◄──── [Draining (reject new Acquire)]┘
```

* **Epoch-Fenced Placement (`pkg/multiks/placement.go`, `pkg/multiks/http.go`)**: Control-plane placement is modeled via immutable `CloudTenantContext` (`KeyspaceID`, `KeyspaceName`, `TenantID`, `ProjectID`, `ClusterID`, `ExportID`, `ResourceGroup`, `WorkerRole`, `PlacementEpoch`) and three monotonic-epoch operations exposed over HTTP (`POST /multi-keyspace/placements/{keyspace}/{reserve,drain,revoke}`, documented in `docs/tidb_http_api.md`):
  * `Reserve(ctx)`: authorizes or updates a keyspace placement at `PlacementEpoch` (rejecting stale epochs). When a placement record exists for a keyspace, `Acquire` enforces authorization and stamps `SessionVars.PlacementResourceGroup` (preserved across `rebindDroppedResourceGroup`).
  * `Drain(ks, epoch)`: marks the keyspace `draining`, immediately rejecting new `Acquire` calls so stale Gateway routes cannot re-hydrate a migrating tenant while existing connections finish gracefully.
  * `Revoke(ks, epoch)`: marks the placement revoked and evicts the runtime once connections drain (or immediately if `WarmIdle`).
* **Pod-Level RU Dispatch (`pkg/multiks/ru_dispatcher.go`)**: `PodRuntime` installs one process-wide `MultiKeyspaceRUDispatcher` via `tikv.SetResourceControlInterceptor` and registers/moves/unregisters each keyspace's `ResourceGroupController` as runtimes hydrate or evict, routing KV/Copr/SQL RU accounting by keyspace ID without per-tenant global interceptor conflicts.
* **Coalesced Hydration & Eviction Serialization**: `Manager.Acquire` coalesces concurrent cold connects for the same keyspace on a detached `hydrateCall` running under `m.ctx` so canceling one client handshake does not abort hydration for sibling clients. The process-wide manager allows up to `max(2, 2 * GOMAXPROCS)` concurrent hydrations across distinct keyspaces. Queued calls stop on manager shutdown. If a keyspace is currently evicting (`m.evicting[ks]`), incoming `Acquire` calls wait on `evictDone` before re-hydrating so teardown and re-open never race on `domap` or `globalOwnerManagers`.
* **Eviction**: `sweepLoop` runs every `SweepInterval` (bounded down to `200 ms` for short timeouts), sleeping idle DDL runtimes past `DDLIdleTimeout` and evicting `WarmIdle` runtimes past `IdleTimeout`. When `len(entries)+len(hydrating) >= MaxActive`, `Acquire` selects the oldest `WarmIdle` victim (`pickLRUIdleLocked`); if all slots have active connections, it fails fast with `ErrMaxActiveKeyspacesReached`.
* **HTTP Operations (`pkg/multiks/http.go`, `pkg/server/http_status.go`)**: `GET /multi-keyspace/status` returns `StatusSnapshot` (per-keyspace 4-state `active`/`connected_idle`/`warm_idle`/`draining`, `placement_epoch`, `ddl_state`, active/rejected queries, `mem_consumed_bytes`, hydration latency, cumulative hydration/eviction counts), `POST /multi-keyspace/evict` immediately evicts all `WarmIdle` runtimes, and `POST /multi-keyspace/placements/{keyspace}/{reserve,drain,revoke}` manages placement fencing.

* **Large Schema scheduling** uses the per-keyspace `isv2_user_tables` count of live, non-system user tables from the status endpoint. Repeated `CREATE TABLE` and `DROP TABLE` cycles advance schema versions without inflating this count. The scheduling goal is to control aggregate InfoSchema memory on shared pods. Cold-wake replay latency is a separate concern. The control plane can later bin-pack tenants by estimated memory demand without imposing a hard per-tenant schema cap.

#### MySQL Handshake Routing and Connection Memory Pooling (`pkg/server/driver_multiks.go`, `pkg/server/conn.go`)

* **Pod connection IDs**. With global KILL enabled, a TiKV pod leases one unprefixed `/tidb/server_id/<id>` key before accepting connections. One `globalconn` allocator encodes this ID before the handshake identifies the tenant. Every tenant Domain advertises the same ID for remote KILL routing. Local KILL still checks keyspace membership. Evicting a tenant leaves the pod lease intact.
* **Zero Pre-Handshake Hydration & Unified Post-Handshake `IDriver`**: `writeInitialHandshake` advertises `DefaultAuthPlugin` directly without opening a throwaway session. After `HandshakeResponse41` arrives, `ExtractKeyspaceAndUser` resolves the target keyspace from `connect_attrs["keyspace"]` (taking precedence, e.g. from TiProxy) or the Starter `<keyspace>.<user>` prefix, and the unified `IDriver.OpenCtx(..., keyspaceName, ...)` implementation on `MultiKeyspaceDriver` acquires the tenant `Handle` and creates the session via `session.CreateSessionWithDomain(handle.Store(), handle.Domain())` (outside global `domap`, attaching `handle.Release` to `TiDBContext.onClose`). `COM_CHANGE_USER` forbids switching to a different keyspace on an already-bound connection.
* **Connection & Session Overhead Reduction**: Multi-keyspace connections use `MultiKSReaderSize` (4 KiB instead of 16 KiB `BufferedReadConn`) and recycle `clientConn.alloc` (32 KiB) and `PacketIO.bufWriter` (16 KiB) via `sync.Pool` while blocked idle in `readPacket()`. `SessionVars` shares Domain's immutable sysvar snapshot via copy-on-write `LoadBaseSystemVars` and lazily allocates `PreparedStmts`, `ActiveRoles`, `lockedTables`, `advisoryLocks`, and `builtinFunctionUsage`. MultiKS sessions preserve canonical execution defaults (`tidb_init_chunk_size=32`, `tidb_max_chunk_size=1024`) while disabling the non-prepared plan cache and applying `per-query-mem-quota-mb` (64 MiB default).

#### Internal gRPC Coprocessor Routing (`pkg/server/rpc_server.go`, `pkg/server/http_status.go`, `pkg/store/copr/coprocessor.go`)

`NewRPCServerWithDomainResolver` wires `Manager.AcquireHydratedForRPC(ksName, ksID)` for TiDB's internal gRPC Coprocessor service (used by `CLUSTER_*` diagnostic queries and `ANALYZE` coordination). `AcquireHydratedForRPC` is strictly fail-closed: it requires at least one keyspace identifier, rejects mismatched `(ksName, ksID)` pairs, and returns `(nil, false)` when the target keyspace is not hydrated (never falling back to an arbitrary sibling tenant). On the sender side, `buildTiDBMemCopTasks` discovers peer servers via `infosync.GetAllServerInfoForKeyspace` whenever a keyspace name is present, and `rpcServer.createSession` attaches `dom.InfoSyncer().GetSessionManager()` so remote `CLUSTER_PROCESSLIST` / `CLUSTER_TIDB_TRX` queries remain scoped to the target keyspace.

### MultiKS Domain, LazyDDL, LazyStats, and Shared Isolated Caches

* **MultiKS Domain & Host-Service Decoupling (`pkg/session/multiks.go`, `pkg/domain/multiks.go`, `pkg/ddl/options.go`)**: `BootstrapSessionMultiKS` constructs a MultiKS `*domain.Domain` directly outside global `domap` (running first-time schema bootstrap/upgrade when `ver < currentBootstrapVersion`), passes `ddl.WithoutHostServices()` so DDL skips process-global statistics/DXF/TiFlash/temp-dir host loops, and calls `StartMultiKS(runDDL, lazyDDL, opts.QueryGuard)` without allocating unused `dxfSessionPool` or `dumpFileGcChecker` resources. Single-instance host loops are isolated in `Domain.startHostServices()`, while `Domain.Close()` executes registered LIFO `closeHooks` rather than mode-branched global unregistrations. Privilege and sysvar caches are served by a single `multiKSCacheWatchLoop` (`LoadPrivilegeAndSysVarMultiKS`) using transient sessions from `SysSessionPool` and `sharedEtcdWatchDemux` (10-minute fallback tick).
* **Shared Virtual Schemas & Zero-Goroutine Tenant Caches**: `getOrBuildSharedVirtualSchemas` (`pkg/infoschema/builder.go`) shares immutable `INFORMATION_SCHEMA`, `PERFORMANCE_SCHEMA`, and `METRICS_SCHEMA` table definitions across all co-hosted keyspaces. Per-keyspace `StatsCache` uses `mapcache.NewMapCache()` and `BindHandle` uses `multiKSBindingCache` (an ordinary Go map), eliminating all per-keyspace `ristretto` BloomFilter/Count-Min Sketch buffers and background goroutines.
* **LazyDDL (`pkg/domain/multiks.go`)**: With the default `lazy-ddl = true`, a newly hydrated keyspace starts in `ddl_state = "dormant"` with DDL workers and owner election deferred. Multiple Starter pods can serve the same keyspace concurrently, so `StartMultiKS` runs `MDLCheckLoop` and `ServerInfoSyncLoop` even on read-only pods to acknowledge schema changes and renew server registration. On the keyspace's first DDL statement, `AcquireMultiKSDDL` starts `ddl.Start(ddl.Normal, sysCtxPool)` (a lazy `cap=64`, `30s` idle `ResourcePool`), transitioning to `"active"`. After `ddl-idle-timeout` with zero active DDL ops, `SleepMultiKSDDLIfIdle` cancels the etcd owner campaign without stopping the workers (`"sleeping"`), and any later DDL seamlessly re-campaigns.
* **LazyStats (`pkg/domain/multiks.go`, `pkg/planner/core/stats/`)**: On first CBO compilation of an uncached user table, `EnsureTableStatsLoaded` performs singleflight table-stats loading (`sh.InitStats` with a 5 s timeout) and `LoadStatsNeededItems` synchronously loads missing column/index histograms inline (`LoadItemsInline`), bypassing global `AsyncLoadHistogramNeededItems`. Un-analyzed tables/items are negatively cached for `multiKSStatsRetryInterval` (5 m) to avoid repeated TiKV round-trips.
* **Shared Isolated `CoprCache` and `InstancePlanCache`**:
  * `pkg/store/copr/store.go` and `coprocessor_cache.go`: A single process-wide `coprCache` (`sharedCoprCacheRef`, sized by `SharedCoprCacheMB`) namespaces keys via `coprCacheBuildKeyWithKeyspace(keyspaceID, copReq)` using a 5-byte `[0xFF, keyspaceID_le32]` tag.
  * In `pkg/multiks/caches.go`, each manager with a positive `SharedPlanCacheMB` owns one plan cache and one eviction worker until shutdown. Each domain uses a `storeUUID\0keyspaceID\0keyspace\0` prefix to isolate keyspace incarnations and evicts its own entries on close.

### Noisy-Neighbor Guardrails and Intra-Tenant Admission

To prevent a single heavy analytical tenant from starving co-hosted OLTP tenants (`pkg/domain/multiks.go`, `pkg/session/multiks.go`):

1. **Memory Blast-Radius Containment**: Each session applies `PerQueryMemQuotaMB` (default 64 MiB) unless overridden, and attaches its statement `MemTracker` to the keyspace's aggregate `ksMemTracker` (`PerKeyspaceMemQuotaMB`, default 256 MiB). Exceeding the tenant aggregate fires `keyspaceMemExceedAction` (`ErrMemoryExceedForInstance`, Error 8175), canceling the allocating query. Note: `ksMemTracker` governs tracked SQL operator allocations; untracked runtime allocations and process-wide shared caches sit outside per-query tracker enforcement.
2. **Intra-Tenant Fast vs. Heavy Concurrency Admission & Cursor Lifecycle**: `classifyMultiKSQuery` categorizes each statement at the AST layer (with physical-plan two-stage refinement planned in the Roadmap for non-indexed `WHERE` scans and large DML):
   * **Bypass (`guard=false`)**: `BEGIN`, `COMMIT`, `ROLLBACK`, `SET`, `USE`, `DEALLOCATE`, `KILL`, `PREPARE` (and restricted internal SQL) so in-flight transactions can always commit or roll back. DDL also bypasses query admission so it can wait for metadata locks without holding a slot needed by the transaction that owns the lock.
   * **Fast OLTP (`guard=true, heavy=false`)**: `SHOW`, `EXPLAIN`, single-table point lookups, and simple DML without subqueries, using dedicated fast headroom reserved above `PerKeyspaceMaxConcurrency`.
   * **Heavy Analytical (`guard=true, heavy=true`)**: joins, aggregations, `GROUP BY`/`ORDER BY`/`DISTINCT`/window functions, subqueries, and unbounded scans, bounded by `ksHeavyQuerySem` (`PerKeyspaceMaxConcurrency`, default 8) and process-wide `globalHeavyQuerySem`.
   * **Unified Slot Ownership (`multiKSQuerySlot`)**: `execStmtResult` and `multiKSPointGetResult` share `multiKSQuerySlot` ownership across `Close()` and `TryDetach()`. Detaching a lazy cursor releases the initial execute slot (so idle cursors never pin slots) and wraps the detached cursor in `admittedCursorRecordSet` so every `COM_STMT_FETCH` (`Next`) re-acquires and releases admission.

### Three-Tier System Variable Isolation and Homogeneous Admission

TiDB historically stored 119+ `atomic` variables in `pkg/sessionctx/vardef/tidb_vars.go` alongside 156 `SetGlobal` hooks and 23 `INSTANCE`-scoped variables in `sysvar.go`. Multi-keyspace mode partitions system variables into three explicit tiers (`pkg/sessionctx/vardef/keyspace_vars.go`, `pkg/sessionctx/variable/variable.go`, `pkg/session/session.go`, `pkg/domain/sysvar_cache.go`):

1. **Tier 1 — Dual-Scope (`GLOBAL | SESSION`) Variables**: Variables with both scopes and no `GlobalConfigName` or `ScopeInstance` (e.g., `tidb_opt_fix_control`, `tidb_partition_prune_mode`, `tidb_redact_log`). `SetGlobalSysVar` validates the value, persists it to the tenant's `mysql.global_variables`, and triggers `rebuildSysVarCache`, updating `baseSystems` for new sessions in that keyspace without executing process-global `SetGlobal` hooks.
2. **Tier 2 — Tenant-Scoped `KeyspaceVars` (`KeyspaceScopedHook = true`)**: Database-level `GLOBAL` controls moved into per-keyspace `vardef.KeyspaceVars` (~40+ atomic fields, <1.5 KiB per keyspace, including `RestrictedReadOnly`, `SuperReadOnly`, `EnableForeignKey`, `EnableCheckConstraint`, `EnableFastCreateTable`, `DDLReorgMaxWriteSpeed`, `SchemaVersionCacheLimit`, `TableCacheLease`, `PagingSizeBytes`, `EnableBindingUsage`, `Analyze*`/`StatsLoad*`, `GlobalSlowLogRules`, `MaxPreparedStmtCountValue`, password validation/history policy, and cloud TTL/Auto-Analyze parameters). `SessionVars` carries a pointer to its Domain's `KeyspaceVars` (`DefaultKeyspaceVars()` in single-tenant mode), and `rebuildSysVarCache` uses `ApplyGlobalHook` to replay hooks without updating aliases. In MultiKS mode, only hooks marked `KeyspaceScopedHook` run.
3. **Tier 3 — Pod-Level / PD Global Variables (Fail-Closed)**: `ScopeInstance` variables (e.g., `tidb_server_memory_limit`, `max_connections`), PD `GlobalConfigName` variables (`tidb_enable_top_sql`, `tidb_source_id`), and unmigrated process-global hooks fail `AllowMultiKSGlobalWrite()`. `SET GLOBAL` and `SET INSTANCE` reject modifications from tenant SQL with `ErrSpecificAccessDenied`.

`TestMultiKSSysVarHookClassification` checks every registered global `SetGlobal` hook against an explicit list of unmigrated hooks. New hooks require review, migrated hooks must leave the list, and instance and PD configuration writes stay blocked.

**Homogeneous Admission Fences (`pkg/session/multiks.go`)**: Because `new_collation_enabled` and `tidb_enable_metadata_lock` affect process-wide codec/charset registries, `checkAndInitMultiKSMDL` and `validateAndInitMultiKSSystemDBBaseline` verify on cold hydration that the keyspace's persisted settings match the Pod admission baseline (`MDL=true`, `collate.NewCollationEnabled()`). Legacy heterogeneous keyspaces are rejected (fail-closed) with an explicit error directing routing to a dedicated Pod, never mutating process-wide state.

### External Workload Coordination and DXF Offload

* **External Workload (`pkg/multiks/manager.go`, `pkg/domain/domain.go`, `pkg/ddl/ddl.go`, `pkg/extworkload/`)**: When `deploymode.IsStarter()` and `[external-workload] enable = true`, `defaultHydrate` creates a per-keyspace `extworkload.Manager` initialized with the keyspace's `keyspacepb.KeyspaceMeta` (stamping `KeyspaceID` and `KeyspaceName` on gRPC headers), binds it directly onto the tenant `Domain` via `MultiKSBootstrapOptions.ExtWorkloadMgr` (without `store.SetOption` side-channels), and calls `session.InitializeExternalWorkloadGCV2`. `DDL.SetExternalWorkloadManager` is synchronized under `extWorkloadMu` (`RWMutex`) so detaching on initialization failure clears both `Domain` and `DDL` references race-free. TTL table registration/deletion and GCV2 scheduling are thereby offloaded per tenant to the external workload controller (note: Auto-Analyze currently has client RPC methods only, without a MultiKS Runtime producer loop yet). If external-workload initialization fails, the current prototype detaches the external manager and continues serving (logged as a degraded state; production alerting/retry is required so GCV2/TTL registration is not silently skipped).
* **DXF Offload & MultiKS Pool `IMPORT INTO` Guardrail (`pkg/executor/import_into.go`)**: Heavy distributed execution (`DXF`) runs in the NextGen `SYSTEM` keyspace rather than inside stateless Starter frontend pool Pods (`StartMultiKS` omits `InitDistTaskLoop`). Both `ImportIntoExec.Next` and `ImportIntoActionExec.Next` (`CANCEL IMPORT JOB`) fail fast with `ErrNotSupportedYet` when `InMultiKSMode` is true, preventing orphaned `mysql.tidb_import_jobs` records or indefinite waits for absent local DXF workers.

### Global-State Elimination and Diagnostic Table Isolation

#### Serving-Path Global-State Elimination

All non-test uses of `config.GetGlobalKeyspaceName()`, `keyspace.GetKeyspaceNameBySettings()`, and `keyspace.GetKeyspaceNameBytesBySettings()` on serving, observability, auth, DDL, and gateway paths are replaced with explicit context/store resolution:

* **Explicit Store/Codec Helpers (`pkg/kv/utils.go`, `pkg/keyspace/username_policy.go`)**: `kv.KeyspaceName(store)`, `kv.KeyspaceInfo(store)`, and `kv.KeyspaceBytes(store)` resolve tenant identity directly from `kv.Storage` and its API v2 codec (without introducing a `pkg/keyspace` -> `pkg/kv` import cycle). `keyspace.GetUsernamePolicyForKeyspace(keyspaceName)` parameterizes Starter `<keyspace>.<user>` validation per tenant.
* **Call-Site Migration**: Statement summary/slow-log recording (`pkg/executor/adapter.go`, `adapter_slow_log.go`), TiFlash system table queries (`infoschema_reader.go`), MySQL handshake/kill/prefetch (`pkg/server/conn.go`, `server.go`), user/privilege DDL (`simple.go`, `grant.go`, `revoke.go`), `ResourceGroupTagger` (`stmtctx.go`, `select.go`, `ddl/job_worker.go`), `ServerInfo.Keyspace` (`serverinfo.WithKeyspace` in `infosync` and `crossks`), DDL task keys (`ddl/index.go`, `dxf/importinto/taskkey/`), `GenKeyExistsErr` key-prefix inspection (`ddl/util/util.go`), `IMPORT INTO` S3 external ID (`planbuilder.go`), `GetDXFSvcTaskMgr` (`dxf/framework/storage/task_table.go`), and skipping single-tenant `setupAutoIDService` when `multiKSDriver != nil` (`pkg/server/http_status.go`). Process-level startup (`cmd/tidb-server/main.go`, `pkg/standby/`, `starter_bootstrap_file.go`) retains settings-based helpers exclusively for single-tenant mode.

#### Per-Keyspace Diagnostic Table Isolation

In multi-keyspace mode, in-memory diagnostic collectors are instantiated per tenant on `Domain` (eliminating both post-query keyspace filtering and cross-tenant noisy-neighbor LRU eviction, and reclaiming automatically on tenant eviction), while pod-shared log readers filter strictly by `kv.KeyspaceName(sctx.GetStore())`:

* **`STATEMENTS_SUMMARY` / `_HISTORY` / `_EVICTED` (`pkg/util/stmtsummary/`, `pkg/domain/domain.go`, `pkg/executor/stmtsummary.go`)**:
  * **In-memory v1 (`StmtSummaryEnablePersistent = false`)**: Each MultiKS `Domain` owns an independent bounded `*stmtsummary.StmtSummaryMap` (`Domain.StmtSummary()`, initially capped at 256 digests). `SummaryStmt` and `stmtSummaryRetriever` read and write directly to `dom.StmtSummary()` via `NewStmtSummaryReaderForMap` and `ToEvictedCountDatum()`, preventing a high-cardinality neighbor from evicting sibling tenants' summaries.
  * **Persistent v2 (`StmtSummaryEnablePersistent = true`)**: Because v2 rotates windows into a shared pod-level disk file, `StmtDigestKey.InitWithKeyspace` namespaces keys by `user` and `keyspaceName`, `evictedByKS` partitions evicted rows per keyspace (`v2/logger.go`), and `MemReader` / `HistoryReader` enforce `SetKeyspaceFilter(ksName)` / `WithHistoryKeyspaceFilter(ksName)`.
* **`SLOW_QUERY` (`pkg/executor/slow_query.go`, `slow_query_cache.go`)**: Slow-log entries emit `# Keyspace_name` and `# Keyspace_ID`. `slowLogChecker.hasKeyspaceAccess` fails closed during `parseLog` (rejecting both mismatched and untagged entries), and `slowQueryKeyOfKeyspace` namespaces the `IN_MEMORY_ORIGINAL_QUERY` plaintext cache by keyspace.
* **`DEADLOCKS` (`pkg/util/deadlockhistory/`, `pkg/domain/domain.go`, `pkg/executor/select.go`, `infoschema_reader.go`)**: Each MultiKS `Domain` owns an independent `*deadlockhistory.DeadlockHistory` (`Domain.DeadlockHistory()`), recorded on deadlock and queried directly by `deadlocksTableRetriever`.
* **`TRX_SUMMARY` (`pkg/session/txninfo/`, `pkg/domain/domain.go`, `pkg/session/txn.go`, `infoschema_reader.go`)**: Each MultiKS `Domain` owns an independent `*txninfo.TrxHistoryRecorder` (`Domain.TrxHistoryRecorder()`), recorded in `LazyTxn` on transaction end and dumped directly by `setDataForTrxSummary`.
* **`TIKV_REGION_STATUS` & `TIKV_REGION_PEERS` (`pkg/store/helper/helper.go`, `pkg/executor/infoschema_reader.go`, `pkg/executor/memtable_reader.go`)**: All PD HTTP region queries (`GetRegions`, `GetRegionsByKeyRange`, `GetRegionsByStoreID`, `GetRegionByID`) pass through `helper.Helper`, which applies `clipRegionToRange` in API v2 to filter out foreign-keyspace regions and clip spanning region boundaries to the current keyspace's range before returning rows (preserving exact in-keyspace table matching).

### Two-Tier Promotion Between Shared Pool and Dedicated Pods

Because every tenant in Tier 1 already stores its data in an isolated TiKV API v2 keyspace, promoting a heavy or heterogeneous tenant to Tier 2 requires **zero data migration**:

1. **Tier 1 (Shared Multi-KS Pool)** handles free, low-load, and bursty agent workspaces with ~100x compute/memory savings and 13–70 ms cold wake.
2. **Tier 2 (Dedicated Light TiDB Pod)** activates on demand from Starter's `--standby` pool (~279 ms) when a tenant crosses sustained QPS/memory thresholds, requires restricted `SET GLOBAL`/`SET INSTANCE` knobs, or uses heterogeneous collation/MDL.
3. **Connection Handoff (Target Protocol)**: TiProxy migrates active client sessions to Tier 2 using Starter's `AuthTiDBSessionToken` (`pkg/sessionctx/sessionstates/session_token.go`, 8-hour token lifetime) signed by `PodRuntime`'s single `LoadSigningCertLoop`. In multi-keyspace mode, `SessionToken` embeds `*uint32 KeyspaceID` (`json:"keyspace-id,omitempty"`) stamped from `kv.APIKeyspaceID(store)` and verified fail-closed during token authentication (`pkg/privilege/privileges/privileges.go`), preventing cross-tenant token replay under shared Pod signing certificates. Tier 1 subsequently drains and evicts the keyspace runtime via `Drain(epoch)` / `Revoke(epoch)` or `IdleTimeout`. (The current playground demonstrates in-memory feature-driven placement; the persisted, recoverable migration state machine is tracked in the Roadmap.)

### Engineering and Code Style Principles

Code introduced or modified for the multi-keyspace pool follows TiDB's `AGENTS.md` and the subsystem's design discipline:

1. **Fix the first point where the contract breaks**: Trace bugs to the owning boundary rather than bolting on downstream workarounds (e.g., keyspace region filtering/clipping lives once on `helper.Helper`, DDL enablement validation lives once in `Config.Valid()`, and query-slot ownership across `Close`/`TryDetach`/fetch lives in `multiKSQuerySlot`).
2. **Keep visibility, scope, and indirection minimal**: Prefer unexported types/helpers (`multiKSQuerySlot`, `admittedCursorRecordSet`, `getPhysicalRegionWithRLock`, `regionBelongsToView`), avoid speculative modes or unused hooks, and omit defensive guards for states production callers cannot construct.
3. **Make APIs hard to misuse**: Separate internal mutable physical access from tenant-facing snapshots (`getPhysicalRegionWithRLock` vs. `GetCachedRegionWithRLock`), and fail closed at external/persisted boundaries (`AcquireHydratedForRPC`, `AllowMultiKSGlobalWrite`, `NewCodecPDClientWithKeyspace`, `WithSharedOracle`).
4. **Concise constraint comments & deterministic `-race` tests**: Inline comments explain non-obvious invariants or concurrency guarantees rather than narrating code. Every correctness fix ships with a regression test verified to fail before the fix and pass under `-race` afterward.

### Compatibility Checklist

* **SQL Features & Optimizer**: Compatible with partitioned tables, clustered indexes, foreign keys, check constraints, async commit / 1PC, plan cache (`scopedInstancePlanCache`), Coprocessor cache, and per-keyspace optimizer bindings (`multiKSBindingCache`).
* **DDL & Metadata**: Full online DDL (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `ADD INDEX`, TTL tables) runs inside hydrated keyspaces with DDL enabled across all switches and lazy worker activation by default.
* **External Components**: Requires TiKV/PD API v2 (`api-version = 2`), PD `GetGCState` API support, and a shared TSO keyspace group across co-hosted keyspaces; integrates with TiProxy (`connect_attrs["keyspace"]` + `AuthTiDBSessionToken`) and Starter's `extworkload` controller.
* **Upgrade / Downgrade**: All metadata persists inside each keyspace's standard `mysql.*` system tables and TiKV keyspace meta. Any tenant keyspace can move between Tier-1 pool Pods and Tier-2 single-tenant Starter Pods without schema or storage conversion; legacy keyspaces with `MDL=OFF` or mismatched `new_collation_enabled` are gated to Tier-2 Pods.

## Test Design

### Functional Tests

* **Transport & Etcd Sharing (`pkg/store/driver/shared_transport_test.go`, `pkg/store/etcd_test.go`)**: Verify `keyspaceCodecClient` metadata/codec isolation, `nonClosingPDClient`, borrowed etcd view non-closing semantics, and `sharedEtcdWatchDemux` prefix stripping and unsubscribe cleanup.
* **Lifecycle & Concurrency (`pkg/multiks/manager_test.go`, `robustness_test.go`, `fuzz_and_audit_test.go`)**: Verify singleflight hydration, canceled handshake isolation, eviction-vs-rehydration serialization, TTL and LRU eviction, `LazyDDL` dormant/active/sleeping/wake transitions, `AcquireHydratedForRPC` fail-closed routing, `classifyMultiKSQuery` fast/heavy separation, and bounded cache eviction.
* **Protocol, Policy & Diagnostics (`pkg/server/driver_multiks_test.go`, `pkg/keyspace/keyspace_test.go`, `pkg/util/stmtsummary/`, `pkg/util/deadlockhistory/`, `pkg/session/txninfo/`, `pkg/executor/`)**: Verify `<ks>.<user>` and `connect_attrs["keyspace"]` routing, per-keyspace username prefix validation, per-keyspace `STATEMENTS_SUMMARY*` (v1/v2), `SLOW_QUERY`, `DEADLOCKS`, `TRX_SUMMARY`, and `IMPORT INTO` fail-fast behavior.

### Scenario Tests

* **Mirror-Keyspace Isolation Suite (`pkg/multiks/mirror_isolation_test.go`)**: Co-hosts `ks_alpha` and `ks_beta` in one `PodRuntime` with identical database/table names, opposite Tier-1/Tier-2 `SET GLOBAL` settings, concurrent DDL/DML, eviction + weak-pointer GC leak verification, heterogeneous `MDL=OFF` / collation fail-closed admission, Pod-scoped `SET GLOBAL` / `SET INSTANCE` rejection, and `extworkload` isolation.
* **End-to-End Live Cluster Suite (`tests/realtikvtest/startertest/multiks_external_test.go`, `TestExternalStarterMultiKS`)**: Runs against a live NextGen PD + CSE TiKV + `tikv-worker` + MinIO cluster with an in-process mock `ExternalWorkloadControllerServer`, validating Starter-only gating, single-port multi-tenant routing, shared transport FD stability, concurrent DDL/DML isolation, `LazyDDL` state transitions, `KeyspaceVars` + diagnostic isolation + `IMPORT INTO` fail-fast, per-tenant `extworkload` gRPC headers (`Ping`, `RegisterTTLTask`, `DeleteTTLTableInfo`), and LRU/TTL eviction + cold re-hydration data durability.

### Compatibility Tests

* Verify both Classic (`-tags intest`) and NextGen (`-tags nextgen`, `NEXT_GEN=1`) compilation and test suites, with `-race` enabled across `pkg/multiks`, `pkg/keyspace`, `pkg/util/stmtsummary`, `pkg/util/deadlockhistory`, and `pkg/session/txninfo`.
* Verify single-tenant Classic, Dedicated, and Starter non-multi-keyspace paths remain unchanged when `[multi-keyspace] enabled = false`.

### Benchmark Tests

Measured against live local API v2 PD + TiKV clusters:

1. **In-Process MultiKS Runtime Scalability (`N = 1..100` keyspaces)**:
   * `N=100`: **+1.21 MB/KS `RssAnon`** (+0.62 MB/KS `HeapAlloc`), **+0 goroutines/KS at the shared `client-go` `KVStore` layer** (a full MultiKS `Domain` still runs 4 per-keyspace background loops: `loadSchemaInLoop`, `mdlCheckLoop`, `infoSyncerKeeper`, and `multiKSCacheWatchLoop`), **~0 mC/KS idle CPU**, **13.3 ms** mean cold wake, and **99.5% Domain object-graph heap reclamation** after eviction (shared `RegionCache` / `CoprCache` entries decay separately via TTL/LRU).
2. **20-Keyspace Phase 1 vs. Phase 2 Comparison (1 conn/KS)**:
   * Cold-wake + first SQL: **69.89 ms avg** (P50 69.04 ms, P99 75.06 ms).
   * Live `HeapAlloc`: **2.75 MB/KS** (DDL dormant) / **3.16 MB/KS** (all 20 DDL active), down 39–47% from Phase 1.
   * Idle CPU: **0.67 mC/KS** (DDL dormant) / **2.50 mC/KS** (all 20 DDL active), down 35–77%.
   * Mixed workload throughput: **1,612.5 QPS**, 0 errors.
3. **50-Keyspace High-Density Stress Test (50 KS + 100 Connections on One Process)**:
   * Steady state (DDL dormant): **113.36 MB total `HeapAlloc`** (2.27 MB/KS gross; **+1.81 MB/KS incremental** over ~22.9 MB empty-process baseline, incl. 2 conns/KS), **40.00 mC total idle CPU** (0.80 mC/KS gross; **+0.60 mC/KS incremental** over ~10 mC baseline), **127 FDs** (100 client + 27 shared backend FDs).
   * Peak throughput: **11,085 QPS** (111,793 ops, **0 errors**).
   * Idle connection footprint: **249 KB per idle connection + session**; 50/50 TTL eviction completed in 3.01 s returning to 165 goroutines and 27 FDs.
4. **20-Keyspace Phase 3 Guardrail A/B Benchmark (`max-procs=4`, 19 light tenants + 16x heavy JOIN storm)**:
   * Light-tenant throughput under storm: **3,714.1 QPS / P99 15.84 ms** (vs. 1,272.1 QPS / P99 45.94 ms unguarded — **2.92x QPS, 2.90x lower P99**).
   * Storm peak memory: **212.9 MB heap / 875.8 MB RSS** (down 74% heap / 33% RSS).
   * Pathological ~140 MB `GROUP_CONCAT` OOM query: **100% contained (`Error 8175`)** with zero impact on co-hosted tenants.
   * Shared `CoprCache` warm scan: 17.80 ms -> **1.49 ms** (**11.95x speedup**, 100% keyspace-isolated); steady post-workload idle density: **2.87 MB/KS**.
5. **25-Keyspace 2C/4G Mixed Live Stress Test (`c5a71b3359` + `client-go` `394e36a`, 23 OLTP + 2 heavy 4-way JOIN storm)**:
   * OLTP throughput: **6,455.7 QPS** (P50 `3.11 ms`, P99 `11.16 ms`), Heavy storm throughput: **125.5 QPS**, **0 errors**.
   * Peak process footprint: **118.4 MiB Heap / 318.8 MiB RSS / 63 FDs**; `TIKV_REGION_PEERS` foreign keyspace leak = **0**; `CLUSTER_PROCESSLIST` scoped cleanly.
   * Full eviction (`POST /multi-keyspace/evict`): 25/25 keyspaces evicted (`702 -> 135 goroutines`, `63 -> 31 FDs`); post-evict cold re-hydrate latency: **74.7 ms**.

## Impacts & Risks

* **Impacts**:
  * Reduces compute and memory footprint for sparse/agentic multi-tenant deployments by two orders of magnitude while preserving physical keyspace isolation and sub-100 ms cold wake.
  * Establishes explicit `PodRuntime` and per-keyspace `Manager` (`runtimeEntry`) boundaries alongside `KeyspaceVars`, eliminating process-global configuration bleed across co-hosted tenants.
* **Risks & Mitigations**:
  * **Incomplete global-state isolation**: Any un-audited package-level mutable state could leak across tenants. *Mitigation*: Fail-closed `AllowMultiKSGlobalWrite()`, `AcquireHydratedForRPC`, and `MirrorKeyspace` automated cross-tenant isolation tests.
  * **Per-keyspace CPU scheduling fairness**: Go's runtime schedules goroutines uniformly across a shared process; a tenant saturating all `GOMAXPROCS` cores can still increase tail latency for neighbors despite `PerKeyspaceMaxConcurrency`. *Mitigation*: Intra-tenant fast/heavy query admission, bounded operator concurrency, and Tier-2 promotion via TiProxy for sustained heavy tenants.
  * **Storage capacity / hot-region skew**: Co-hosting many keyspaces shares underlying PD/TiKV clusters; storage-layer hotspots require standard TiKV scheduling and Tier-2 compute isolation.
  * **Cold bootstrap latency for brand-new keyspaces**: First-ever SQL bootstrap remains ~2.3–2.5 s when initializing `mysql.*` tables from scratch (mitigated operationally via a pre-bootstrapped keyspace warm pool).

## Investigation & Alternatives

* **0.1C / 160–256 MB Single-Tenant Micro-Pods**: Rejected as the primary tier due to Linux CFS 10 ms/100 ms throttling (30x DML P99 regression, 9x slower startup, OOM kills at 160 MB) and $O(N_{\text{awake}})$ baseline memory overhead. Retained as **Tier 2** using burstable CPU limits for promoted heavy tenants.
* **Single-Keyspace Logical Multi-Tenancy (`DATABASE`-per-tenant)**: Rejected as the long-term architecture because shared DDL queues degraded 8-way concurrent DDL by 3x, namespace collisions broke `CREATE DATABASE` semantics, and tenants lost independent keyspace branching, PITR, GC, and zero-copy Tier-2 promotion.
* **Naive Multi-`Domain` with Separate `TiKVDriver`s**: Rejected because unshared `pd.Client`/`RPCClient`/etcd pools cost +38 goroutines and +1.77 MB per keyspace and hit DXF/infosync/vardef singleton conflicts.
* **External DDL Worker Service (`run-ddl = false`)**: A future external DDL service would need to handle owner management and consume submitted jobs. Until then, multi-keyspace configuration rejects `run-ddl = false`.

## Unresolved Questions

1. **Pre-bootstrapped Keyspace Pool & CSE Snapshot Cloning**: Should sub-100 ms new-tenant provisioning rely on a control-plane pool of pre-bootstrapped blank keyspaces (re-keyed via `starter_bootstrap_file`), or storage-layer copy-on-write cloning in NextGen CSE?
2. **Process-Wide CPU / RU Fair Scheduling (Validated via Go Runtime PoC)**: Beyond `PerKeyspaceMaxConcurrency` semaphores, a lightweight ~230-line Go 1.27.3 runtime patch (`g.tenantID` zero-alloc inheritance + per-tenant sliding-window CPU accounting + work-conserving `lowRunq` with 1:20 aging and 2ms preemption) was benchmarked on a 2C/4G (`GOMAXPROCS=2`, `CPUQuota=200%`) TiDB MultiKS server (14 normal tenants @ 140 QPS TiKV PointGet + 2 noisy tenants saturating 200% CPU). Across 3 paired rounds, normal-tenant median P50 dropped from `232.9 ms` to `5.14 ms` (`-97.8%`, 45x) and P99 dropped from `577.3 ms` to `21.38 ms` (`-96.3%`, 27x), while noisy-tenant heavy query throughput increased `+8.2%` (`686 -> 742`) and idle work-conserving throughput remained intact (`195` vs `189` queries/5s). An additional `mallocgc` allocation-throttling variant (`CPU+Alloc`) was also tested and rejected: under work-conserving scheduling it did not meaningfully reduce GC cycles (`-1.1%`) or CFS throttling (`-4.2%`) and slightly regressed P99 (`21.4 ms -> 41.2 ms`) and GC pause (`+12%`). Thus, the CPU-only runtime patch is a validated medium-term option if mid-heavy tenants are retained on shared Pods instead of promoted to Tier-2 Dedicated Pods.
3. **Auto-Promotion Thresholds in TiProxy**: What exact telemetry signals (`MemConsumedBytes`, `ActiveQueries`, `RejectedQueries`, CPU time, or restricted `SET GLOBAL` errors) should drive automated Tier-1 to Tier-2 promotion policies?
4. **Idle DDL and etcd overhead**. The DDL dispatch loop now backs off idle fallback polls to 15 seconds while local and remote notifications still wake it immediately. MultiKS shares one etcd lease and keepalive loop per Pod, endpoint group and TTL across owner, server-info and schema-version sessions. Two architecture changes remain.
   - Fully stop DDL with `ddl.Stop()` after extended `sleeping` and return to `dormant` to reclaim roughly 7 worker goroutines and 2.4 MB of `sysCtxPool` memory per keyspace.
   - Move Cloud Starter DDL execution to dedicated DDL-only Pods. Set `run-ddl = false` on Shared Pool Pods so tenants stay permanently `dormant` at roughly 0.6 mCPU and 2.3 MB per keyspace.

## Production Readiness Roadmap (Prototype -> 2609 NextGen Cloud Starter)

Target baseline is **2609 NextGen Starter** (`release-nextgen-202609`, using PD `GetGCState`, `extworkload`, and `starter_bootstrap_file`; Starter v1 `tidb-cse` 8.5 upgrades one-way in-place via `cse-nextgen` to 2609 NextGen, so legacy 8.5 Etcd `SafePointV2` and `tidbworker`/`Scaler` compatibility shims are intentionally excluded). Position the shared pool as an **additional Starter compute backend coexisting with Dedicated NextGen Pods**, sized initially for **~200+ active hydrated tenants per Pod** (deferring 500–1,000+ extreme-density rewrites until needed).

### Completed 2609 NextGen Core P0 & High-ROI P1/P2 Foundations

* **Placement Authorization & Epoch Fencing (`pkg/multiks/placement.go`, `http.go`, `manager.go`)**: Immutable `CloudTenantContext`, monotonic `Reserve`/`Drain`/`Revoke(epoch)` lifecycle, optional fail-closed `require-placement` admission, `Reserve(warm)` failure rollback, `EvictKeyspace` pin check (`isEvictableLocked`), 4-state runtime tracking (`active`, `connected_idle`, `warm_idle`, `draining`), and lightweight single-keyspace HTTP responses (no STW `ReadMemStats` on control-plane RPCs; `SnapshotStatus` uses STW-free `runtime/metrics.Read`).
* **Unforgeable KeyspaceID-Keyed RU Attribution (`pkg/multiks/ru_dispatcher.go`, `pkg/session/`, `pkg/server/`)**: Store-bound per-`KeyspaceID` RU routing with default production accounting (`+0 goroutines/KS`), locked `PlacementResourceGroup` preventing `mysql.user`/`SET RESOURCE GROUP`/hint spoofing, and online `Reserve` group-update continuity.
* **MCS PD Multi-TSO-Group & Shared Transport Hardening (`client-go/tikv/shared_cluster.go`, `internal/locate/`)**: Refcounted per-`tso_keyspace_group_id` `Oracle` pooling (keeping `RPCClient`/`RegionCache`/`SafeTS` Pod-wide singleton), 16-sample Min-TTL `RegionCache` eviction (preventing hot-prefix bulldozing), zero-alloc `[viewStart, viewEnd)` `regionBelongsToView`, monotonic `SharedSafeTSCache` with immediate initial refresh, and removal of redundant `ClusterTransport` double-singleflight caching.
* **Watch Continuity, Safe LazyDDL, & Cross-Tenant GC/Memory Isolation (`pkg/store/etcd.go`, `pkg/domain/multiks.go`, `pkg/kv/txn.go`, `pkg/server/`)**: `sharedEtcdWatchDemux` `WithRev(lastRev+1)` reconnect continuity (eliminating lost-event windows and thundering herds) + `<-do.exit`-interruptible backoff; `SleepMultiKSDDLIfIdle` unfinished-DDL-job guard; per-`Domain` `internalSessions` + per-store `innerTxnStartTsBox` GC isolation; `rpcServer.createSession` `ksMemTracker` attachment; read-only `SystemTZ`/collation baseline validation; stop mutating global `vardef.SchemaCacheSize` in MultiKS mode; context-aware fast `newDomain` retry.
* **Connection, Concurrency & Indexing Guardrails (`pkg/multiks/manager.go`, `pkg/server/server.go`, `pkg/session/multiks.go`)**: `per-keyspace-max-connections` (default `32`), per-keyspace `Server.clientsByKS` index ($O(M_{\text{ks}})$ processlist/MDL scans), stricter `classifyMultiKSQuery` (unbounded `UPDATE`/`DELETE`, large `LIMIT`, bulk `INSERT`, `WITH` CTEs), and MultiKS concurrency defaults (`tidb_executor_concurrency = 2`, `tidb_distsql_scan_concurrency = 4`).
* **Session Token Signing & Runtime Consolidation**: Single Pod-level `LoadSigningCertLoop` (`+0 goroutines/KS`) with fail-closed `*uint32 KeyspaceID` binding in `AuthTiDBSessionToken`, `DDL.SetExternalWorkloadManager` `extWorkloadMu` sync, `Domain.multiKS *multiKSDomainState`, `multiKSQuerySlot` detached cursor admission, and `helper.Helper` `clipRegionToRange`.

### Remaining Cloud Integration Gates (Before Production Rollout)

1. **Provisioning Bootstrap & Branch/Restore Privilege Reset**: Run Cloud bootstrap (`starter_bootstrap_file`) and branch/restore privilege reset in an independent Provisioning/Bootstrap Worker (or MultiKS-compatible bootstrap gate) before a keyspace enters Serving, ensuring schema/bootstrap version alignment with Dedicated 2609 Pods.
2. **Strict SEM, Audit Identity & Tiered Metering**: Align with Cloud Starter Strict SEM (`RESOURCE GROUP`, `Placement Policy`, `FLASHBACK CLUSTER`, password policy minimums) so forbidden Cloud SQL is rejected rather than triggering Tier-2 promotion; isolate Serverless Audit policies with immutable Cloud tenant identity; emit tiered observability (Pod Prometheus, Top-K tenant metrics, independent billing/metering event stream).
3. **Storage & MCS PD Live Protocol Verification**: Verify mixed-keyspace `BatchCommands` multiplexing on NextGen CSE storage and dynamic online TSO keyspace-group migration across live MCS PD groups.
4. **Persistent Two-Tier Migration Coordinator & Auto-Analyze Producer**: Persist `Reserve -> Warm -> Pin -> Publish -> ACK -> Drain -> Transfer -> Evict -> Release` in the control plane (distinguishing new-connection switch, transparent `SessionStates` migration, and bounded drain for non-migratable sessions); add an external event-driven Auto-Analyze task producer (no periodic polling inside MultiKS Pool).
5. **Malicious SQL Defense & Blast-Radius Containment (TiDB-Side)**: Protect co-hosted tenants from adversarial SQL probing for TiDB panics or crashes via four TiDB-side layers: (a) **Trust-tiered pools** physically separating newly registered/untrusted free accounts from established/paid tenants; (b) **Poison-pill detection & quarantine** tracking per-tenant `recover()` panics/compile timeouts in `pkg/multiks` (quarantining repeat offenders) plus control-plane/TiProxy in-flight tenant intersection across Pod crashes; (c) **Frontend & goroutine hardening** enforcing strict AST depth, SQL length, expression-node, and compile-time limits alongside static lint checks forbidding bare `go func()` without `util.Recover` in `pkg/executor`, `pkg/planner`, `pkg/expression`, and `pkg/distsql`; and (d) optional **Go runtime tenant-panic fallback** (`gp.tenantID != 0` interception before `fatalpanic` paired with tenant eviction and graceful Pod rotation).

### Future Scale-Out Optimizations (Deferred Beyond 200+ Tenants/Pod)

Tracked for future expansion if single-Pod target density grows from ~200+ toward 500–1,000+ active tenants:

1. **`ConnectedIdle` Reclaim & Async Eviction Pool**: Coordinate `connected-idle-timeout` with TiProxy `EnableZeroBackend` / `SessionToken` connection suspension so idle client pools cannot pin `MaxActive`, and offload LRU/TTL `dom.Close()` into a bounded async eviction worker pool.
2. **`InfoSchema V2` Pod-Shared `tableCache`, Virtual Table B-Tree Bypass & Cold Metadata Freezing (`noscan-frozen`)**: Share a bounded cross-keyspace `Sieve` `tableCache` (`shared-schema-cache-mb`) and short-circuit `TableByName`/`TableByID` to `sharedVirtualSchemas` so ~350 static virtual tables are not duplicated into per-tenant B-Trees. In addition, a real-TiDB 200-tenant × 100-table (`20,000` `model.TableInfo` / `300,000` `model.ColumnInfo`) `InfoSchemaV2` benchmark on `GOMAXPROCS=2` validated freezing idle tenant metadata into pointer-free `[]byte` (`noscan-frozen`, zero Go runtime changes): plain JSON reduced scannable heap by `95.5%` (`183.8 -> 8.35 MiB`), GC mark CPU by `94.0%` (`589.7 -> 35.6 ms`), and RSS by `22.8%` with `15.0 ms` median single-tenant thaw (100 tables); JSON + zstd reduced HeapAlloc by `94.3%` and RSS by `79.0%` (`296 -> 62 MiB`, `15.4 ms` thaw, best paired with `GOMEMLIMIT`/`GOGC` tuning). Paired with a 44-line `runtime.ScavengeHint` patch, bulk release returned `~16 MiB` RSS to the OS within `1s` with `0` extra GC (`Stock` returned `0`). By contrast, `runtime.ShrinkSelfStack()` was rejected after real 512-connection `tidb-server` testing showed only `3.08 MiB` net steady-state stack savings after one GC while causing `-12.9%` to `-24.5%` PointGet QPS regressions on active connections.
3. **Full DDL worker teardown**. Reclaim idle workers and `delRangeMgr` after extended sleep as described in [Unresolved Questions](#unresolved-questions).
4. **Two-Stage Physical-Plan Query Admission**: Escalate non-indexed full-table scans from Fast to Heavy admission after `Compile` produces the physical plan.

## Upstream Merge Strategy (General Precursor PRs)

When preparing to upstream this work to `master` (cross-reviewed independently by Antigravity and Codex), split out general, self-contained PRs **from `master` by problem** (not by prototype commit history) before submitting the Multi-Keyspace Pool RFC/feature:

1. **Phase 1 — Independent Correctness & Hardening PRs (parallel across `client-go` and TiDB, zero Multi-KS dependency)**:
   * **`client-go` C1**: Revalidate expired regions before deletion in `RegionCache.gcRoundFunc()` (pointer + TTL recheck under write lock; move regression test into standard `region_cache_test.go`).
   * **`client-go` C2**: Fix API v2 `LocateEndKey` for empty end keys (`getKeyspaceEndRegion` handling upper-bound boundaries).
   * **`client-go` C3**: Validate keyspace metadata (`ENABLED`, non-V3 identity, name match) in `NewCodecPDClientWithKeyspace`.
   * **TiDB T1**: Scope `InfoSchema V2` `loadTableSF` singleflight to `Data` (with deterministic `synctest` regression test).
   * **TiDB T2**: Scope `stats` sync-load singleflight (`globalStatsSyncLoadSingleFlight`) to `statsSyncLoad` (without `LoadItemsInline`).
   * **TiDB T3**: Coalesce concurrent privilege cache misses in `EnsureActiveUser` via per-handle singleflight.
   * **TiDB T4**: Reduce per-session allocations via lazy initialization of prepared/lock/role maps (with allocations/session benchmark).
   * **TiDB T5**: Scope PD HTTP region diagnostics to the current keyspace in `helper.Helper` (`clipRegionToRange`).
2. **Phase 2 — General Single-Tenant Performance & Hygiene PRs (gated on ordinary TiDB benchmarks, without Multi-KS feature flags)**:
   * **TiDB T6**: Optimize `InfoSchema V2` full-load index construction (`indexBatch` + skip virtual tables from Sieve cache; exclude `sharedVirtualSchemas` global cache).
   * **TiDB T7**: Idle connection I/O buffer reuse (`bufWriterPool` / `ReleaseIdleWriter` / allocator pooling for normal connections, without `MultiKSReaderSize=4KB`).
   * **TiDB T8**: Share immutable `baseSystems` sysvar snapshots via copy-on-write for normal sessions (decoupled from `KeyspaceVars`).
   * **`client-go` C4**: Adaptive `RegionCache` GC scanning (bounded up to 4096/round, separate from C1 with perf data).
   * **TiDB T9** (parallel track): Propagate `bootstrap`/`upgrade` errors instead of `MustNil`/`Fatal` (split into 3 mechanical PRs).
   * **Selective**: Store-based keyspace helpers (`pkg/kv/utils.go`) migrated incrementally along active call chains (avoiding unused helpers).
3. **Hold for Phase 3 (Multi-KS Feature RFC — Do NOT Upstream Early)**:
   * `client-go`: `SharedCluster`, `NewKeyspaceView`, `WithMaxCachedRegions`, `WithLazyTxnSafePoint`, shared Oracle/SafeTS, and fixes specific to the new shared-cache model.
   * TiDB: `pkg/multiks/`, `ClusterTransport`, `EtcdPool`, `KeyspaceVars`, `sharedVirtualSchemas`, scoped plan/binding/copr caches, tenant-scoped diagnostic collectors, `SessionToken` keyspace binding (compatibility contract needs dedicated review), `LazyDDL` / `Domain.multiKS` / `[multi-keyspace]` config.
   * Cross-repo order: land `client-go` Phase 1/2 -> bump `client-go` in TiDB -> land `SharedCluster` RFC in `client-go` -> bump `client-go` -> land TiDB `ClusterTransport` / `EtcdPool` / MultiKS runtime / pool lifecycle (never ship local `go.mod` `replace`).
