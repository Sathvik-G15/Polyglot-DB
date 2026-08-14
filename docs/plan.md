# PolyglotDB Implementation Plan (Revised Architecture)
**Last Updated:** August 03, 2026 (Tier 1 + Tier 1.5 + Tier 2 correctness fixes + Phase 3.5 Filter DSL complete)

> **⚠ Audit note for this snapshot.** This plan documents Phases 3, 3.5, and 4 as
> *delivered*. Static review of the repository at this time finds **Phase 1
> and Phase 2 (plus Phase-2 reconciliation) implemented in code**. Phase-3
> gRPC surface (RangeScan / PatternQuery / Subscribe / Cluster.Status) is
> **fully implemented** with `QueryServiceImpl` and `SubscriptionServiceImpl`
> present. Phase-3.5 (Filter DSL) is **fully implemented and wired** as of
> August 2026 (`query.expr.*` + `QueryServiceImpl` filter plumbing, 52 tests
> pass). Phase-4 (FaultHook wired, crash-window tests, YCSB benchmarks) is
> **partially implemented or planned**.
>
> **July 13, 2026 update:** Tier 1 correctness fixes (6 items) and Tier 1.5 audit
> follow-ups (5 items, F1–F5) have been implemented and tested. See
> `../AUDIT.md` for the updated D/I/M matrix.
>
> **July 30, 2026 update:** Tier 2 audit follow-ups (PR-10 through PR-13)
> have landed — see `../flaws-phase1-phase2.md` for the full write-ups:
>
> * **PR-10** removed the duplicate `txn.commit()` in `LMDBEngine.put` that
>   had been masquerading as a Windows-only `BufferMustBeDirectException`
>   and silently causing every LMDB write to fail through a bogus
>   map-grow retry path.
> * **PR-11** fixed `HashEngine.loadFromDisk` to repopulate the per-stripe
>   `LRUSource` maps after a restart — pre-fix, per-stripe LRU eviction
>   was silently defeated because every `lru.size()` was 0 even though
>   the global `map` could hold millions of entries.
> * **PR-12** wired the `WalModeSelector` in every `KVStore` constructor
>   (single-node, replication-only, hybrid) — pre-fix, the group-commit
>   worker machinery was unreachable from production and every write
>   went through the per-write fsync path despite every docs paragraph
>   claiming async was the default.
> * **PR-13** flipped `WriteCoordinator.effectiveMode()`'s no-selector
>   default from `SYNCHRONOUS` to `ASYNC_GROUP_COMMIT` to match the
>   docs and `WAL.resolveMode`'s no-selector default.
>
> Full test suite: **431 passing, 25 platform-skipped** (up from 414
> plan-claimed and 390 audited).
>
> **July 31, 2026 update:** Phase-2 audit pass — P2-Bug1 through P2-Bug4
> closed:
>
> * **P2-Bug1** `EpochStore.bump()` no longer throws on lower-or-equal
>   incoming values; the store is a high-water mark and the per-source
>   fence lives in `ReplicationManagerImpl.highestSeenEpochBySource`.
> * **P2-Bug2** `LeaderElectionService.ownsLease()` now enforces
>   `leaseTimeoutMs` via a daemon lease-ticker that refreshes a
>   `lastLeaderSeenAtNanos` watermark while `server.isLeader()`.
> * **P2-Bug3** `ReplicationManagerImpl.start()` wraps
>   `scheduleAtFixedRate` in try/catch and shuts down the executor on
>   failure (no leak on exception).
> * **P2-Bug4** `LeaderOnlyStateMachine.takeSnapshot()` captures
>   `currentTerm` once at the top and reuses the local for both the
>   meta file and the in-memory `lastAppliedTermIndex`.
>
> Full test suite: **433 passing, 24 platform-skipped** (1 newly
> enabled test in `LeaderElectionServiceTest`).
>
> **August 1, 2026 update:** Phase-2 hardening sweep — Actions 1–8:
>
> * **Action 1** added a regression test for the P2-Bug4 fix and
>   incidentally fixed `LeaderOnlyStateMachine.parseIndexFromDir`'s
>   off-by-one in dash index (`<=` → anchored `indexOf('-', prefixLen)`).
> * **Action 2** verified `LeaderElectionService.close()` shuts down
>   the ticker for BOTH branches (pre-fix the multi-node lease ticker
>   was leaked).
> * **Action 3** added `EpochStore` silence regression test pinning
>   the P2-Bug1 fix.
> * **Action 4** reduced `PartitionAndLeaseTest` cluster size from 3
>   to 2 for 4 partition-free tests (62 s → 46 s suite runtime).
> * **Action 5** added `BoundedPushQueue` and a worker pool to the
>   push loop — per-peer bounded queues (capacity 256) + 2 daemon
>   workers + non-blocking offer + rate-limited WARN. Default-ON.
> * **Action 6** added `HashEngine` async prefetch capability (new
>   ctor overload + `prefetchAsync(ExecutorService)`).
>   `KVStore.Builder` wiring deferred to a follow-on.
> * **Action 7** re-enabled `KVStoreBuilderValidationTest.localOnlyEnginesArePermitted`
>   (the underlying LMDB double-commit was closed in PR-9; the
>   `@Disabled` was stale).
> * **Action 8** added `SnapshotTransferService` interface +
>   `NoOpSnapshotTransfer` default; `ReplicationManagerImpl.markPeerForStaleResync`
>   routes through it (Phase-4 I12 stub).
>
> Full test suite: **451 passing, 24 platform-skipped** (up from
> 433 at the P2-Bug1..4 baseline; +18 new tests across Actions 1, 2,
> 3, 5, 6, 7, 8).
>
> **August 1, 2026 update (PR-18, Phase-3 audit sweep):**
> Second-pass audit (5 parallel explore agents) surfaced P0/P1/P2/P3
> issues beyond the Phase-2 sweep. All P0 (correctness) and P1
> (must-fix-before-Phase-3) items are now closed:
>
> - **P0-1** `ClusterIdentity.assertAndPersist` fsync of tmp file before
>   atomic rename (was: doc promised, code did not — broke **I9**).
> - **P0-2** `HybridConfig.validate()` enforces cross-config consistency
>   (nodeId equality, peer-set subset, shared/parent-child dataDir, no
>   port collision).
> - **P0-3** `KVStore.Builder` rejects `hybridConfig + secondary/hash`.
> - **P0-4** `ControlPlaneServer.getCurrentLeaderId()` reads from
>   `getDivision(gid).getInfo().getLeaderId()` (was: stale in-memory
>   field — leader-id trailer could be the old leader forever).
> - **P0-5** `ControlPlaneProperties` setters `synchronized` (was: cross-field
>   race in `lease < election` check — broke **I7**).
> - **P0-6** `MetricsServer.stop()` shuts down its daemon executor (was:
>   non-daemon leak per startup).
> - **P0-7** `KVStore` hybrid ctor rolls back on `LeaderElectionService
>   .start()` failure (was: wal + engine leaked).
> - **P0-8** `ReplicationManagerImpl.markLocalAndPush` routes through
>   `BoundedPushQueue` (Action 5 back-pressure contract).
> - **P1** items: `KVStore.doClose` reordered (peerConn first, then
>   repMgr, then truncator — watermark must be quiescent); watermark
>   seeded BEFORE `recover()` in hybrid ctor; `ReplicationConfig`
>   duplicate node check; `StalePeerManager` rate-limit + `floorSeq`
>   validation; `NoOpSnapshotTransfer` rate-limit per-peer (was
>   per-class); `SecondaryOverflowJournal` raf-leak fix;
>   `WAL.close()` nulls `appendBus`; `LeaderElectionService.close()`
>   post-close guard (illegal-state exception, not silent broken
>   state); `ReplicationManager.stop()` drains per-peer push queues.
> - **P2/P3** items: 3 dead exception classes deleted; Netty server +
>   ControlPlane server idempotent `stop`; `HashEngine.close` cancels
>   `prefetchFuture`; `WALTruncator` tmp-delete catch logs WARN.
>
> Full test suite: **470 passing, 24 platform-skipped** (+19 from PR-18).
> See `AUDIT.md` and `flaws-phase1-phase2.md` PR-18 row.

---

## Current Status

| Phase | Theme | Code Status |
|---|---|---|
| Phase 1 | Multi‑Engine Core | ✅ Complete in code |
| Phase 2 | Hybrid Leader Election + Fenced Mesh Replication | ✅ Complete in code |
| Phase 3 | External API Layer (`gRPC: Put/Get/Delete/Exists/RangeScan/PatternQuery` + `Cluster.Status` + `Subscription.Subscribe` + `polyglotdb serve`) | ✅ **COMPLETE** — proto defines all 8 RPCs; `KVStoreServiceImpl`, `QueryServiceImpl`, `SubscriptionServiceImpl`, `GrpcServer` (TLS-aware) present; `polyglotdb serve` wired for single-node + hybrid (`--hybrid --hybrid-config=<path>`); `HybridConfig.load(Properties/Path)` factory reads `cluster.conf`-style properties and constructs `ControlPlaneConfig` + `ReplicationConfig` end-to-end. |
| Phase 3.5 | Server‑Side Filter DSL (`query/expr/*.java`, `FilterExpr`, FILTER on `RangeScan`/`PatternQuery`) | ✅ **COMPLETE** — `query/expr/ExprLexer|ExprParser|ExprAST|ExprEvaluator|ExprCompiler|ExprException` present; `FilterExpr` proto message defined (field 10 on both requests); `QueryServiceImpl.rangeScan`/`patternQuery` compile the filter at the entry boundary and evaluate per row; `value_as_string` gate enforced at evaluate time; 52 tests pass (ExprTest 27 / FilterDeterminismTest 7 / FilterRangeScanTest 14 / FilterPatternQueryTest 4). |
| Phase 4 | Operational Hardening (`FaultHook` + crash‑window tests + YCSB benchmarks) | ⚠️ **PARTIAL** — `FaultHook` + 6/7 window tests present; `bench/ycsb/` **present** with all 5 named workloads + HdrHistogram capture (see `-Pbenchmark` row below); the remaining crash-window tests (`TruncationCrashTest`, `EpochUpdateCrashTest`, `StalePeerResyncCrashTest`, `StalePeerFullSnapshotResyncTest`) and `WalBackpressureTest`/`WalGcNoOomTest` are absent. |
| **Tier 1** | 6 correctness fixes (WALWatermark monotonicity, WALIndex O(n)→O(log n), GroupCommit CAS race, WriteCoordinator WalMode dispatch, SecondaryOverflowJournal, engine-commit throttle) | ✅ Complete in code + tests (`c02c966`, `f3c1642`, `7e91bb1`, `1e75b90`, `1302dce`) |
| **Tier 1.5** | 5 audit follow‑ups (F1–F5: counter reset, throttle flag atomicity, WALIndex race, sentinel, KVStore close) | ✅ Complete in code + tests (`6a90770`, `e9dae89`, `ef4aedc`, `1e5b0a0`) |
| **Tier 2** | 4 audit follow‑ups (PR-10 LMDB double-commit, PR-11 HashEngine LRU loadFromDisk, PR-12 WalModeSelector wiring, PR-13 WriteCoordinator effectiveMode default) | ✅ Complete in code (July 30, 2026) |
| **Tier 2.5** | 8 Phase-2 hardening actions (P2-Bug1..4 closed July 31; Actions 1–8 closed August 1 — see PR-17 in `flaws-phase1-phase2.md`) | ✅ Complete in code + tests (August 1, 2026) |
| **Tier 3** | 8 P0 + 6 P1 + 5 P2 + 2 P3 Phase-3 audit items (ClusterIdentity fsync, HybridConfig.validate, Builder hybrid+secondary guard, ControlPlaneServer.getCurrentLeaderId, ControlPlaneProperties sync, MetricsServer executor shutdown, KVStore hybrid ctor rollback, markLocalAndPush back-pressure, doClose ordering, ReplicationConfig dup check, StalePeerManager rate-limit, NoOpSnapshotTransfer per-peer rate-limit, SecondaryOverflowJournal raf leak, WAL.close appendBus, LeaderElectionService.close post-close, ReplicationManager.stop drain; Netty idempotency, dead exception classes, HashEngine prefetch cancel, WALTruncator tmp delete WARN) | ✅ Complete in code + tests (August 1, 2026) |
| **Tier 4** | Phase-3 wire-up — `HybridConfig.load(Properties)` + `load(Path)` properties factory, `polyglotdb serve --hybrid --hybrid-config=<path>` CLI bridge, integration tests for both | ✅ Complete in code + tests (August 1, 2026) |
| M3 | Hybrid vault (5 multi‑node partition tests) | ⚠️ **PARTIAL** — 5 tests under `integration/hybrid/`; 15 claimed in plan text |

**Current architecture in code:**

* WAL‑authoritative multi‑engine storage + Netty mesh replication +
  Raft control‑plane leader election (hybrid model).
* Engines: `RocksDBEngine` (primary/LSM, internal WAL disabled),
  `LMDBEngine` (secondary/B‑Tree, `MDB_NOSYNC`), `HashEngine`
  (in‑memory cache with optional binary file persistence).
* Replication: Netty push/pull + idempotent seq + pull‑repair + lag
  tracking; epoch fence at network ingress in `ReplicationChannelHandler`.
* gRPC: `kvstore.proto` (all 8 RPCs), `KVStoreServiceImpl`,
  `QueryServiceImpl`, `SubscriptionServiceImpl`, `GrpcServer`.

**Tests Passing (verified at audit time, August 1, 2026):**

* Default profile (`mvn test`) → **466 passing, 24 platform-skipped**
  (PR-18 Phase-3 audit sweep already landed; this Phase-3 wire-up adds
  +11 tests across 2 files: HybridConfigTest +7 load(Properties)
  cases, ServeCmdHybridBootstrapTest +4 CLI bridge cases).
* `-Phybrid-tests` profile in WSL → adds the 15 `integration/hybrid/`
  tests on top of the default 466 = **481 passing, 24 skipped**;
  `PartitionAndLeaseTest` suite runtime reduced from 62 s to 46 s
  after Action 4 (3-node → 2-node for the 4 partition-free tests).
* `-Pbenchmark` profile → **5** workloads with HdrHistogram CSV —
  `bench/ycsb/` contains all 5 named YCSB workloads
  (`WriteHeavyWorkloadTest` / `ReadHeavyWorkloadTest` /
  `RangeHeavyWorkloadTest` / `MixedWorkloadTest` (50/35/15 locked) /
  `PartitionChurnWorkloadTest`) plus harness classes
  (`ZipfianKeyGen`, `WorkloadDefinition`, `OperationHistograms`,
  `WorkloadRunner`, `WorkloadReport`). The older
  `bench/ThroughputMicrobenchTest` (4 cases) remains as the v0
  regression bench. (Aug-14 reconcile: earlier text claimed the
  `bench/` package was a single test; the YCSB suite has since landed.)

> **August 1, 2026 update (PR-19, Phase-3 wire-up):**
> Closed the Phase-3 CLI bridge gap. Three changes:
>
> - **`HybridConfig.load(Properties)` / `load(Path)`** (new in
>   `hybrid/HybridConfig.java`): parses the `cluster.conf`-style
>   properties schema (`node.*`, `cluster.*`, `replication.*` +
>   `ratis.peers`, `ratis.group.id`), constructs the inner
>   `ControlPlaneConfig` and `ReplicationConfig`, runs
>   `HybridConfig.validate()`, and returns a ready-to-use
>   `HybridConfig`. 7 new unit tests in `HybridConfigTest` cover
>   happy path, group-id forwarding, missing/rogue/malformed
>   `ratis.peers`, validation failure propagation, file-path load,
>   and missing-file error.
> - **`ServeCmd --hybrid` wired** (`cli/ServeCmd.java`): the
>   `openStore(args)` stub no longer throws
>   `IllegalStateException`; it now loads `HybridConfig.load(args.hybridConfigPath)`,
>   logs the resolved control-port / http-port / peer set, and
>   hands it to `KVStore.Builder.hybridReplication(...)`. 4 new
>   tests in `ServeCmdHybridBootstrapTest` cover missing config
>   path, valid config (store opens + `clusterStatus()` reachable),
>   missing config file (precise error), and malformed
>   `ratis.peers`.
> - **Phase-3 status**: row in Current Status table moved from
>   "stubbed" to "✅ COMPLETE" — proto, generated stubs, server
>   side (8 RPCs), TLS-aware `GrpcServer`, single-node CLI, and
>   hybrid CLI bridge all present and tested.
>
> Phase-3.5 Filter DSL landed (August 2026). See `./phase-3.5-filter-dsl.md`.

**Targeted tests verified (July 13, 2026 sweep):** 39 tests pass covering
WALIndex, WAL, WriteCoordinator, WALWatermark, and WALEngineIntegration
(`mvn test -Dtest="...WALIndexTest,...WALTest,...WriteCoordinatorTest,
...WriteCoordinatorThrottleLogTest,...WALWatermarkClusterHasTest,
...WALWatermarkMonotonicTest,...WALEngineIntegrationTest"`).

**Full-suite verified (July 30, 2026 sweep):** `mvn test` runs 431
tests, 0 failures, 0 errors, 25 skipped. The PR-10 through PR-13 fixes
exercise the group-commit worker on every `KVStore` deployment and
correct the LMDB/HashEngine pre-fix bugs.

> Phase 3 gRPC surface (QueryServiceImpl, SubscriptionServiceImpl) is
> **present in code** contrary to earlier audit notes. This document
> reflects the corrected status.

---

## Phase-3 Surface (planned)

gRPC `KVStore` (Put / Get / Delete / Exists / RangeScan / PatternQuery) +
`Cluster.Status` + `Subscription.Subscribe`, served by
`polyglotdb serve --port <port> --data-dir <path>` with graceful SIGTERM
shutdown. Respects hybrid model — single-writer + eventual consistency; no
`LINEARIZABLE` / `FOLLOWER_SAFE` / leader-only modes.

## Phase-3.5 Filter DSL (planned)

Server-side predicate push-down on `RangeScan` and `PatternQuery`.
Constrained grammar (`== / != / < / <= / > / >= / AND / OR / NOT`), four
fields (`key`, `seq`, `value.size`, `value_as_string`), 8 KiB source cap,
AST depth ≤ 256, synchronized `LinkedHashMap` LRU cache (max 256),
`value_as_string` gated at evaluate-time by `value_is_utf8`. Spec:
`./phase-3.5-filter-dsl.md`.

## Phase-4 Operational Hardening (planned)

* **Fault injection seam.** `testutil/FaultHook` exposes typed windows
  (WAL_TRUNCATOR_BEFORE_FSYNC / BEFORE_RENAME / BEFORE_LAST_TRUNCATED_BUMP,
  EPOCH_GUARD_\* 3 windows, SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP).
  Producer-side guards short-circuited at JIT via the `Boolean.getBoolean("test.mode")`
  system property. New tests must be launched with `-Dtest.mode=true`.
* **Crash-window tests.** `TruncationCrashTest`, `EpochUpdateCrashTest`,
  `StalePeerResyncCrashTest` (9 cases) assert recoverable state across the
  seven dangerous windows.
* **Stale-peer full-snapshot resync.** `StalePeerFullSnapshotResyncTest`
  (4 cases) exercises `StalePeerManager` → `ReplicationManagerImpl.onStalePeerNotice`.
* **Cross-engine determinism.** `FilterDeterminismTest` upgraded so on
  hosts where LMDB opens successfully, all three engines must match the
  same `(key,value)` stream in identical order.
* **WAL stress.** `WalRetentionShrinkTest` (5 cases), `WalBackpressureTest`
  (4 cases), `WalGcNoOomTest` (1 case).
* **YCSB-style benchmarks.** ✅ **Delivered** — `bench/ycsb/` with `ZipfianKeyGen`
  (deterministic seed), HdrHistogram latency capture, per‑workload
  + summary CSV writers. Five JUnit suites under `-Pbenchmark`:
  `WriteHeavyWorkloadTest`, `ReadHeavyWorkloadTest`, `RangeHeavyWorkloadTest`,
  `MixedWorkloadTest` (50/35/15 — locked), `PartitionChurnWorkloadTest`.
  (Aug-14 reconcile: previously listed as planned/absent.)

For the invariant definitions see `./invariants-phase2.md` (I1–I9) and
`./invariants-phase4.md` (I10–I15 + §4.4).

---

## Archived Draft (legacy 4‑phase plan)

> **This section is retained verbatim from the original pre-M0 plan for
> historical context only.** It is **not** the authoritative roadmap; the
> authoritative roadmap is the unified 5‑phase model above.

### ✅ Phase 1: Multi‑Engine Foundation (Completed)
* RocksDB (Authoritative Value Store) — durable, WAL‑ordered, range support, snapshot‑capable.
* LMDB (Secondary Index Engine) — range scans, ordered lookups, derived projection from WAL.
* HashEngine (Hot Key Accelerator) — fast point lookup metadata, derived projection, optional persistence.

### ✅ Phase 1.2 WAL‑Centric Model
* Monotonic sequence numbers.
* Idempotent per-engine apply via `appliedSeq`.
* Read reconciliation via WAL tail.
* Backpressure via `MAX_LAG`.
* WAL GC via cluster watermark.

### ✅ Phase 1.3 Mesh Replication
* Netty push/pull, idempotent via sequence, pull-repair, lag tracking, peer state machine.

### ✅ Phase 2: Hybrid Leader Election & Fenced Mesh Replication (Complete)
```text
Raft (Control Plane)
   └─ Elects leader; replicates leaderId + term
Netty Mesh (Data Plane)
   └─ Replicates WAL entries; fenced by leaderEpoch
```
* **Control plane (Raft).** Small Raft group per cluster. Replicates
  `currentLeader`, `currentTerm`. **No data replication.** Uses Ratis.
* **Fencing mechanism.** Every WAL entry carries `leaderEpoch`.
  Followers reject stale epoch. `highestSeenEpoch` persisted via
  `epoch.meta`. Leader self-fencing via lease. Lag-gated elections.
  PreVote enabled.
* **Crash safety.** `epoch.meta` atomic tmp+rename+fsync. Checksum
  validated. Corruption fallback safe. Bootstrap epoch required on
  cold start.
* **WAL retention.** Truncate before `clusterAppliedWatermark`. Detect
  stale peers. Full resync via RocksDB snapshot. Rebuild LMDB + Hash
  from authoritative store.

---

## Updated System Guarantees

| Property | Status |
| :--- | :--- |
| Single-writer safety | ✅ (Phase 2 in code; invariant I1 in `./invariants-phase2.md`) |
| Split-brain prevention | ✅ (fencing) |
| Eventual consistency | ✅ |
| Linearizable reads | ❌ |
| Majority-ack writes | ❌ |
| Multi-engine projection | ✅ |
| Deterministic replay | ✅ |
| Snapshot recovery | ✅ |
| Stale-peer resync | ✅ |
| Bounded WAL growth | ✅ |
| Server-side predicate push-down | ✅ Delivered (`./phase-3.5-filter-dsl.md` — Phase 3.5 wired into `RangeScan`/`PatternQuery`) |
| Cross-engine identical output | ✅ Delivered (`FilterDeterminismTest` verifies identical filtered stream across stores) |
| `value_as_string` eval gate | ✅ Delivered (`ExprEvaluator` throws `EVAL_GATE_VIOLATION` when `value_is_utf8=false`; covered by `ExprTest` + `FilterRangeScanTest`) |
| WAL truncation atomicity | ✅ Delivered (`./invariants-phase4.md` I10 — `WALTruncator` tmp→fsync→ATOMIC_MOVE; 3 FaultHook windows + `CrashesWALTruncatorTest`) |
| Epoch persistence atomicity | ✅ Delivered (`./invariants-phase4.md` I11 — `EpochStore` tmp→fsync→ATOMIC_MOVE; 3 FaultHook windows + `CrashesEpochStoreTest`) |
| Stale-peer full resync correctness | ⚠️ Partial (`./invariants-phase4.md` I12 — `NoOpSnapshotTransfer` stub wired; full snapshot-transfer tests absent) |
| No partial apply after crash window | ⚠️ Partial (`./invariants-phase4.md` I13 — FaultHook `SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP` wired; dedicated crash test absent) |
| Backpressure correctness under failure | ❌ Planned (`./invariants-phase4.md` I14) |
| Bounded memory under GC pressure | ❌ Planned (`./invariants-phase4.md` I15) |
| YCSB-style benchmark coverage | ✅ Delivered (`./invariants-phase4.md` §4.4 — `bench/ycsb/` 5 workloads run via `-Pbenchmark`; HdrHistogram CSV capture) |

---

## ✅ Removed From Old Plan

* ❌ Full Raft data-plane replication
* ❌ Composite synchronous state machine
* ❌ Raft snapshot integration for storage
* ❌ `FOLLOWER_SAFE` reads
* ❌ `LINEARIZABLE` read mode
* ❌ Dual transport stacks per write path
* ❌ Multi-authoritative engines

---

## Core Identity (Unchanged)

PolyglotDB is a **WAL-authoritative, multi-engine distributed storage system
with Raft-backed leader election and fenced mesh replication**.

* Not CP.
* Not pure AP.
* Hybrid with single-writer safety.

---

## 🚧 Phase 3 (planned)

### Week 1 — gRPC Core
* Define proto: CRUD + basic query only (no cluster consistency modes).
* Remove `LINEARIZABLE` / `FOLLOWER_SAFE` / leader-only reads.
* Hybrid model: eventual-consistency + single-writer safety.
* gRPC server: single KVStore binding, no Raft-specific RPC surface.
  RPCs:
  - `Put`, `Get`, `Delete`, `Exists`, `RangeScan`, `PatternQuery`.
* Cluster Status RPC exposing `leaderId`, `term`, `localAppliedSeq`, `meshLag`.

### Week 2 — Query Engine
* Prefix queries, range queries.
* Filter expressions (optional v1).
* Streamed results.
* WAL overlay on reads; deterministic merge logic.

### Week 3 — Subscriptions
* Event bus fed from WAL append.
* Pattern subscriptions; stream over gRPC.
* Resume token = WAL sequence number; no reliance on Raft index.

---

## 🚧 Phase 4 (planned)

* **4.1 Partition test matrix** — leader isolated; majority isolated;
  asymmetric split; restart during election; crash during epoch update;
  crash during WAL truncation; crash during stale-peer resync.
* **4.2 Stale peer recovery tests** — peer offline beyond retention;
  RocksDB snapshot transfer; rebuild projections; full convergence.
* **4.3 WAL stress** — retention window shrink; artificial lag;
  backpressure; no OOM; GC correctness.
* **4.4 Performance benchmarking (YCSB)** — write‑heavy / read‑heavy /
  range‑heavy / mixed / partition‑churn. Metrics: throughput, lag
  window, lease expiry, resync time, truncation latency.

---

## 🚧 Phase 5 (optional, deferred)

* Each shard has its own WAL + mesh replication + optional control-plane Raft group.
* No cross‑shard consensus in Phase 5 by design.

---

## ✅ Phase 3.5 — Server‑Side Filter DSL (delivered)

See `./phase-3.5-filter-dsl.md` for the locked spec.

| Knob | Value |
| :--- | :--- |
| Operators | `== != < <= > >=` and `AND OR NOT` (uppercase keywords) |
| Literals | `"string"`, integer (base 10, optional sign), `true` / `false` |
| Fields | `key` (string), `seq` (long), `value.size` (int), `value_as_string` (string, gated) |
| Source cap | 8 KiB (`ExprLexer.MAX_SOURCE_LEN`) |
| AST depth | ≤ 256 |
| Cache | synchronized `LinkedHashMap` LRU, max 256 entries |
| `value_as_string` | rejected at evaluate-time if `value_is_utf8=false` |
| Errors | `ExprException` with `Kind` codes; all map to gRPC `INVALID_ARGUMENT` |
| Determinism | identical data ⇒ identical `(key,value)` stream in identical order |
| Performance | not asserted by a hard budget |

Grammar (BNF):

```
expr      := or
or        := and ( OR and )*
and       := not ( AND not )*
not       := NOT not | atom
atom      := '(' expr ')' | cmp
cmp       := IDENT op scalar
op        := '==' | '!=' | '<' | '<=' | '>' | '>='
scalar    := STRING | INTEGER | BOOLEAN
```

**Components (planned):** `query/expr/ExprLexer.java`, `ExprParser.java`,
`ExprAST.java`, `ExprEvaluator.java`, `ExprCompiler.java`,
`ExprException.java`.

**Wire surface (planned):** `FilterExpr { string expr = 1; bool value_is_utf8 = 2; }`
appended to `RangeScanRequest` and `PatternQueryRequest`.

**Caveats (planned):**

* No per-row perf budget.
* Field validation at evaluate-time (not compile-time).
* Unknown fields throw at evaluation; `QueryServiceImpl` maps to `INVALID_ARGUMENT`.
* Cross-engine determinism on Windows is partial — LMDB may fail to open.

---

## Phase-3.5 Caveats / Deliberate Non‑Goals

* No subexpressions on `value_as_bytes`.
* No arithmetic in the DSL (`+ - * /`).
* No negation at the LHS (`-5 == seq`) — sign only on literal integers.
* No cross-engine `client_attested_result` mode; remains eventual consistency.
* No NSP-style evaluation pipelines.
* No per-row µs budget (introducible in 3.6 without public-surface change).

---

## See Also

* `./invariants-phase2.md` — I1–I9 (Phase‑2 correctness contract).
* `./invariants-phase4.md` — I10–I15 + §4.4 (Phase‑4 crash/operational contract).
* `./phase-3.5-filter-dsl.md` — Phase‑3.5 locked spec.
* `./testbed-ci.md` — Testbed / CI invariant map and surefire profile rules.
* `../AUDIT.md` — Per‑item done/implemented/missing status (this audit snapshot).
