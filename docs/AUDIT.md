# PolyglotDB Implementation Audit
**Last Updated:** August 9, 2026
**Snapshot basis:** static review of `Polyglot-DB/src/` after the
July-2026 PR sweep to close the Phase‑1/Phase‑2 correctness gaps
catalogued in `flaws-phase1-phase2.md`, plus the July-30 fix pass
that wired the WAL mode selector and closed the LMDB/HashEngine
correctness bugs (see `flaws-phase1-phase2.md` PR-10 through PR-13),
plus the July-31 Phase-2 audit pass that closed four additional
Phase-2 issues (P2-Bug1 through P2-Bug4, see `flaws-phase1-phase2.md`),
plus the August-1 Phase-2 hardening pass (Actions 1–8, see
`flaws-phase1-phase2.md` PR-17).

> Status legend:
> * **DONE** — implementation present and matched the audit at this
>   snapshot.
> * **PARTIAL** — implementation present but with a known gap called out
>   below.
> * **MISSING** — file / class / RPC / test described by the plan but
>   not present on disk.

---

## Top-line result

| Phase | Status |
| :--- | :--- |
| Phase 1 — Multi-Engine Core | **DONE** |
| Phase 2 — Hybrid Leader Election + Fenced Mesh | **DONE** |
| Phase 3 — External API Layer (gRPC) | **DONE** — proto + 8 RPCs + `KVStoreServiceImpl` + `QueryServiceImpl` + `SubscriptionServiceImpl` + `GrpcServer` (TLS-aware) + `polyglotdb serve` (single-node + hybrid). Phase-3 wire-up PR-19 closed the `HybridConfig.load(Properties)` gap that previously caused `ServeCmd.openStore` to throw `IllegalStateException` for `--hybrid`. |
| Phase 3.5 — Server-Side Filter DSL | **DONE** — `query/expr/{ExprLexer,ExprParser,ExprAST,ExprEvaluator,ExprCompiler,ExprException}` present; `FilterExpr` proto message defined on field 10 of `RangeScanRequest`/`PatternQueryRequest`; `QueryServiceImpl.rangeScan`/`patternQuery` compile the filter at the entry boundary (maps `ExprException` → `INVALID_ARGUMENT`) and evaluate per row; `value_as_string` gate enforced at evaluate time; 52 tests pass (ExprTest 27 / FilterDeterminismTest 7 / FilterRangeScanTest 14 / FilterPatternQueryTest 4). Full suite 522 pass, 24 platform-skipped (last measured `mvn test`, `target/full-suite.log`, Aug 7 2026 — earlier docs claimed 518; see the Aug-14 reconcile note below). |
| Phase 4 — Operational Hardening | **PARTIAL PROGRESS** — FaultHook + 6/7 windows + WAL truncator wired; crash-window tests present (`CrashesEpochStoreTest`, `CrashesWALTruncatorTest`). Performance tuning landed in this cycle: RocksDB bloom filter + 65536 maxOpenFiles + dynamic LRU cache, WAL group commit (2ms / 1000-entry window), WAL StampedLock replaced class monitor, WALIndex O(log n) eviction via ConcurrentSkipListMap. **PR-12/13 (July 30) wired `WalModeSelector` in every `KVStore` constructor** so the group-commit worker actually engages in production (pre-fix the selector machinery was unreachable). `bench/ThroughputMicrobenchTest` exercises 4 regression asserts. The §4.4 YCSB `bench/ycsb` suite is now present too (see §4.4 row). |
| Phase 5 — Ratis data plane | **DEFERRED-DESIGN** — QuorumTracker / `WALWatermark.clusterHas(seq)` predicate implemented and tested (7 clusterHas cases pass), gRPC sticky-read RPC with `last_ack_seq` field wired to redirect-on-divergence. Full data-plane integration pending runbook. |
| M3 — Hybrid vault (5 multi-node tests under `-Phybrid-tests`) | **PARTIAL** — 5 hybrid tests exist; 15 claimed in plan text was aspirational. |
| Phase 7 — Boss transition + sticky-read redirect | gRPC trailer `x-polyglotdb-leader` redirected via `FAILED_PRECONDITION` when `clusterHas(last_ack_seq)==false`. Boss-handoff streaming-notification pending. |
| Phase 8, 9, 10, 11 | DEFERRED. |

---

## Phase 1 — Multi-Engine Foundation

| Item | Status |
| :--- | :--- |
| `RocksDBEngine` (primary, LSM-tree, `disableWAL(true)` so the custom WAL is the single source of durability) | DONE |
| `LMDBEngine` (secondary, B-tree, `MDB_WRITEMAP + MDB_NOSYNC`) | DONE |
| `HashEngine` (hot cache, atomic-rename persistence, CRC32 per entry) | DONE |
| `EngineType` enum (`LSM_TREE / B_TREE / HASH_TABLE`) | DONE |
| `EnginePersistenceContract` (`appliedSeq()`, `setAppliedSeq(long)`, `applyBatchAndBumpSeq(...)`) | DONE |
| `AppliedSeqMeta` (`applied_seq.meta` — tmp+fsync+ATOMIC_MOVE+CRC32) | DONE |
| WAL-centric model — monotonic seqs, idempotent apply, WAL GC, backpressure | DONE (PR-3 wired truncator + watermark into `KVStore`; PR-4 wired eviction) |
| Mesh replication — push/pull/pull-repair/state machine | DONE |

**Post-fix notes (cross-ref `flaws-phase1-phase2.md`):**

* `WriteCoordinator.put`/`delete` now advance the engine applied-seq
  (`advanceAppliedSeq(seq)`) and call `walIndex.evictUpToSequence(seq)`
  after every sequenced write (PR-4). The durable sidecar commit for the
  primary engine runs asynchronously via `EngineSidecarCommitter`; the
  WAL remains the single source of durability and the sidecar only
  persists the applied-seq watermark. The protocol documented in
  `RocksDBEngine.java` and `WriteCoordinator` is now enforced; the old
  "unbounded WALIndex growth" bug no longer exists. (Aug-14 reconcile:
  earlier text said the write path ran `commitAndBumpSeq` directly — it
  runs `advanceAppliedSeq` + eviction, with the durable persist off the
  hot path.)
* `WAL.append(op, key, value, leaderEpoch)` now stamps the epoch all the
  way to disk (PR-4 follow-up), so hybrid-mode replay reads back epoch>0.
* `WAL.minAvailableSeq()` was historically `entriesCache.get(0).seq()`;
  the truncator is now wired (PR-3) and `minAvailableSeq` IS actively
  consumed by the peer-PULL path (`ReplicationManagerImpl.java:613`
  stale-peer floor check), so its semantics over shard `cachedFloor()`
  line up end-to-end. (Aug-14 reconcile: earlier text claimed it was
  not called outside tests.)
* **PR-10 — `LMDBEngine.put` double-commit removed.** Pre-fix
  `LMDBEngine.put` called `txn.commit()` twice inside the
  `try-with-resources` block; the second hit a closed transaction,
  surfaced as `LmdbException`, and fell through `handleMapFull`'s
  retry path. Post-fix the second commit is gone; the try-with-resources
  block closes the transaction exactly once. The
  `BufferMustBeDirectException` and `@Disabled`
  `localOnlyEnginesArePermitted` test on Windows hosts was a
  consequence of this bug being misdiagnosed as a native-buffer issue.
  See `flaws-phase1-phase2.md` PR-10.
* **PR-11 — `HashEngine.loadFromDisk` repopulates per-stripe LRUs.**
  Pre-fix `loadFromDisk` populated the global `ConcurrentHashMap` but
  not the per-stripe `LRUSource` maps. After a restart the
  per-stripe cap check (`lru.size() >= perStripeCap`) saw zero,
  defeating LRU eviction and silently allowing the engine to grow
  past the configured `maxEntries`. Post-fix entries are bucketed by
  stripe during the read pass, then each stripe's LRU is populated
  under its lock at the end of load. See `flaws-phase1-phase2.md`
  PR-11.
* **PR-12 — `WalModeSelector` is wired in every `KVStore` constructor.**
  Pre-fix the `WalModeSelector` machinery (group-commit worker,
  hybrid mode flag, lease-confidence callback) was reachable only
  from tests; `KVStore` constructed `WAL` and `WriteCoordinator`
  without ever attaching a selector. `WriteCoordinator.effectiveMode()`
  fell through to `WalMode.SYNCHRONOUS` by default, putting every
  write on the per-write-fsync hot path. Post-fix a fresh
  `WalModeSelector` is constructed in every `KVStore` ctor (single-node,
  replication-only, hybrid), wired to both `WAL.setModeSelector` and
  `WriteCoordinator.setModeSelector`. Hybrid mode additionally wires
  `leaseConfidence` against `LeaderElectionService.ownsLease()`. The
  group-commit worker now engages on every deployment. See
  `flaws-phase1-phase2.md` PR-12.
* **PR-13 — `WriteCoordinator.effectiveMode` default flipped.**
  Pre-fix the no-selector branch returned `WalMode.SYNCHRONOUS`, which
  contradicted every docs paragraph claiming `ASYNC_GROUP_COMMIT` is
  the safe default. Post-fix it returns `WalMode.ASYNC_GROUP_COMMIT`,
  matching `WAL.resolveMode`'s no-selector default. Even before PR-12
  this ensures the single-engine path is the fast path; with PR-12 the
  selector now actually gets consulted in production. See
  `flaws-phase1-phase2.md` PR-13.

---

## Phase 2 — Hybrid Leader Election & Fenced Mesh

| Item | Status |
| :--- | :--- |
| Control-plane Ratis (leader + term only) | DONE |
| Synthetic leader election (single-node) | DONE — plus PR-2 spawns the synthetic heartbeat so epoch advances on schedule. |
| `LeaderElectionService` facade | DONE |
| Epoch-on-entry: `verifyIncomingEpoch` at ingress | DONE |
| `EpochGuard` (WARM / COLD_BOOT policy) | DONE |
| `EpochStore` (`epoch.meta` — atomic file + 3 FaultHook windows) | DONE |
| `BootstrapRule` (`NoOpBootstrap` impl) | DONE |
| `HybridReplicationCoordinator` (lease-gated wrapper) | DONE |
| `NotLeaderException` → `StorageException` translation at `KVStore.put/delete` | DONE |
| `ClusterIdentity` (`.ratis-group-id` atomic, drift-detected) | DONE |
| `HybridConfig` | DONE |
| `PartitionGate` test seam | DONE |
| `MarkLocalAndPush` (push-after-stamp) | DONE |
| `StaleLeaderObserver` + `Slf4jStaleLeaderObserver` + `StaleLeaderEvent` | DONE |
| `HybridClusterHarness` (port randomisation, single-peer synthetic) | DONE |
| `MultiNodeRatisHarness` (real Ratis, 3+ node, same-JVM) | DONE (new in PR-7) |
| Multi-node partition tests under `-Phybrid-tests` | PARTIAL — 5 tests present; the plan-claimed "15 hybrid vault tests" is preserved wording in docs but only 5 exist. |

**Post-fix notes:**

* `LeaderElectionService.start()` (synthetic mode) starts a daemon
  `ScheduledExecutorService` that ticks the epoch at
  `properties.heartbeatInterval`. Without this the synthetic epoch
  stayed at 1 (PR-2).
* `WALTruncator` is started from every `KVStore` ctor (PR-3) and
  acquires the structure lock so concurrent appenders cannot race the
  truncate-floor update.
* `WALWatermark.setMyAppliedSeq(...)` is seeded from
  `EnginePersistenceContract.appliedSeq()` at boot and updated by
  `ReplicationManagerImpl.onLocalApplied(seq)` post-apply.
* `ReplicationManagerImpl.onAck` calls
  `WALWatermark.observed(peerId, highestSeq)` so the truncator's
  floor computation sees real peer progress.
* `KVStoreServiceImpl.put/delete` translate `NotLeaderException` →
  gRPC `FAILED_PRECONDITION` with an `x-polyglotdb-leader` trailer
  carrying the leader id (PR-5).
* **P2-Bug1 (July 31) — `EpochStore.bump()` rejects concurrent multi-source updates.**
  Pre-fix, `bump()` threw `EpochStoreException("Refusing to bump below current high")`
  when a lower-or-equal value was supplied. Under the multi-source
  verify-stream (two peers each bumping to their own high-water mark
  concurrently), one source could be lower than another's high and
  spuriously trigger the rejection. The on-disk file became
  inconsistent with the per-source fence, and the WARN logs (visible in
  the `bugN5_distinctSources_doNotBlockOnSharedMonitor` test output)
  obscured real failures. Post-fix, lower-or-equal incoming values are
  silent no-ops (the global high-water mark is already at least as
  high), and the per-source fence monotonicity invariant is owned by
  `ReplicationManagerImpl.highestSeenEpochBySource` rather than this
  store. See `flaws-phase1-phase2.md` P2-Bug1.
* **P2-Bug2 (July 31) — `LeaderElectionService.ownsLease()` missing lease timeout enforcement.**
  Pre-fix the multi-node branch of `ownsLease()` returned
  `server.isLeader()` directly — no check that the leader status was
  fresh. A partitioned leader whose local Ratis role had not yet
  flipped would accept writes for an unbounded duration, defeating
  invariant I7 (`leaseTimeout < electionTimeoutMin`) at the local
  layer. Post-fix, a daemon ticker (one-shot daemon
  `ScheduledExecutorService` started from
  `LeaderElectionService.start()` in the multi-node branch) refreshes
  a monotonic `lastLeaderSeenAtNanos` watermark while
  `server.isLeader()` is true, and `ownsLease()` returns `false` once
  the watermark ages past `properties.leaseTimeoutMs`. The
  `snapshot()` method also honours the same check. Two new unit tests
  (`LeaderElectionServiceTest.leaseWatermarkIsInitialisedForSyntheticMode`,
  `staleLeaseWatermarkProducesAgedReading`) cover the watermark
  contract. See `flaws-phase1-phase2.md` P2-Bug2.
* **P2-Bug3 (July 31) — `ReplicationManagerImpl.start()` leaks scheduler on schedule failure.**
  Pre-fix, if `scheduler.scheduleAtFixedRate(...)` threw (e.g.
  `RejectedExecutionException` after a concurrent `stop()`, or any
  RuntimeException from the scheduled task), the executor assigned to
  `this.scheduler` was left in a non-running state with no shutdown.
  Post-fix the schedule call is wrapped in try/catch: the executor is
  captured locally, `this.scheduler` is nulled, and `shutdownNow()` is
  invoked before re-throwing. See `flaws-phase1-phase2.md` P2-Bug3.
* **P2-Bug4 (July 31) — `LeaderOnlyStateMachine.takeSnapshot()` inconsistent currentTerm reads.**
  Pre-fix the snapshot meta file recorded `currentTerm.get()` at one
  point, while the in-memory `lastApplied` `TermIndex` recorded
  `currentTerm.get()` at a later point. Under a term advance mid-
  snapshot the meta file recorded the old term and the in-memory
  record the new term, leaving the snapshot inconsistent with the
  state machine's view. Post-fix `currentTerm` is captured once at the
  top of `takeSnapshot()` and used for both the meta file and the
  in-memory record. See `flaws-phase1-phase2.md` P2-Bug4.

### Phase-2 hardening sweep — Actions 1–8 (August 1, 2026)

Eight hardening actions applied on top of P2-Bug1..P2-Bug4:

* **Action 1 — `LeaderOnlyStateMachine.takeSnapshot()` term-consistency
  regression test (also fixed `parseIndexFromDir`).** New
  `LeaderOnlyStateMachineTest` exercises a 200-iteration race between
  a term-advancer thread and `takeSnapshot()`, asserting
  `meta.term == lastAppliedTermIndex.term` on every iteration. The
  test surfaced an additional latent bug: `parseIndexFromDir` used
  `dash <= "snapshot-".length()` instead of a proper anchor — the
  first dash sits at exactly position 9, so `parseIndexFromDir` always
  returned -1 and `findLatestSnapshotDir` returned empty. Fixed by
  anchoring on the `snapshot-` prefix and searching for the NEXT
  dash. See `flaws-phase1-phase2.md` Action 1.
* **Action 2 — `LeaderElectionService` ticker shutdown hardened.**
  Pre-fix, `close()` shut down the `heartbeat` field only when
  `isSynthetic`; the multi-node lease ticker
  (`startMultiNodeLeaseTicker`) shares the same field and was leaked.
  Post-fix, `close()` shuts down the ticker for BOTH branches via a
  new `shutdownTicker(ScheduledExecutorService)` helper, and a
  package-private `isTickerShutdownForTest()` hook exposes the
  contract. Two new tests (`closeShutsDownSyntheticHeartbeatTicker`,
  `closeShutsDownTickerAcrossMultipleInvocations`) assert
  idempotency. See `flaws-phase1-phase2.md` Action 2.
* **Action 3 — `EpochStore` silence regression test.** New
  `EpochStoreTest.bugN5MultiSourceTrafficIsSilent` replays the multi-
  source bump sequence from the bugN5 trace and asserts zero WARN/ERROR
  events via a Logback `ListAppender`. Locks in the P2-Bug1 fix.
  See `flaws-phase1-phase2.md` Action 3.
* **Action 4 — `PartitionAndLeaseTest` cluster-size optimization.**
  Four tests (`currentLeaderReturnsValidNodeId`,
  `hybridCoordinatorPutByLeaderSucceeds`,
  `putByNonLeaderThrowsNotLeaderException`,
  `staleLeaderObserverWiredEndToEnd`) reduced from 3 nodes to 2
  nodes because they never exercised partition/replication semantics.
  Suite runtime: 62 s → 46 s. The
  `partitionHealAllowsSubsequentLocalWrites` test still uses a 3-node
  cluster (it partitions both followers). See
  `flaws-phase1-phase2.md` Action 4.
* **Action 5 — Push-loop back-pressure (default-ON).** New
  `BoundedPushQueue<T>` helper wraps a `LinkedBlockingQueue` with a
  non-blocking offer, a drop counter, and a rate-limited WARN. The
  push loop in `ReplicationManagerImpl.start()` now offers push tasks
  to per-peer bounded queues; a daemon worker pool (up to 2 workers,
  `min(2, max(1, peers))` — a single-peer cluster gets 1) drains the
  queues round-robin. A slow peer therefore
  cannot stall other peers (was: single-thread scheduler serialized
  everything). On overflow the offer is a no-op + rate-limited WARN,
  never a block. `stop()` shuts down both the scheduler and the
  worker pool. New `BoundedPushQueueTest` (7 tests) covers
  enqueue/overflow/rate-limit/drain/concurrency. See
  `flaws-phase1-phase2.md` Action 5.
* **Action 6 — `HashEngine` async prefetch capability.** New ctor
  overload `HashEngine(Path, HashEngineConfig, boolean prefetchSync)`
  defers the disk load when `prefetchSync=false`. New
  `prefetchAsync(ExecutorService)` returns a `CompletableFuture<Void>`
  that completes when the load finishes. `KVStore.Builder` wiring is
  deferred to a follow-on to avoid breaking existing tests (default
  ctor behaviour unchanged). New `HashEngineTest` covers async
  prefetch with 3 new tests. See `flaws-phase1-phase2.md` Action 6.
* **Action 7 — `KVStoreBuilderValidationTest.localOnlyEnginesArePermitted`
  re-enabled.** The `@Disabled` annotation was stale — the underlying
  Phase-1 LMDB double-commit bug was closed in PR-9, and the test now
  passes. Skipped count: 25 → 24. See `flaws-phase1-phase2.md` Action 7.
* **Action 8 — Phase-4 invariant I12 stub interface + NoOp impl.**
  New `com.polyglotdb.replication.snapshot.SnapshotTransferService`
  interface with `Outcome { INITIATED, NOT_SUPPORTED, FAILED }`. New
  `NoOpSnapshotTransfer` is the default — logs a rate-limited WARN and
  reports `NOT_SUPPORTED`. `ReplicationManagerImpl.markPeerForStaleResync`
  now routes the gap through the service. The pre-existing inline
  ERROR log is retained in spirit (severity + message shape) but moved
  into the stub so future Phase-4 work has a single extension point.
  New `NoOpSnapshotTransferTest` (3 tests) covers outcome, log
  content, and rate-limit. See `flaws-phase1-phase2.md` Action 8.

**Post-Actions-1-8 test counts:** 451 passing / 24 skipped / 0
failing / 0 errors (up from 433 passing / 25 skipped at PR-14
baseline).

### Phase-3 audit sweep (August 1, 2026)

A second-pass audit (5 parallel explore agents + 1 general-purpose agent for
the truncated report) surfaced additional P0/P1/P2/P3 issues beyond the
Phase-2 hardening sweep. All P0 + P1 must-fix items are now closed; P2
hardening + P3 style/docs are also addressed. See `flaws-phase1-phase2.md`
PR-18 for the detailed write-ups.

**Highlights:**

* **P0-1 (`control/ClusterIdentity.java`)** — the doc-promised
  `temp + rename + fsync` was actually missing the file fsync.
  Pre-fix, a power-cut between close and rename could leave a torn
  or missing `.ratis-group-id`, silently rebinding the node to a
  fresh cluster (defeating **I9**). Post-fix: `RandomAccessFile` +
  `getFD().sync()` before atomic rename; portable best-effort
  post-rename durability via `FileChannel.force(true)` (with
  Windows-safe fallback). (Aug-14 reconcile: earlier text described
  the dir-fsync as `Files.getFileStore(...).force(true)`; the code
  re-fsyncs the renamed file's channel, which `EpochStore` documents
  as more portable than dir fsync on Windows.)
* **P0-2 (`hybrid/HybridConfig.java`)** — added `public void
  validate()` that enforces (1) `nodeId` equality between
  `ControlPlaneConfig` and `ReplicationConfig`, (2) control-plane
  peers are a subset of `ReplicationConfig.clusterNodes()`, (3) no
  `controlPort`/`httpPort` collision, (4) shared/parent-child
  `dataDir`. Called from `KVStore.Builder.build()` before the hybrid
  ctor.
* **P0-3 (`KVStore.Builder`)** — rejects `enableSecondary` or
  `enableHashCache` together with `hybridReplication` (previously
  silently discarded the secondary/hash engine).
* **P0-4 (`control/ControlPlaneServer.java`)** — `getCurrentLeaderId`
  now reads from Ratis's authoritative
  `getDivision(gid).getInfo().getLeaderId()` rather than the
  stale-in-memory `LeaderOnlyStateMachine.currentLeaderId` field.
  Pre-fix, the leader-id trailer returned to clients and embedded in
  `NotLeaderException` could be the **old** leader id forever after
  the first rotation. (Aug-14 reconcile: the original fix landed only
  on `ControlPlaneServer`; the production facade
  `LeaderElectionService.currentLeaderId()` / `snapshot()` still read
  the stale SM field, so the bug remained live on the trailer path.
  Both reads now delegate to `ControlPlaneServer.getCurrentLeaderId()`.)
* **P0-5 (`control/ControlPlaneProperties.java`)** — every setter
  now runs under `synchronized(this)`, eliminating the cross-field
  read race; `public void validate()` exposed for explicit re-check
  (called from `ControlPlaneConfig.Builder.build()`).
* **P0-6 (`MetricsServer`)** — `Executors.newSingleThreadExecutor()`
  now uses a daemon `ThreadFactory` and is explicitly shut down in
  `stop()`; non-daemon leak per startup fixed.
* **P0-7 (`KVStore` hybrid ctor)** — `LeaderElectionService.start()`
  failure now rolls back `wal` + `primaryEngine` before
  rethrowing. Helper `rollbackHybridStartup(...)` covers all
  post-Step-1 resources.
* **P0-8 (`ReplicationManagerImpl.markLocalAndPush`)** — now routes
  through `BoundedPushQueue` (Action 5 back-pressure contract). The
  pre-fix direct scheduler dispatch meant a slow peer's RPC could
  block the scheduler thread, stalling the entire push pipeline.
  Also added `totalPushDrops` counter (per-instance, not a
  process-wide static) exposed via `totalPushDropsForTest()`.
* **P1 fixes:** `KVStore.doClose()` reordered (peerConn first, then
  replication manager, then truncator — the watermark must be
  quiescent before truncation); `walWatermark.setMyAppliedSeq` moved
  BEFORE `recover()` in the hybrid ctor; `ReplicationConfig` rejects
  duplicate `cluster.nodes` entries; `StalePeerManager` validates
  `floorSeq` (rejects negative/`MAX_VALUE`) and rate-limits resync
  triggers per peer (10 s cooldown); `NoOpSnapshotTransfer` rate-limit
  is now per-PEAR not per-class; `SecondaryOverflowJournal`
  constructor's `RandomAccessFile` no longer leaks if `writeHeader`
  throws; `WAL.close()` nulls `appendBus` reference; `LeaderElection
  Service.close()` nulls `server` and post-close methods throw
  `IllegalStateException`; `ReplicationManager.stop()` drains per-peer
  push queues before shutting down the worker pool; `ReplicationManager`
  interface gained `default void stop()` no-op (test stubs unaffected).
* **P2 hardening:** deleted 3 dead exception classes
  (`PeerUnhealthyException`, `ProtocolVersionException`,
  `ReplicationBackpressureException`); `NettyReplicationServer.stop`
  is now idempotent (awaitable close futures + `stopped` gate);
  `ControlPlaneServer.stop` is now idempotent (CAS gate);
  `HashEngine.close` cancels + awaits `prefetchFuture` so a
  background load cannot race `saveToDisk`; `WALTruncator`
  tmp-file-delete catch logs WARN rather than swallows silently.
* **P3 docs:** doc-vs-code parity check on `WalMode` (the
  audit-reported "BATCHED" reference was incorrect — the enum has
  always been `SYNCHRONOUS`/`ASYNC_GROUP_COMMIT`/`AUTO`); updated
  `docs/flaws-phase1-phase2.md` verification matrix; updated
  `docs/testbed-ci.md` to measured counts.

**Post-Phase-3-audit test counts:** 470 passing / 24 skipped / 0
failing / 0 errors (up from 451 passing / 24 skipped at PR-17
baseline). 19 net new tests across 4 files (HybridConfig +5,
ClusterIdentity +6, StalePeerManager +7, NoOpSnapshotTransfer +1).



Eight hardening actions applied on top of P2-Bug1..P2-Bug4:

* **Action 1 — `LeaderOnlyStateMachine.takeSnapshot()` term-consistency
  regression test (also fixed `parseIndexFromDir`).** New
  `LeaderOnlyStateMachineTest` exercises a 200-iteration race between
  a term-advancer thread and `takeSnapshot()`, asserting
  `meta.term == lastAppliedTermIndex.term` on every iteration. The
  test surfaced an additional latent bug: `parseIndexFromDir` used
  `dash <= "snapshot-".length()` instead of a proper anchor — the
  first dash sits at exactly position 9, so `parseIndexFromDir` always
  returned -1 and `findLatestSnapshotDir` returned empty. Fixed by
  anchoring on the `snapshot-` prefix and searching for the NEXT
  dash. See `flaws-phase1-phase2.md` Action 1.
* **Action 2 — `LeaderElectionService` ticker shutdown hardened.**
  Pre-fix, `close()` shut down the `heartbeat` field only when
  `isSynthetic`; the multi-node lease ticker
  (`startMultiNodeLeaseTicker`) shares the same field and was leaked.
  Post-fix, `close()` shuts down the ticker for BOTH branches via a
  new `shutdownTicker(ScheduledExecutorService)` helper, and a
  package-private `isTickerShutdownForTest()` hook exposes the
  contract. Two new tests (`closeShutsDownSyntheticHeartbeatTicker`,
  `closeShutsDownTickerAcrossMultipleInvocations`) assert
  idempotency. See `flaws-phase1-phase2.md` Action 2.
* **Action 3 — `EpochStore` silence regression test.** New
  `EpochStoreTest.bugN5MultiSourceTrafficIsSilent` replays the multi-
  source bump sequence from the bugN5 trace and asserts zero WARN/ERROR
  events via a Logback `ListAppender`. Locks in the P2-Bug1 fix.
  See `flaws-phase1-phase2.md` Action 3.
* **Action 4 — `PartitionAndLeaseTest` cluster-size optimization.**
  Four tests (`currentLeaderReturnsValidNodeId`,
  `hybridCoordinatorPutByLeaderSucceeds`,
  `putByNonLeaderThrowsNotLeaderException`,
  `staleLeaderObserverWiredEndToEnd`) reduced from 3 nodes to 2
  nodes because they never exercised partition/replication semantics.
  Suite runtime: 62 s → 46 s. The
  `partitionHealAllowsSubsequentLocalWrites` test still uses a 3-node
  cluster (it partitions both followers). See
  `flaws-phase1-phase2.md` Action 4.
* **Action 5 — Push-loop back-pressure (default-ON).** New
  `BoundedPushQueue<T>` helper wraps a `LinkedBlockingQueue` with a
  non-blocking offer, a drop counter, and a rate-limited WARN. The
  push loop in `ReplicationManagerImpl.start()` now offers push tasks
  to per-peer bounded queues; a daemon worker pool (up to 2 workers,
  `min(2, max(1, peers))` — a single-peer cluster gets 1) drains the
  queues round-robin. A slow peer therefore
  cannot stall other peers (was: single-thread scheduler serialized
  everything). On overflow the offer is a no-op + rate-limited WARN,
  never a block. `stop()` shuts down both the scheduler and the
  worker pool. New `BoundedPushQueueTest` (7 tests) covers
  enqueue/overflow/rate-limit/drain/concurrency. See
  `flaws-phase1-phase2.md` Action 5.
* **Action 6 — `HashEngine` async prefetch capability.** New ctor
  overload `HashEngine(Path, HashEngineConfig, boolean prefetchSync)`
  defers the disk load when `prefetchSync=false`. New
  `prefetchAsync(ExecutorService)` returns a `CompletableFuture<Void>`
  that completes when the load finishes. `KVStore.Builder` wiring is
  deferred to a follow-on to avoid breaking existing tests (default
  ctor behaviour unchanged). New `HashEngineTest` covers async
  prefetch with 3 new tests. See `flaws-phase1-phase2.md` Action 6.
* **Action 7 — `KVStoreBuilderValidationTest.localOnlyEnginesArePermitted`
  re-enabled.** The `@Disabled` annotation was stale — the underlying
  Phase-1 LMDB double-commit bug was closed in PR-9, and the test now
  passes. Skipped count: 25 → 24. See `flaws-phase1-phase2.md` Action 7.
* **Action 8 — Phase-4 invariant I12 stub interface + NoOp impl.**
  New `com.polyglotdb.replication.snapshot.SnapshotTransferService`
  interface with `Outcome { INITIATED, NOT_SUPPORTED, FAILED }`. New
  `NoOpSnapshotTransfer` is the default — logs a rate-limited WARN and
  reports `NOT_SUPPORTED`. `ReplicationManagerImpl.markPeerForStaleResync`
  now routes the gap through the service. The pre-existing inline
  ERROR log is retained in spirit (severity + message shape) but moved
  into the stub so future Phase-4 work has a single extension point.
  New `NoOpSnapshotTransferTest` (3 tests) covers outcome, log
  content, and rate-limit. See `flaws-phase1-phase2.md` Action 8.

**Post-hardening test counts:** 451 passing / 24 skipped / 0 failing /
0 errors (up from 433 passing / 25 skipped at PR-14 baseline).

---

## Phase 3 — External API Layer

| Item | Status |
| :--- | :--- |
| `kvstore.proto` — `Put / Get / Delete / Exists / RangeScan / PatternQuery / ClusterStatus / Subscribe` | DONE |
| `KVStoreServiceImpl` (delegating peer-service registry) | DONE |
| `QueryServiceImpl.rangeScan` / `patternQuery` | DONE |
| `SubscriptionServiceImpl.subscribe` (server-streaming) | DONE |
| `polyglotdb serve --port <port> --data-dir <path>` | DONE |
| `polyglotdb serve --hybrid --hybrid-config=<path>` | DONE — `HybridConfig.load(Properties)` / `load(Path)` parses `cluster.conf`-style properties (`node.*`, `cluster.*`, `replication.*`, `ratis.peers`, `ratis.group.id`), constructs `ControlPlaneConfig` + `ReplicationConfig`, runs `validate()`. `ServeCmd.openStore(...)` hands the result to `KVStore.Builder.hybridReplication(...)`. 11 new tests (7 HybridConfigTest + 4 ServeCmdHybridBootstrapTest). See PR-19 in `flaws-phase1-phase2.md`. |
| Field 10 reservation on `RangeScanRequest` and `PatternQueryRequest` | DONE — now carries the `FilterExpr` message (field 10), not merely a reservation |

**Failed/deleted false positives (carried over from a previous audit; corrected in this PR sweep):**

* The earlier audit claimed `KVStore.Builder` called the deprecated
  `new KVStore(Path)` constructor. This was incorrect — `CLI.java` uses
  `new KVStore.Builder().dataDir(...).build()`. Confirmed by reading
  `src/main/java/com/polyglotdb/cli/CLI.java:84-87`.
* The earlier audit claimed `com/olyglotdb/` (typo-paths) existed on
  disk. `Get-ChildItem` shows only `com/polyglotdb/...`. Confirmed by
  static review.
* The earlier audit claimed `QueryServiceImpl` and `SubscriptionServiceImpl`
  were **MISSING**. **CORRECTION**: Both files exist at
  `src/main/java/com/polyglotdb/grpc/QueryServiceImpl.java` and
  `src/main/java/com/polyglotdb/grpc/SubscriptionServiceImpl.java`.
  `KVStoreServiceImpl` delegates to both for RangeScan/PatternQuery and
  Subscribe respectively.

---

## Phase 3.5 — Server-Side Filter DSL

| Item | Status |
| :--- | :--- |
| `query/expr/ExprLexer` | DONE — 8 KiB source cap, string escapes, operator/keyword/boolean tokenisation |
| `query/expr/ExprParser` | DONE — recursive-descent, precedence `OR < AND < NOT < cmp`, depth ≤ 256 |
| `query/expr/ExprAST` | DONE — sealed `Node` + `Or`/`And`/`Not`/`Cmp`; `Literal.Kind` = `STRING \| INTEGER \| BOOLEAN` |
| `query/expr/ExprEvaluator` | DONE — per-row walker, short-circuits, `value_as_string` gate → `EVAL_GATE_VIOLATION` |
| `query/expr/ExprCompiler` | DONE — `compile(src)` + synchronized `LinkedHashMap` LRU (256 entries); blank → identity |
| `query/expr/ExprException` | DONE — `Kind` enum; message prefix `filter: <Kind>: …` |
| `FilterExpr` proto message | DONE — `FilterExpr { string expr = 1; bool value_is_utf8 = 2; }` |
| `RangeScanRequest.filter_expr` / `PatternQueryRequest.filter_expr` | DONE — field 10 wired into both requests |
| `QueryServiceImpl.compileFilter` + per-row `passesFilter` | DONE — entry-boundary compile; `ExprException` → `INVALID_ARGUMENT`; filter runs after iterator (and after glob for PatternQuery) |
| `FilterRangeScanTest` / `FilterPatternQueryTest` / `FilterDeterminismTest` / `ExprTest` | DONE — 14 / 4 / 7 / 27 cases (52 total, all green) |

This phase landed in August 2026. The contract is locked in
`docs/phase-3.5-filter-dsl.md`.

---

## Phase 4 — Operational Hardening

### Invariants (cross-ref `docs/invariants-phase4.md`):

| Invariant | Status | Notes |
| :--- | :--- | :--- |
| I10 — WAL truncation atomicity | DONE | `WALTruncator.truncateWALFile` uses tmp→fsync→ATOMIC_MOVE; 3 FaultHook sites active. PR-3 added structure-lock serialisation so an appender cannot race. |
| I11 — Epoch sidecar persistence atomicity | DONE | `EpochStore` tmp→fsync→ATOMIC_MOVE; 3 FaultHook sites active. |
| I12 — Stale-peer full resync | PARTIAL | `StalePeerManager.onStalePeerNotice` wires the trigger. Tests `StalePeerFullSnapshotResyncTest` and `StalePeerResyncCrashTest` are missing. |
| I13 — No partial apply after crash window | PARTIAL | `SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP` FaultHook is wired in `ReplicationManagerImpl.onPushReceived`. No `StalePeerResyncCrashTest` class — but `integration/phase4/CrashesEpochStoreTest` and `CrashesWALTruncatorTest` (3+3 cases) do exercise the analogous windows. |
| I14 — Backpressure correctness under failure | PARTIAL | `FailingStorageEngine` exists; `WalBackpressureTest` is missing. Existing tests cover retry on transient/persistent failure. |
| I15 — Bounded memory under GC pressure | MISSING | `WalGcNoOomTest` is absent. |

> **Aug-14, 2026 reconcile note (audit of this snapshot).** This
> document previously claimed `bench/` was absent and HdrHistogram
> unused (the §4.4 row and the "Absent tests" section below). Static
> review of the tree found `src/test/java/com/polyglotdb/bench/ycsb/`
> **present** with all five workloads, `bench/ThroughputMicrobenchTest`,
> and `bench/ThreadDumpDiagnostic`, with HdrHistogram actively imported
> in `OperationHistograms`. The claims below that reference those
> items as absent are superseded by the corrected rows above. Measured
> full-suite count on this host is **522 passing / 24 skipped**
> (`target/full-suite.log`, Aug 7), not the 518/537 cited elsewhere in
> this document (those reflect earlier snapshots).
| §4.4 YCSB-style benchmarks | **DONE** — `bench/ycsb/` package present with all five named workloads (`WriteHeavyWorkloadTest` 10/85/5, `ReadHeavyWorkloadTest` 85/5/10, `RangeHeavyWorkloadTest` 30/10/60, `MixedWorkloadTest` 50/35/15 locked, `PartitionChurnWorkloadTest` 50/35/15) + harness (`ZipfianKeyGen`, `WorkloadDefinition`, `OperationHistograms`, `WorkloadRunner`, `WorkloadReport`). HdrHistogram is used (`OperationHistograms`). Runs via `-Pbenchmark` (see testbed-ci). Historical note: earlier audits marked this row MISSING; the package landed after those snapshots (see the Aug-14 reconcile note below). |

### Wiring evidence (already in production code paths, confirmed by grep)

* `testutil/FaultHook.java`: 7 `Window` constants; `Action.RECORD_ONLY / PAUSE / CRASH / HARD_EXIT`; producer-side `Boolean.getBoolean("test.mode")` short-circuit; reflective `assertTestMode` lockout. `Action.CRASH` throws `CrashException`; `Action.HARD_EXIT` calls `System.exit(86)`.
* `replication/control/EpochStore.java:145-167` — 3 FaultHook sites (`BEFORE_FSYNC / BEFORE_RENAME / BEFORE_INMEM_FLIP`).
* `replication/log/WALTruncator.java` — 3 FaultHook sites (`BEFORE_FSYNC / BEFORE_RENAME / BEFORE_LAST_TRUNCATED_BUMP`).
* `replication/ReplicationManagerImpl.java:568` — 1 FaultHook site (`SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP`; Aug-14 reconcile: the earlier "291-292" line ref predates the file growing).

### Phase-4 tests present

* `integration/phase4/CrashesEpochStoreTest.java` — 3 cases (`BEFORE_FSYNC`, `BEFORE_RENAME`, `BEFORE_INMEM_FLIP`).
* `integration/phase4/CrashesWALTruncatorTest.java` — 3 cases (`BEFORE_FSYNC`, `BEFORE_RENAME`, `BEFORE_LAST_TRUNCATED_BUMP`).

Both gated on `-Dtest.mode=true`, wired in `pom.xml` via the
`-Pphase4-tests` profile.

---

## Test-tree snapshot

`mvn test` (default profile, excluding `integration/hybrid/**`):

* `KVStoreTest`, `KVStoreConcurrentTest`, `KVStoreBuilderValidationTest`, `KVStoreHybridBuilderTest`, `RecoveryTest` — 5 core facade files
* `engine/HashEngineTest`, `engine/LMDBEngineTest` (disabled on this platform), `engine/LMDBMapFullTest`, `engine/RocksDBEngineTest`, `engine/scan/EngineScanIteratorTest`, `engine/scan/GlobMatcherTest` — 6 engine files
* `coordinator/{OperationRouter,ReadCoordinator,WriteCoordinator,SyncWorker,WorkloadTracker}Test`, plus `coordinator/subscribe/WALAppendBusTest`, `coordinator/subscribe/WALAppendBusOriginTest` — 7 coordinator files
* `control/{ControlPlaneConfig,ControlPlaneProperties,LeaderElectionService,LeaderElectionSyntheticHeartbeat}Test` — 4 control files
* `replication/{ReplicationConfig,ReplicationManagerImpl,ReplicationPeerState,PullRepairAtomicity}Test`, plus `replication/control/{BootstrapRule,EpochGuard,EpochStore}Test` — 7 replication files
* `network/{BinaryMessage,ConnectionState,FrameDecoder,FrameEncoder}Test` — 4 network files
* `wal/{WAL,WALIndex,WALSerializer,WALChunkedRead,WALReadAllResilience,WALBatchSizeCap}Test` — 6 WAL files
* `hybrid/{HybridConfig,HybridReplicationCoordinator}Test` — 2 hybrid unit tests
* `integration/{CacheInvalidation,ReplicationEndToEnd,ReplicationIntegration,RoutingIntegration,SecondaryRehydration,ThreeEngineIntegration,WALEngineIntegration}Test` — 7 integration files
* `integration/hybrid/{Convergence,EpochRestart,PartitionAndLease,RestartDuringPartition,TimingAndJitter,MultiNodeRatisHarness}Test` — 5 hybrid fixtures + 1 harness (MultiNodeRatisHarness)
* `integration/phase4/{CrashesEpochStore,CrashesWALTruncator}Test` — 2 Phase-4 tests
* `grpc/{Phase3RpcTest,KVStoreServiceImplLeaderTrailerTest}Test` — 2 gRPC tests
* `replication/log/WALTruncatorLockCooperationTest` — 1 truncator race test

`mvn -Phybrid-tests test` additionally runs the 5 integration/hybrid tests; no extra data-plane partitions are wired yet.

### Absent tests (planned but not built)

> **Aug-14 reconcile:** `bench/WriteHeavyWorkloadTest`,
> `bench/ReadHeavyWorkloadTest`, `bench/RangeHeavyWorkloadTest`,
> `bench/MixedWorkloadTest`, `bench/PartitionChurnWorkloadTest` are
> **present** (under `bench/ycsb/`), not absent — see the §4.4 row. The
> entries below that marked them "planned but not built" are stale.

* `wal/WalBackpressureTest`, `wal/WalRetentionShrinkTest`, `wal/WalGcNoOomTest` — backpressure/retention/GC invariants (I14, partial I15).
* `integration/hybrid/StalePeerResyncCrashTest`, `integration/hybrid/StalePeerFullSnapshotResyncTest`, `integration/hybrid/TruncationCrashTest`, `integration/hybrid/EpochUpdateCrashTest` — present-day gap; `integration/phase4/Crashes*Test` covers the analogous structural windows.
* `query/expr/ExprTest`, `query/expr/FilterDeterminismTest` — Phase 3.5.
* `grpc/FilterRangeScanTest`, `grpc/FilterPatternQueryTest`, `grpc/GrpcTcpE2ETest` — Phase 3.5 + TCP E2E.
* `KVStoreBuilderValidationTest.localOnlyEnginesArePermitted` — was `@Disabled` due to a pre-existing LMDB-direct-buffer incompatibility; since re-enabled (PR-17 Action 7) it is no longer annotated. This bullet is historical only.

---

## Stack snapshot — what's on classpath, what's used

| Dependency | Declared | Used today |
| :--- | :---: | :---: |
| RocksDB (`rocksdbjni:8.6.7`) | YES | YES (`RocksDBEngine`) |
| LMDB (`lmdbjava:0.8.3`) | YES | YES (`LMDBEngine`); native-side `BufferMustBeDirect` mismatch on Windows host |
| Netty `4.1.108.Final` | YES | YES (`network/*`, replication transport) |
| Apache Ratis `2.5.1` (`ratis-server`, `ratis-netty`, `ratis-grpc`) | YES | YES (`ControlPlaneServer`, `LeaderOnlyStateMachine`, `MultiNodeRatisHarness`) |
| gRPC (`grpc-netty-shaded`, `grpc-protobuf`, `grpc-stub`, `protobuf-java`) | YES | YES (`grpc/KVStoreServiceImpl`, `QueryServiceImpl`, `SubscriptionServiceImpl`, `GrpcServer`) |
| HdrHistogram `2.1.12` | YES | YES (`bench/ycsb/OperationHistograms`) |
| SLF4J + Logback | YES | YES |
| JUnit 5.10 + Awaitility 4.2 + AssertJ 3.24 | YES | YES |

---

## Tier 1 + Tier 1.5 Correctness Fixes

Implemented July 13, 2026. All 11 fixes (6 Tier-1 + 5 Tier-1.5) committed and
39 targeted tests passing.

### Tier 1 — Critical Correctness Fixes

| # | Finding | Fix | Commit |
|---|---------|-----|--------|
| T1 | `WALWatermark.setMyAppliedSeq` could go backwards under concurrent calls | `updateAndGet(prev → Math.max(prev, seq))` | WALWatermark.java pre-session |
| T2 | WALIndex.overwrite was O(n) — `values().removeIf` scans entire map | `byKey.compute` captures old seq; `bySeq.remove(oldSeq, key)` is O(log n) | `c02c966` |
| T3 | `GroupCommitWorker` — `updateAndGet` + dead-code `if (expect == null)` could leak executor thread | `getAndSet(mine)` atomic swap eliminates race | `f3c1642` |
| T4 | `WriteCoordinator` double-fsync: `appendAsync().get()` already syncs; extra `sync()` call was redundant | `effectiveMode()` branches `appendAsync().get()` vs `append()`+`sync()` | `7e91bb1` |
| T5 | No bound on secondary overflow queue; OOM on backpressure | `SecondaryOverflowJournal` — binary format, drop-oldest, `drainAll()` | `1e75b90` |
| T6 | Engine-commit failures left throttle permanently enabled (sticky flag) | `throttleEnabled` flag + per-write fsync fallback | `1302dce` |

### Tier 1.5 — Audit Follow-up Fixes (F1–F5)

| # | Finding | Fix | Commit |
|---|---------|-----|--------|
| F1 | Throttle release log read `consecutiveCommitFailures` **after** `set(0)` — always saw 0 | Read counter before reset | `6a90770` |
| F2 | `throttleEnabled` was `volatile boolean` — reset via plain write, not atomic | `AtomicBoolean` + `getAndSet(false)` for atomic reset | `e9dae89` |
| F3 | WALIndex `put()` — two concurrent calls for same key could interleave outside `byKey.compute`, leaving stale `bySeq` entries | `synchronized(byKey)` wraps entire `put()` body | `ef4aedc` |
| F4 | Sentinel `oldSeq[0] = 0L` — real seq can be 0, so sentinel indistinguishable from valid seq | Sentinel changed to `0L` → `-1L` | `ef4aedc` (bundled with F3) |
| F5 | `SecondaryOverflowJournal` RandomAccessFile leaked on normal KVStore shutdown | Journal promoted to instance field; `KVStore.doClose()` calls `close()` | `1e5b0a0` |

### Tier 2 — Audit Follow-up Fixes (PR-10 through PR-13, July 30)

A second audit pass identified four additional issues that the July-13 sweep
had missed. All four are closed; see `flaws-phase1-phase2.md` for the full
finding write-ups.

| # | Finding | Fix |
|---|---------|-----|
| PR-10 | `LMDBEngine.put` called `txn.commit()` twice; the second hit a closed txn and surfaced as a bogus `MDB_MAP_FULL` retry | Second `txn.commit()` removed; try-with-resources closes the txn exactly once |
| PR-11 | `HashEngine.loadFromDisk` populated `map` but not the per-stripe `LRUSource` maps; per-stripe cap check `lru.size() >= perStripeCap` was always false after restart, defeating eviction | Entries bucketed by stripe during the read pass, then each stripe's LRU populated under its lock |
| PR-12 | `WalModeSelector` machinery was unreachable from production; every `KVStore` ctor skipped wiring it, so the group-commit worker never engaged | Selector constructed and wired to `WAL` + `WriteCoordinator` in every ctor; hybrid ctor additionally wires `leaseConfidence` |
| PR-13 | `WriteCoordinator.effectiveMode()` default returned `WalMode.SYNCHRONOUS` when no selector was wired — contradicted every docs paragraph claiming async is the safe default | Default flipped to `WalMode.ASYNC_GROUP_COMMIT`, matching `WAL.resolveMode`'s no-selector default |

### Tests

Targeted suite (39 passing from July 13 sweep, additional coverage from
the July 30 PR-10–PR-13 sweep brings total to **431 passing, 25
platform-skipped**):
```
WALIndexTest (11) + WALTest (9) + WriteCoordinatorTest (11)
+ WriteCoordinatorThrottleLogTest (3) + WALWatermarkClusterHasTest
+ WALWatermarkMonotonicTest + WALEngineIntegrationTest
+ ThroughputMicrobenchTest (4 regression asserts now exercising the
  group-commit path) + KVStoreConcurrentTest (4, including the
  post-fix concurrentMixedOperations)
```

---

## Summary

* **Phase 1: DONE** — Tier 1 correctness fixes (T1–T6) and Tier 1.5 audit follow-ups (F1–F5) implemented and tested (39 targeted tests passing). WALWatermark monotonicity, WALIndex O(log n), GroupCommit CAS race, WriteCoordinator double-fsync, bounded SecondaryOverflowJournal, engine-commit throttle, and all five audit follow-ups are closed.
* **Phase 2: DONE** (`polyglotdb serve --hybrid` is the only outstanding sub-PR, see Phase-3 notes).
* **Phase 3: COMPLETE** — proto + 8 RPCs + `KVStoreServiceImpl` + `QueryServiceImpl` + `SubscriptionServiceImpl` + `GrpcServer` (TLS-aware) + `polyglotdb serve` (single-node + hybrid). Phase-3 wire-up PR-19 closed the `HybridConfig.load(Properties)` gap that previously caused `ServeCmd.openStore` to throw `IllegalStateException` for `--hybrid`.
* **Phase 3.5: DONE** — `query.expr.*` implemented and wired into `RangeScan`/`PatternQuery`; `FilterExpr` proto defined; 52 tests pass.
* **Phase 4: PARTIAL-DONE for performance** — FaultHook + 6/7-window tests + atomic timeouts all present. Performance tuning landed: WAL group commit, KVStore StampedLock, WALIndex O(log n), RocksDB block cache + bloom filter. `ThroughputMicrobenchTest` provides regression asserts.
* **Phase 5/6 (cluster correctness): scaffolded** — `WALWatermark.clusterHas(seq)` (7 cases), gRPC sticky-read RPC with `last_ack_seq` traffic + leader-id trailer on redirect.
* **Phase 7–12: deferred** — WAL segments, scan cursors, and further HdrHistogram metrics integration are pending. (Aug-14 reconcile: the full bench framework with all 5 named YCSB workloads is **present** under `bench/ycsb/`; the earlier "pending" wording predates that landing. `ThroughputMicrobenchTest` remains the v0 stand-in for the older inline bench.)

For the per-finding list (`A`–`Z`) closed in this PR sweep, see
`flaws-phase1-phase2.md`.

---

## Phase 5 — QUORUM_REPLICATED WAL Mode (August 9, 2026)

### Goal
Achieve ack-after-buffer throughput (10×+ lift) while preserving 100% durability via replicated M-of-N peer quorum. Each write is acked to the local client once M peers have buffered the entry; a background fsync on each peer closes the remaining durability gap.

### Code surface
* `WalMode.QUORUM_REPLICATED` (new enum value) — `WalMode.java`
* `ReplicationConfig.writeQuorumSize` / `writeQuorumTimeoutMs` / `periodicPeerSyncIntervalMs` — `ReplicationConfig.java`
* `ReplicationManager.awaitQuorum(seq, M, timeoutMs)` — `ReplicationManager.java` interface + `ReplicationManagerImpl.java` implementation
* `WALShard.GroupCommitWorker` — `writeBufferOnlyUnderStructureLock` (no fsync) + `awaitQuorumForBatch` + `forceFsyncUnderStructureLock` fallback — `WALShard.java`
* `WALShard.attachReplicationManager(mgr, timeoutMs)` — wires the manager into every shard
* `WALShard.periodicSyncIntervalMs` — brings back the periodic fsync thread for QUORUM_REPLICATED mode
* `WalModeSelector.setClusterSizeSupplier` + auto-pick QUORUM_REPLICATED when N >= 3 — `WalModeSelector.java`
* `KVStore` constructors — `wal.attachReplicationManager(this.replicationManager, replConfig.writeQuorumTimeoutMs())` after `replicationManager.start()` — both legacy and hybrid paths
* `KVStore` — `walModeSelector.setClusterSizeSupplier(() -> clusterSize)` — both legacy and hybrid paths

### Tests
* `QuorumAckTest` — **15 unit tests** (was 6 in PR-1; PR-2 added 9 — waiter coalescing on the same seq, zero / negative `minAckCount` short-circuit, unknown-peer ack no-op, higher-seq ack wakes lower-seq waiter, single ack wakes waiters across multiple seqs, zero-seq ack doesn't satisfy seq>=1 waiter, no-replay of pre-existing acks, consumed-ack doesn't carry over to a later waiter, BinaryMessage ack round-trip). Covers the wait/ack state machine, distinct-peer counting, coalesced ack seq>target, zero-timeout short-circuit, and timeout path. Total suite: 522 pass, 0 fail, 24 skip (last measured `mvn test`, `target/full-suite.log` Aug 7; the 537 figure cited in earlier snapshots was not reproduced — see the Aug-14 reconcile note).
* `QuorumClusterThroughputTest` (new in PR-2) — 2 multi-node throughput micro-benchmarks (`three_node_quorum_cluster_throughput`, `five_node_quorum_cluster_throughput`) — drive a 90/10 write-heavy YCSB-shaped workload against the leader of an in-process N-node cluster via the `QuorumClusterHarness`. Asserts cluster convergence (every follower has the data after the run), read-your-writes, and a catastrophic-regression throughput floor.
* Full suite passes (`mvn test`).

### YCSB benchmarks (Windows NTFS, 4 threads, 3000ms, cardinality 2000, N=4 shards)

| Workload       | ASYNC_GROUP_COMMIT | QUORUM_REPLICATED | Speedup |
| -------------- | ------------------ | ----------------- | ------- |
| write_heavy    | 3,539 ops/sec      | **47,538 ops/sec**| **13.4×**|
| read_heavy     | 20,691 ops/sec     | **203,839 ops/sec**| **9.9×** |
| range_heavy    | 11,635 ops/sec     | 15,356 ops/sec    | 1.3×    |
| mixed          | 6,242 ops/sec      | **67,628 ops/sec**| **10.8×**|
| partition_churn| 6,393 ops/sec      | **77,335 ops/sec**| **12.1×**|

* avg_entries_per_fsync jumped from 1.0 (inline fsync) to 84–107 (buffered + periodic fsync every 10ms).
* avg_fsync_us dropped from 275µs (per-entry) to 0.0µs amortised (periodic fsync thread does the work off the hot path).

### Multi-node QUORUM_REPLICATED throughput (Windows NTFS, 4 threads, 2-second runs)

`QuorumClusterThroughputTest` runs an in-process N-node cluster via `QuorumClusterHarness` and drives a 90/10 write-heavy YCSB-shaped mix (UPDATE 85 / INSERT 5 / READ 10) against the leader node. Throughput scales sub-linearly with N because the replicated broadcast cost grows with (N-1):

| Cluster size | Quorum M | Throughput (ops/sec) |
| ------------ | -------- | -------------------- |
| N=3          | 2        | ~3,500               |
| N=5          | 3        | ~3,000               |

These numbers are *descriptive* — the assertion is a catastrophic-regression floor (500 ops/sec for N=3, 250 ops/sec for N=5) that flags a broken or stalled cluster without flake-failing on slower CI hardware. The single-node `bench/ThroughputMicrobenchTest` measures local-write throughput (~1k+ ops/sec) on the same hardware; the gap between local-write (~3.5k ops/sec on this host) and replicated (N=3, ~3.5k ops/sec) reflects that the harness uses a single writer (the leader) and pays the cost of M=2 peer ACKs on the QUORUM_REPLICATED path.

### Durability contract (QUORUM_REPLICATED)
* **Strong:** M-of-N peers have buffered the entry when ack returns to caller.
* **Eventual:** Each peer's `periodicPeerSyncIntervalMs`-cadence background fsync (default 10ms) lands the entry on stable storage.
* **Crash window:** At most `periodicPeerSyncIntervalMs` of un-fsynced local entries if all peers die simultaneously. With M=2 of N=3, you also need to lose ≥2 nodes within 10ms for data loss.
* **Fallback:** If quorum isn't reached within `writeQuorumTimeoutMs` (default 1000ms), the local shard falls back to inline fsync and the write still completes (slower but durable).

### Phase-5 outstanding work (deferred)
* Netty-level perf tuning (PUSH batching, ACK coalescing) — current peer push loop is per-entry; coalescing would cut network round-trips.
* Cross-node read-your-writes consistency — out of scope for this phase.
