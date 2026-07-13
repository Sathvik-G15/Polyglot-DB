# PolyglotDB Implementation Plan (Revised Architecture)
**Last Updated:** July 13, 2026 (Tier 1 + Tier 1.5 correctness fixes complete)

> **⚠ Audit note for this snapshot.** This plan documents Phases 3, 3.5, and 4 as
> *delivered*. Static review of the repository at this time finds **Phase 1
> and Phase 2 (plus Phase-2 reconciliation) implemented in code**. Phase-3
> gRPC surface (RangeScan / PatternQuery / Subscribe / Cluster.Status) is
> **fully implemented** with `QueryServiceImpl` and `SubscriptionServiceImpl`
> present. Phase-3.5 (Filter DSL), Phase-4 (FaultHook wired, crash-window tests,
> YCSB benchmarks) are **partially implemented or planned**.
>
> **July 13, 2026 update:** Tier 1 correctness fixes (6 items) and Tier 1.5 audit
> follow-ups (5 items, F1–F5) have been implemented and tested. See
> `../AUDIT.md` for the updated D/I/M matrix. 39 targeted tests pass.

---

## Current Status

| Phase | Theme | Code Status |
|---|---|---|
| Phase 1 | Multi‑Engine Core | ✅ Complete in code |
| Phase 2 | Hybrid Leader Election + Fenced Mesh Replication | ✅ Complete in code |
| Phase 3 | External API Layer (`gRPC: Put/Get/Delete/Exists/RangeScan/PatternQuery` + `Cluster.Status` + `Subscription.Subscribe` + `polyglotdb serve`) | ✅ **IN CODE** — proto defines all RPCs; `KVStoreServiceImpl`, `QueryServiceImpl`, `SubscriptionServiceImpl`, `GrpcServer` present. `polyglotdb serve --hybrid` throws `IllegalStateException` (CLI bridge pending). |
| Phase 3.5 | Server‑Side Filter DSL (`query/expr/*.java`, `FilterExpr`, FILTER on `RangeScan`/`PatternQuery`) | ❌ **NOT in code** — `query/` package absent; field 10 reserved in proto |
| Phase 4 | Operational Hardening (`FaultHook` + crash‑window tests + YCSB benchmarks) | ⚠️ **PARTIAL** — `FaultHook` + 6/7 window tests present; `bench/` package and remaining crash-window tests absent |
| **Tier 1** | 6 correctness fixes (WALWatermark monotonicity, WALIndex O(n)→O(log n), GroupCommit CAS race, WriteCoordinator WalMode dispatch, SecondaryOverflowJournal, engine-commit throttle) | ✅ Complete in code + tests (`c02c966`, `f3c1642`, `7e91bb1`, `1e75b90`, `1302dce`) |
| **Tier 1.5** | 5 audit follow‑ups (F1–F5: counter reset, throttle flag atomicity, WALIndex race, sentinel, KVStore close) | ✅ Complete in code + tests (`6a90770`, `e9dae89`, `ef4aedc`, `1e5b0a0`) |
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

**Tests Passing (claimed in plan, unverified at audit time):**

* Default profile (`mvn test`) → **414** (per plan text, unverified)
* `-Phybrid-tests` profile in WSL → **443**
* `-Pbenchmark` profile → **5** workloads with HdrHistogram CSV

**Targeted tests verified (July 13, 2026):** 39 tests pass covering WALIndex,
WAL, WriteCoordinator, WALWatermark, and WALEngineIntegration
(`mvn test -Dtest="...WALIndexTest,...WALTest,...WriteCoordinatorTest,
...WriteCoordinatorThrottleLogTest,...WALWatermarkClusterHasTest,
...WALWatermarkMonotonicTest,...WALEngineIntegrationTest"`).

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
* **YCSB-style benchmarks.** `bench/` package with ZipfianKeyGen
  (50 000 keys, deterministic seed), HdrHistogram latency capture, per‑workload
  + summary CSV writers. Five JUnit suites under `-Pbenchmark`:
  `WriteHeavyWorkloadTest`, `ReadHeavyWorkloadTest`, `RangeHeavyWorkloadTest`,
  `MixedWorkloadTest` (50/35/15 — locked), `PartitionChurnWorkloadTest`.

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
| Server-side predicate push-down | ❌ Planned (`./phase-3.5-filter-dsl.md` — Phase 3.5 not yet in code) |
| Cross-engine identical output | ❌ Planned (depends on Phase 3.5) |
| `value_as_string` eval gate | ❌ Planned |
| WAL truncation atomicity | ❌ Planned (`./invariants-phase4.md` I10 — Phase 4 not yet in code) |
| Epoch persistence atomicity | ❌ Planned (`./invariants-phase4.md` I11) |
| Stale-peer full resync correctness | ❌ Planned (`./invariants-phase4.md` I12) |
| No partial apply after crash window | ❌ Planned (`./invariants-phase4.md` I13) |
| Backpressure correctness under failure | ❌ Planned (`./invariants-phase4.md` I14) |
| Bounded memory under GC pressure | ❌ Planned (`./invariants-phase4.md` I15) |
| YCSB-style benchmark coverage | ❌ Planned (`./invariants-phase4.md` §4.4) |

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

## ✅ Phase 3.5 — Server‑Side Filter DSL (planned)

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
