# Testbed / CI Invariant Map
**Last Updated:** August 2026 (revised)

> **Status:** Defaults recorded from Phase-4 plan documentation and
> verified against the July 30 PR-10 through PR-13 sweep. Test counts
> below are **measured** from `mvn test` runs on Windows hosts;
> see `../AUDIT.md` for the per-file D/I/M matrix.

## Profile table

| Profile | Purpose | Bar (measured, Windows) |
| :--- | :--- | :--- |
| `mvn test` (default) | unit + single-node adversarial. Phase-4 crash-window tests excluded by default (require `-Pphase4-tests`). Bench workload suite is **not excluded by surefire** when present; only `bench/ThroughputMicrobenchTest` exists today (4 cases). Excludes `integration/hybrid`. | **522 / 0 / 0 / 24** (measured August 7, 2026 in `target/full-suite.log`; supersedes the 466 figure from the August 1 snapshot) |
| `mvn -Phybrid-tests test` | adds `integration/hybrid` partition tests. | **481 / 0 / 0 / 24** (466 + 15 hybrid, measured August 1) |
| `mvn -Pbenchmark test` | runs `bench/ycsb/*WorkloadTest` (the 5 named YCSB workloads). `bench/ThroughputMicrobenchTest` also runs under the default profile. | **5 / 0 / 0 / 0** (the 5 YCSB workloads; `ThroughputMicrobenchTest` is an additional 4 under the default run) |
| `mvn -Pphase4-tests test` | enables `-Dtest.mode=true` for crash-window tests. | runs `integration/phase4/Crashes*Test` + `CrashesWALTruncatorTest` |

## Surefire configuration

Default profile exclusion + hybrid-profile override in `pom.xml`:

```xml
<!-- default profile -->
<configuration>
    <argLine>
        --add-opens java.base/java.lang=ALL-UNNAMED
        --add-opens java.base/java.io=ALL-UNNAMED
        --add-opens java.base/java.nio=ALL-UNNAMED
        --add-opens java.base/sun.nio.ch=ALL-UNNAMED
    </argLine>
    <excludes>
        <exclude>**/integration/hybrid/**/*Test.java</exclude>
    </excludes>
</configuration>
```

```xml
<!-- -Phybrid-tests profile -->
<configuration>
    <excludes combine.self="override"/>
    <includes>
        <include>**/integration/hybrid/**/*Test.java</include>
    </includes>
    <reuseForks>false</reuseForks>
    <forkCount>1</forkCount>
</configuration>
```

```xml
<!-- -Pphase4-tests profile -->
<configuration>
    <argLine>
        --add-opens java.base/java.lang=ALL-UNNAMED
        --add-opens java.base/java.io=ALL-UNNAMED
        --add-opens java.base/java.nio=ALL-UNNAMED
        -Dtest.mode=${test.mode}
    </argLine>
</configuration>
```

Notes from the plan text:
* `reuseForks=false` to avoid Windows port-bind flakes due to
  `TIME_WAIT` socket reuse.
* `forkCount=1` to give each cluster a 16-byte port-range isolation.
* `-Dtest.mode=true` is set by the `-Pphase4-tests` profile and enables
  `FaultHook.before()` instrumentation in production code.

## Test groups

| Group | Tooling | Used by |
| :--- | :--- | :--- |
| Phase-1 / Phase-2 unit | JUnit 5 | `default profile` |
| Phase-2 hybrid vault (5) | `HybridClusterHarness`, port randomization | `-Phybrid-tests profile` |
| Phase-2 mesh integration | `KVStoreConcurrentTest`, `KVStoreBuilderValidationTest`, etc. | default |
| Phase-3 gRPC e2e | `Phase3RpcTest` (present), `GrpcTcpE2ETest` (not present) | default / `-Phybrid-tests` |
| Phase-3.5 unit | `query/expr/ExprTest` (27 cases), `FilterDeterminismTest` (7 cases) | default |
| Phase-3.5 e2e | `grpc/FilterRangeScanTest` (14 cases), `grpc/FilterPatternQueryTest` (4 cases) | default |
| Phase-4 crash-window | `CrashesEpochStoreTest`, `CrashesWALTruncatorTest` (present); `TruncationCrashTest`, `EpochUpdateCrashTest`, `StalePeerResyncCrashTest` (not present) | `-Pphase4-tests profile` |
| Phase-4 staleness | `StalePeerFullSnapshotResyncTest` (not present) | `-Phybrid-tests profile` (not yet in tree) |
| Phase-4 WAL | `WalRetentionShrinkTest`, `WalBackpressureTest`, `WalGcNoOomTest` (not present) | default (not yet in tree) |
| Phase-4 bench | `bench/*WorkloadTest` (not present) | runs by default + `-Pbenchmark` profile (not yet in tree) |

## Defaults summary (measured, August 2026)

> Default profile (`mvn test`) → **522 passing, 24 platform-skipped**
> (measured August 7, 2026 in `target/full-suite.log`; the August 1
> snapshot cited 466). The 24 skips are:
> * `LMDBEngineTest` (Windows hosts where lmdb-java direct-buffer
>   support is unavailable; PR-10 removed the underlying double-commit
>   bug, but the test environment still can't open LMDB on this host).
> * A handful of Phase-4 crash-window tests gated behind
>   `-Pphase4-tests` (which sets `-Dtest.mode=true`).
>
> Note: `KVStoreBuilderValidationTest.localOnlyEnginesArePermitted`
> was re-enabled in the Tier 2.5 sweep (PR-17 Action 7); the stale
> `@Disabled` was removed after PR-10 closed the underlying LMDB
> double-commit bug.
>
> `-Phybrid-tests` profile in WSL → **481 passing, 24 skipped** (466
> default + 15 `integration/hybrid/*Test`, measured August 1).
> `PartitionAndLeaseTest` suite runtime reduced from 62 s to 46 s after
> PR-17 Action 4 (3-node → 2-node for the 4 partition-free tests).
>
> `-Pbenchmark` profile → the 5 named YCSB workloads under
> `bench/ycsb/*WorkloadTest` (**WriteHeavy / ReadHeavy / RangeHeavy /
> Mixed / PartitionChurn**), each writing per-op + summary CSVs via
> `-Dpolyglotdb.ycsb.csvDir` (default `target/ycsb-csv`).
> `bench/ThroughputMicrobenchTest` (4 cases) is a separate v0 regression
> bench that also runs under the default profile. (Aug-14 reconcile:
> earlier text claimed the 5 YCSB workloads were not yet built — they
> are present.)

> **Audit note:** Test counts are **measured**, not plan-text claims.
> Plan text said 414/443/5; the August 1 snapshot measured 466/481
> (default + hybrid). The PR-17 Actions 1–8 sweep added 20 tests;
> Action 7 un-skipped 1 stale `@Disabled`; the PR-18 Phase-3 audit
> sweep added 19; the PR-19 Phase-3 wire-up added 11 more
> (HybridConfigTest +7, ServeCmdHybridBootstrapTest +4). The August 7
> run measures 522 default-pass / 24 skip. Run `mvn test` to obtain the
> actual count for this snapshot.

For invariant definitions see `./invariants-phase2.md` (I1–I9) and
`./invariants-phase4.md` (I10–I15 + §4.4). Filter DSL contract in
`./phase-3.5-filter-dsl.md`. Per-item implementation status in
`../AUDIT.md`.
