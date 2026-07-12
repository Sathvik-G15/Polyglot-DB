# Testbed / CI Invariant Map
**Last Updated:** July 2026 (revised)

> **Status:** Defaults recorded from Phase-4 plan documentation.
> **Actual VCS contents** differ in several places — see `../AUDIT.md`.
> Test counts below are **plan-text claims** and were not verified in this
> audit pass.

## Profile table

| Profile | Purpose | Bar (claimed in plan text, Windows) |
| :--- | :--- | :--- |
| `mvn test` (default) | unit + single-node adversarial. Phase-4 crash-window tests excluded by default (require `-Pphase4-tests`). Bench workload suite is **not excluded by surefire** when present, but `bench/` is absent — so no bench tests run. Excludes `integration/hybrid`. | **414 / 0 / 0 / 18** (per plan text — unverified) |
| `mvn -Phybrid-tests test` | adds `integration/hybrid` partition tests. | **443 / 0 / 0 / 18** (per plan text — unverified) |
| `mvn -Pbenchmark test` | only `bench/*WorkloadTest` (not present). | **5 / 0 / 0** (per plan text — unverified, bench/ absent) |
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
| Phase-3.5 unit | `query/expr/ExprTest`, `FilterDeterminismTest` (not present) | default (not yet in tree) |
| Phase-3.5 e2e | `grpc/FilterRangeScanTest`, `grpc/FilterPatternQueryTest` (not present) | default (not yet in tree) |
| Phase-4 crash-window | `CrashesEpochStoreTest`, `CrashesWALTruncatorTest` (present); `TruncationCrashTest`, `EpochUpdateCrashTest`, `StalePeerResyncCrashTest` (not present) | `-Pphase4-tests profile` |
| Phase-4 staleness | `StalePeerFullSnapshotResyncTest` (not present) | `-Phybrid-tests profile` (not yet in tree) |
| Phase-4 WAL | `WalRetentionShrinkTest`, `WalBackpressureTest`, `WalGcNoOomTest` (not present) | default (not yet in tree) |
| Phase-4 bench | `bench/*WorkloadTest` (not present) | runs by default + `-Pbenchmark` profile (not yet in tree) |

## Defaults summary (from plan text)

> Default profile (`mvn test`) → **414** (399 base + 10 Phase-4 new tests
> + 5 bench workloads included because no profile excludes them).
>
> `-Phybrid-tests` profile in WSL → **443** (includes hybrid partition +
> crash tests + GrpcTcpE2ETest).
>
> `-Pbenchmark` profile → **5** workloads with HdrHistogram CSV + summary
> (run with `mvn -Pbenchmark test`).

> **Audit note:** These test counts are **plan-text claims only**. They
> assume Phase-4 bench/ and several crash-window tests are present. In
> the current snapshot: `bench/` is absent, `WalBackpressureTest` absent,
> `WalGcNoOomTest` absent, and several hybrid crash tests are absent.
> The actual count when running `mvn test` will be lower. Run `mvn test`
> to obtain the actual count for this snapshot.

For invariant definitions see `./invariants-phase2.md` (I1–I9) and
`./invariants-phase4.md` (I10–I15 + §4.4). Filter DSL contract in
`./phase-3.5-filter-dsl.md`. Per-item implementation status in
`../AUDIT.md`.
