package com.polyglotdb.bench.ycsb;

/**
 * Named YCSB workload façade. Each constant selects its underlying
 * {@link WorkloadDefinition} plus the prefix / partition policy the
 * harness should use when scheduling the run via {@link WorkloadRunner}.
 *
 * <p>Fives are defined, matching the list in
 * {@code docs/invariants-phase4.md §4.4}:
 *
 * <ul>
 *   <li>{@link #WRITE_HEAVY} — 90% writes (10R / 85U / 5I).</li>
 *   <li>{@link #READ_HEAVY} — 85% reads.</li>
 *   <li>{@link #RANGE_HEAVY} — 60% scans.</li>
 *   <li>{@link #MIXED} — the §4.4 <b>locked</b> 50R / 35U / 15I mix.</li>
 *   <li>{@link #PARTITION_CHURN} — {@link #MIXED} distribution but the
 *       hot partition rotates through the run; the standalone variant
 *       is tagged separately so the report distinguishes it from
 *       plain {@link #MIXED}.</li>
 * </ul>
 */
public enum YcsbWorkload {

    WRITE_HEAVY(WorkloadDefinition.WRITE_HEAVY, false),
    READ_HEAVY(WorkloadDefinition.READ_HEAVY, false),
    RANGE_HEAVY(WorkloadDefinition.RANGE_HEAVY, false),
    MIXED(WorkloadDefinition.MIXED, false),
    PARTITION_CHURN(WorkloadDefinition.PARTITION_CHURN, true);

    private final WorkloadDefinition definition;
    private final boolean churnsPartitions;

    YcsbWorkload(WorkloadDefinition definition, boolean churnsPartitions) {
        this.definition = definition;
        this.churnsPartitions = churnsPartitions;
    }

    public WorkloadDefinition definition() {
        return definition;
    }

    public boolean churnsPartitions() {
        return churnsPartitions;
    }

    /** {@code true} iff this is the §4.4 locked mix (only {@link #MIXED}). */
    public boolean locked() {
        return definition.isLocked();
    }

    public String label() {
        return definition.label();
    }
}
