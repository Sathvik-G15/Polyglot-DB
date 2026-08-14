package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineType;

/**
 * Result of a routing decision - which engine was selected and why.
 *
 * <p>Returned by {@link OperationRouter#explainReadRouting(String)} to allow
 * CLI to show the user why a particular engine was chosen for a key.
 *
 * <p>For reads we maintain a sentinel: a {@link #selectedEngine()} that is
 * {@code null} means "no engine is healthy enough to read" and the
 * {@link com.polyglotdb.coordinator.ReadCoordinator} must fall back to the
 * primary engine unconditionally when the router is consulted.
 *
 * <p>The {@code REASON_NO_ENGINE_HEALTHY} constant is used only when the
 * sentinel is in effect. It does not exist as a separate field — callers
 * inspect the {@code selectedEngine} for nullity.
 */
public record RouteDecision(
    EngineType selectedEngine,
    String reason
) {
    public static final String REASON_PREFIX_HASH = "prefix:hash:";
    public static final String REASON_PREFIX_BTREE = "prefix:btree:";
    public static final String REASON_PREFIX_LSM = "prefix:lsm:";
    public static final String REASON_WORKLOAD = "workload";
    public static final String REASON_DEFAULT = "default";

    /**
     * Marked reason string attached when the sentinel {@code null} engine
     * decision was produced (every engine unhealthy).
     */
    public static final String REASON_NO_ENGINE_HEALTHY = "no-engine-healthy";
}