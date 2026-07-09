package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineType;

/**
 * Result of a routing decision - which engine was selected and why.
 *
 * <p>Returned by {@link OperationRouter#explainReadRouting(String)} to allow
 * CLI to show the user why a particular engine was chosen for a key.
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
}