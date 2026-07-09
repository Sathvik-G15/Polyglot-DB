package com.polyglotdb.control;

/**
 * Observer for {@link StaleLeaderEvent}.
 *
 * <p>This is a pure observability hook. Implementations MUST NOT throw,
 * MUST NOT block the calling thread for any meaningful time, and MUST NOT
 * mutate replication-manager state.
 *
 * <p>Default observer registered by {@code HybridClusterHarness} and
 * {@code KVStore}'s hybrid constructor is {@code Slf4jStaleLeaderObserver}.
 */
public interface StaleLeaderObserver {
    void onStaleLeader(StaleLeaderEvent event);
}