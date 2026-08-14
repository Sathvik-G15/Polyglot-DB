package com.polyglotdb.coordinator;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.HashEngine;

import java.util.List;

/**
 * Selects which storage engine to use for read and write operations.
 *
 * <p>Routing is based on:
 * <ol>
 *   <li><b>Explicit prefix:</b> Keys starting with {@code hash:}, {@code btree:}, {@code lsm:}
 *       are routed to the corresponding engine type</li>
 *   <li><b>Workload-based:</b> If reads exceed 85% of traffic and HashEngine hit ratio
 *       exceeds 70%, route to HashEngine for hot key acceleration</li>
 *   <li><b>Default:</b> Route to LMDB (B-Tree) for general reads</li>
 * </ol>
 *
 * <p>Write and delete operations always route to RocksDB (LSM-Tree, write-optimized).
 *
 * <p>This router is read-only with respect to the WorkloadTracker - it only
 * calls {@link WorkloadTracker#getProfile()} to inform routing decisions.
 * It does NOT record any metrics itself.
 */
public class OperationRouter {

    private static final String PREFIX_HASH = "hash:";
    private static final String PREFIX_BTREE = "btree:";
    private static final String PREFIX_LSM = "lsm:";

    private static final long MIN_OPS_FOR_WORKLOAD_ROUTING = 1000;
    private static final double READ_RATIO_THRESHOLD = 0.85;
    private static final double HASH_HIT_RATIO_THRESHOLD = 0.70;

    private final WorkloadTracker tracker;
    private final HashEngine hashEngine;
    private final StorageEngine lmdbEngine;
    private final StorageEngine rocksdbEngine;

    public OperationRouter(
            WorkloadTracker tracker,
            HashEngine hashEngine,
            StorageEngine lmdbEngine,
            StorageEngine rocksdbEngine) {
        this.tracker = tracker;
        this.hashEngine = hashEngine;
        this.lmdbEngine = lmdbEngine;
        this.rocksdbEngine = rocksdbEngine;
    }

    /**
     * Select the engine to use for reading a key.
     *
     * @param key the key to route, must not be null
     * @return the selected engine, or {@code null} if no engine is healthy
     *         (caller should fall back to primary regardless of routing)
     */
    public StorageEngine selectForRead(String key) {
        RouteDecision decision = explainReadRouting(key);
        return (decision.selectedEngine() == null)
                ? null
                : selectEngine(decision.selectedEngine());
    }

    /**
     * Explain why a particular engine was selected for a key.
     *
     * <p>Returns a sentinel {@link RouteDecision} with {@code selectedEngine
     * == null} when <i>every</i> configured engine reports itself unhealthy.
     * The downstream {@code ReadCoordinator} treats {@code null} as "the
     * router has nothing to offer; go to primary unconditionally".
     *
     * @param key the key to route
     * @return the routing decision with engine type and reason; the engine
     *         may be {@code null} when no engine is healthy (rare)
     */
    public RouteDecision explainReadRouting(String key) {
        if (key.startsWith(PREFIX_HASH)) {
            if (hashEngine != null && hashEngine.isHealthy()) {
                return new RouteDecision(EngineType.HASH_TABLE, RouteDecision.REASON_PREFIX_HASH);
            }
            if (lmdbEngine != null && lmdbEngine.isHealthy()) {
                return new RouteDecision(EngineType.B_TREE, RouteDecision.REASON_PREFIX_HASH + " (fallback)");
            }
            if (rocksdbEngine != null && rocksdbEngine.isHealthy()) {
                return new RouteDecision(EngineType.LSM_TREE,
                        RouteDecision.REASON_PREFIX_HASH + " (fallback)");
            }
            return new RouteDecision(null, RouteDecision.REASON_PREFIX_HASH
                    + " " + RouteDecision.REASON_NO_ENGINE_HEALTHY);
        }

        if (key.startsWith(PREFIX_BTREE)) {
            if (lmdbEngine != null && lmdbEngine.isHealthy()) {
                return new RouteDecision(EngineType.B_TREE, RouteDecision.REASON_PREFIX_BTREE);
            }
            if (rocksdbEngine != null && rocksdbEngine.isHealthy()) {
                return new RouteDecision(EngineType.LSM_TREE, RouteDecision.REASON_PREFIX_BTREE + " (fallback)");
            }
            return new RouteDecision(null, RouteDecision.REASON_PREFIX_BTREE
                    + " " + RouteDecision.REASON_NO_ENGINE_HEALTHY);
        }

        if (key.startsWith(PREFIX_LSM)) {
            if (rocksdbEngine != null && rocksdbEngine.isHealthy()) {
                return new RouteDecision(EngineType.LSM_TREE, RouteDecision.REASON_PREFIX_LSM);
            }
            return new RouteDecision(null, RouteDecision.REASON_PREFIX_LSM
                    + " " + RouteDecision.REASON_NO_ENGINE_HEALTHY);
        }

        // No prefix — workload-based or default.
        WorkloadTracker.WorkloadProfile profile = tracker.getProfile();
        if (profile.totalOps() < MIN_OPS_FOR_WORKLOAD_ROUTING) {
            return defaultOrSentinel();
        }

        WorkloadTracker.EngineStats hashStats = profile.perEngine().get(EngineType.HASH_TABLE);
        if (hashStats == null || hashStats.reads() < 100) {
            return defaultOrSentinel();
        }

        if (hashEngine != null
                && hashEngine.isHealthy()
                && profile.readRatio() > READ_RATIO_THRESHOLD
                && hashStats.hitRatio() > HASH_HIT_RATIO_THRESHOLD) {
            return new RouteDecision(EngineType.HASH_TABLE, RouteDecision.REASON_WORKLOAD);
        }

        return defaultOrSentinel();
    }

    /**
     * Resolve the default-or-sentinel decision tree: prefer LMDB if healthy,
     * else RocksDB if healthy, else the {@code null}-engine sentinel which
     * tells the caller to fall through to primary directly.
     */
    private RouteDecision defaultOrSentinel() {
        if (lmdbEngine != null && lmdbEngine.isHealthy()) {
            return new RouteDecision(EngineType.B_TREE, RouteDecision.REASON_DEFAULT);
        }
        if (rocksdbEngine != null && rocksdbEngine.isHealthy()) {
            return new RouteDecision(EngineType.LSM_TREE, RouteDecision.REASON_DEFAULT);
        }
        return new RouteDecision(null, RouteDecision.REASON_NO_ENGINE_HEALTHY);
    }

    /**
     * Select the engine for writes. Always returns RocksDB (LSM-Tree).
     *
     * @return RocksDB (primary) engine
     */
    public StorageEngine selectForWrite() {
        return rocksdbEngine;
    }

    /**
     * Select the engine for deletes. Always returns RocksDB (LSM-Tree).
     *
     * @param key the key being deleted (unused in current implementation)
     * @return RocksDB (primary) engine
     */
    public StorageEngine selectForDelete(String key) {
        return rocksdbEngine;
    }

    private StorageEngine selectEngine(EngineType type) {
        return switch (type) {
            case HASH_TABLE -> hashEngine;
            case B_TREE -> lmdbEngine;
            case LSM_TREE -> rocksdbEngine;
        };
    }

    public HashEngine getHashEngine() {
        return hashEngine;
    }

    public StorageEngine getLmdbEngine() {
        return lmdbEngine;
    }

    public StorageEngine getRocksdbEngine() {
        return rocksdbEngine;
    }

    public WorkloadTracker getTracker() {
        return tracker;
    }
}