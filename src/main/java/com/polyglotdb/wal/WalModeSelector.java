package com.polyglotdb.wal;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides the actual {@link WalMode} pixel-by-pixel in {@link WalMode#AUTO} mode.
 *
 * <p>The selector is consulted on every async append. The wiring is
 * deliberately minimal — three sources of truth, in priority order:
 *
 * <ol>
 *   <li><b>Operator override</b> — system property
 *       {@code polyglotdb.wal.mode} ({@code sync}, {@code async}, or
 *       {@code auto}). Highest priority; bypasses every check below.
 *       Useful for chaos tests and operators who want to pin a mode.</li>
 *
 *   <li><b>Hybrid-mode flag</b> — {@code hybridMode} setter. When true,
 *       we are running in cluster mode and the safe default is
 *       {@link WalMode#SYNCHRONOUS}. Single-node deployments leave this at
 *       {@code false} and get the high-throughput async path.</li>
 *
 *   <li><b>Lease-confidence callback</b> — {@link #leaseConfidence} is a
 *       supplier that returns {@code true} when the local node holds its
 *       lease with high confidence (recent heartbeats, quorum health, no
 *       election in progress). Wire from
 *       {@code LeaderElectionService.isHighConfidenceLeaseHeld()} when hybrid
 *       mode is enabled. In hybrid mode with high confidence: async.
 *       Hybrid mode with low confidence: synchronous fallback (safety net).</li>
 * </ol>
 *
 * <h2>Decision table</h2>
 *
 * <pre>
 * override = "sync"     -> SYNCHRONOUS          (always)
 * override = "async"    -> ASYNC_GROUP_COMMIT    (always)
 * override = "auto"     -> AUTO                  (recurses through below)
 * override unset, or "auto", and:
 *   (hybridMode | quorumModeEnabled) & clusterSize>=3 -> QUORUM_REPLICATED
 *   hybridMode=false                             -> ASYNC_GROUP_COMMIT
 *   hybridMode=true,  leaseConfidence=true        -> ASYNC_GROUP_COMMIT
 *   hybridMode=true,  leaseConfidence=false       -> SYNCHRONOUS
 * </pre>
 *
 * <h2>Thread safety</h2>
 *
 * <p>All fields are {@code volatile}; reads of the setters don't have a
 * happens-before relationship with {@link #determine()}. That's fine — the
 * selector is consulted on the writer's hot path, and the worst case is one
 * "wrong" mode pick before the volatility flag propagates. The next call
 * sees the latest state.</p>
 */
public final class WalModeSelector {

    private static final Logger logger = LoggerFactory.getLogger(WalModeSelector.class);

    public static final String MODE_SYSTEM_PROPERTY = "polyglotdb.wal.mode";

    /**
     * System property that pins the cluster size assumption used by AUTO
     * mode for QUORUM_REPLICATED selection. Operators with a known
     * deployment size can set this to avoid the WAL having to introspect
     * the cluster at startup.
     */
    public static final String CLUSTER_SIZE_SYSTEM_PROPERTY = "polyglotdb.cluster.size";

    private volatile boolean hybridMode = false;

    /**
     * Phase-5 (QUORUM_REPLICATED) — opt-in flag for the
     * replication-only constructor (i.e. legacy mesh without Ratis).
     * When {@code true}, the cluster-size check below runs even
     * though {@link #hybridMode} is {@code false}, so a 3+-node
     * replication-only store selects {@link WalMode#QUORUM_REPLICATED}
     * and engages the buffered (no-inline-fsync) path.
     *
     * <p>The hybrid path keeps using {@link #hybridMode} — it has its
     * own lease-confidence gate. Setting both flags is fine; they are
     * independent switches and {@link #determine()} evaluates the
     * cluster-size check under either of them.
     */
    private volatile boolean quorumModeEnabled = false;

    /**
     * Supplier returning {@code true} if the local node currently holds a
     * high-confidence lease (recent heartbeats + Ratis quorum + no election in
     * progress). Defaults to {@code () -> true} so consumers that haven't
     * wired the lease check don't accidentally fall into the sync fallback.
     */
    private volatile java.util.function.BooleanSupplier leaseConfidence = () -> true;

    /**
     * Supplier returning the current cluster size (including the local node).
     * Defaults to 1 so consumers that haven't wired the cluster hook don't
     * accidentally fall into the QUORUM_REPLICATED path.
     */
    private volatile java.util.function.IntSupplier clusterSizeSupplier = () -> 1;

    public void setHybridMode(boolean hybridMode) {
        this.hybridMode = hybridMode;
        logger.info("WalModeSelector hybridMode={}", hybridMode);
    }

    public boolean isHybridMode() {
        return hybridMode;
    }

    /**
     * Phase-5 (QUORUM_REPLICATED): opt the replication-only cluster
     * into QUORUM_REPLICATED selection. Wire from
     * {@code KVStore} when the configured cluster size is {@code >= 3}
     * (or when the operator has pinned a smaller cluster for
     * development). The flag is independent of {@link #hybridMode} so
     * the two paths can coexist on the same binary without confusing
     * each other.
     */
    public void setQuorumModeEnabled(boolean enabled) {
        this.quorumModeEnabled = enabled;
        logger.info("WalModeSelector quorumModeEnabled={}", enabled);
    }

    public boolean isQuorumModeEnabled() {
        return quorumModeEnabled;
    }

    /**
     * Wire the live lease-health callback. Called by
     * {@code LeaderElectionService} at startup and on epoch transitions.
     */
    public void setLeaseConfidence(java.util.function.BooleanSupplier supplier) {
        if (supplier != null) {
            this.leaseConfidence = supplier;
        }
    }

    /**
     * Wire the live cluster-size callback. Called by
     * {@code ReplicationConfig} at startup so QUORUM_REPLICATED can be
     * selected when the cluster has enough nodes to make the quorum
     * meaningful.
     */
    public void setClusterSizeSupplier(java.util.function.IntSupplier supplier) {
        if (supplier != null) {
            this.clusterSizeSupplier = supplier;
        }
    }

    /**
     * Compute the runtime mode for an append. Consults operator override,
     * hybrid-mode flag, cluster size, and (if hybrid) the lease-confidence
     * supplier in that order; falls back to
     * {@link WalMode#ASYNC_GROUP_COMMIT} when no signal is set.
     */
    public WalMode determine() {
        String override = System.getProperty(MODE_SYSTEM_PROPERTY);
        if (override != null) {
            String lower = override.toLowerCase();
            if ("sync".equals(lower) || "synchronous".equals(lower)) {
                return WalMode.SYNCHRONOUS;
            }
            if ("async".equals(lower) || "group_commit".equals(lower) || "group".equals(lower)) {
                return WalMode.ASYNC_GROUP_COMMIT;
            }
            if ("quorum".equals(lower) || "quorum_replicated".equals(lower)) {
                return WalMode.QUORUM_REPLICATED;
            }
            if ("auto".equals(lower)) {
                // fall through
            } else {
                logger.warn("Unknown polyglotdb.wal.mode='{}', defaulting to AUTO", override);
            }
        }

        // Cluster-size check runs for both hybrid mode and the
        // replication-only quorum opt-in. Either flag is sufficient —
        // the actual behavior is the same (buffered writes, await
        // M-of-N peer ACKs). The flag split keeps the lease-confidence
        // gate isolated to the hybrid path.
        if (hybridMode || quorumModeEnabled) {
            int clusterSize = clusterSizeFromSupplier();
            if (clusterSize >= 3) {
                return WalMode.QUORUM_REPLICATED;
            }
        }

        if (!hybridMode) {
            // Replication-only path with N<3 (or no cluster-size
            // supplier): keep the single-node async default.
            return WalMode.ASYNC_GROUP_COMMIT;
        }

        // Hybrid mode: defer to lease confidence.
        boolean confident;
        try {
            confident = leaseConfidence.getAsBoolean();
        } catch (RuntimeException e) {
            logger.warn("leaseConfidence supplier threw: {} — falling back to SYNCHRONOUS",
                e.getMessage());
            confident = false;
        }
        return confident ? WalMode.ASYNC_GROUP_COMMIT : WalMode.SYNCHRONOUS;
    }

    private int clusterSizeFromSupplier() {
        // System-property override takes precedence so tests can pin
        // cluster size without wiring the supplier.
        String sysProp = System.getProperty(CLUSTER_SIZE_SYSTEM_PROPERTY);
        if (sysProp != null) {
            try {
                return Integer.parseInt(sysProp.trim());
            } catch (NumberFormatException nfe) {
                logger.warn("Invalid {}='{}', falling back to supplier",
                    CLUSTER_SIZE_SYSTEM_PROPERTY, sysProp);
            }
        }
        try {
            return clusterSizeSupplier.getAsInt();
        } catch (RuntimeException e) {
            logger.warn("clusterSizeSupplier threw: {} — assuming size=1",
                e.getMessage());
            return 1;
        }
    }
}
