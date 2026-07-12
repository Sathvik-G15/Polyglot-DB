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

    private volatile boolean hybridMode = false;

    /**
     * Supplier returning {@code true} if the local node currently holds a
     * high-confidence lease (recent heartbeats + Ratis quorum + no election in
     * progress). Defaults to {@code () -> true} so consumers that haven't
     * wired the lease check don't accidentally fall into the sync fallback.
     */
    private volatile java.util.function.BooleanSupplier leaseConfidence = () -> true;

    public void setHybridMode(boolean hybridMode) {
        this.hybridMode = hybridMode;
        logger.info("WalModeSelector hybridMode={}", hybridMode);
    }

    public boolean isHybridMode() {
        return hybridMode;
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
     * Compute the runtime mode for an append. Consults operator override,
     * hybrid-mode flag, and (if hybrid) the lease-confidence supplier in
     * that order; falls back to {@link WalMode#ASYNC_GROUP_COMMIT} when no
     * signal is set.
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
            if ("auto".equals(lower)) {
                // fall through
            } else {
                logger.warn("Unknown polyglotdb.wal.mode='{}', defaulting to AUTO", override);
            }
        }

        if (!hybridMode) {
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
}
