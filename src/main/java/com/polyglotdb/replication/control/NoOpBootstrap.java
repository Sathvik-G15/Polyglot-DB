package com.polyglotdb.replication.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Phase-1 default bootstrap policy.
 *
 * <p>Trusts a cold boot only when:
 * <ul>
 *   <li>the supplied engine factory returns no entries, AND</li>
 *   <li>the supplied epoch store either has no marker or records the initial
 *       zero epoch.</li>
 * </ul>
 *
 * <p>Replaced in Phase 2-Hybrid by a control-plane-driven rule.
 */
public final class NoOpBootstrap implements BootstrapRule {

    private static final Logger logger = LoggerFactory.getLogger(NoOpBootstrap.class);

    private final EngineCountSupplier engineCount;
    private final EpochStore epochStore;

    public NoOpBootstrap(EngineCountSupplier engineCount, EpochStore epochStore) {
        this.engineCount = engineCount;
        this.epochStore = epochStore;
    }

    @Override
    public boolean canAcceptOnColdBoot() {
        // Engines empty?
        if (engineCount.totalEntries() > 0L) {
            logger.info("NoOpBootstrap rejected: engine data present (entries={})",
                engineCount.totalEntries());
            return false;
        }
        // Epoch marker either absent or at the initial-zero epoch?
        try {
            if (Files.exists(epochStore.cachedEpochFilePath())
                && epochStore.cachedLastSeenEpoch() != EpochStore.DEFAULT_EPOCH) {
                logger.info("NoOpBootstrap rejected: epoch marker present at non-zero");
                return false;
            }
        } catch (Exception e) {
            logger.warn("NoOpBootstrap rejected: epoch store check failed: {}", e.toString());
            return false;
        }
        return true;
    }

    /** Source of "how many entries do all engines currently hold?". */
    @FunctionalInterface
    public interface EngineCountSupplier {
        long totalEntries();
    }
}
