package com.polyglotdb.replication.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cold-boot gate that decides whether {@link EpochGuard} should be operating
 * in {@link EpochGuard.BootMode#COLD_BOOT} or {@link EpochGuard.BootMode#WARM}
 * for the current node.
 *
 * <p>Phase 1 ships {@link NoOpBootstrap}, which trusts only empty stores. In
 * Phase 2-Hybrid this default will be replaced by an implementation backed by
 * the control-plane leader election service.
 *
 * <p>{@code canAcceptOnColdBoot()} returns {@code true} iff:
 * <ul>
 *   <li>none of the engines reported any data, AND</li>
 *   <li>the {@link EpochStore} marker is absent <em>or</em> records epoch=0.</li>
 * </ul>
 */
public interface BootstrapRule {

    boolean canAcceptOnColdBoot();
}
