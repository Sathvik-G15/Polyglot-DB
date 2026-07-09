package com.polyglotdb.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default {@link StaleLeaderObserver} that logs at {@code WARN}.
 *
 * <p>Constructed with the local {@code nodeId} so the diagnostic log line
 * indicates which node detected the stale push. The implementation is
 * <b>not</b> a singleton — each {@code HybridClusterHarness}-managed node
 * has its own instance.
 */
public final class Slf4jStaleLeaderObserver implements StaleLeaderObserver {

    private static final Logger log = LoggerFactory.getLogger(Slf4jStaleLeaderObserver.class);

    private final String nodeId;

    public Slf4jStaleLeaderObserver(String nodeId) {
        this.nodeId = nodeId;
    }

    @Override
    public void onStaleLeader(StaleLeaderEvent event) {
        log.warn("STALE_LEADER_PUSH_REJECTED node={} remotePeer={} incomingEpoch={} localHigh={} reason={}",
            nodeId, event.peerNodeId(), event.incomingEpoch(),
            event.localHigh(), event.reason());
    }
}