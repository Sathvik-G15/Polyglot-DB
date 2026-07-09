package com.polyglotdb.control;

import java.time.Instant;

/**
 * Emitted by {@link com.polyglotdb.replication.ReplicationManagerImpl} when
 * a PUSH carrying a stale {@code leaderEpoch} is silently rejected on
 * the data plane.
 *
 * <p>This event is for observability and metrics only — the rejection already
 * happened on the data plane and no corrective action is required from
 * observers. The control-plane epoch transition is what recovers the cluster;
 * subscribers can use this event for alerting.
 *
 * @param peerNodeId    the source node that sent the stale push
 * @param incomingEpoch the leaderEpoch stamped on the rejected entry
 * @param localHigh     this node's current high water mark for that source
 * @param observedAt    when the rejection happened (server clock)
 * @param reason        the {@code EpochGuard.Decision.reason()} string
 */
public record StaleLeaderEvent(
    String peerNodeId,
    long incomingEpoch,
    long localHigh,
    Instant observedAt,
    String reason
) {
    public static StaleLeaderEvent of(String peerNodeId, long incomingEpoch,
                                      long localHigh, String reason) {
        return new StaleLeaderEvent(peerNodeId, incomingEpoch, localHigh,
            Instant.now(), reason);
    }
}