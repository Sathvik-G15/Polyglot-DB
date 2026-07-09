package com.polyglotdb.replication.log;

import com.polyglotdb.replication.ReplicationPeerState;
import com.polyglotdb.replication.ReplicationState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * Tracks the highest known epoch for each peer and drives the stale-peer
 * recovery workflow.
 *
 * <p>When a peer detects that its local WAL floor has advanced past the
 * sequence number a remote peer is requesting, it sends a
 * {@code STALE_PEER_NOTICE} frame. The recipient (peer) uses this class
 * to:
 * <ol>
 *   <li>Record the floor sequence number reported by the remote peer.</li>
 *   <li>Transition that peer's state to {@link ReplicationState#STALE_RESYNC}.</li>
 *   <li>Trigger a full resync (RocksDB snapshot + replay) for that peer.</li>
 * </ol>
 *
 * <p>Thread-safe: all public methods are thread-safe.
 */
public class StalePeerManager {

    private static final Logger logger = LoggerFactory.getLogger(StalePeerManager.class);

    private final Map<String, Long> peerFloorSeq = new ConcurrentHashMap<>();

    private final BiConsumer<String, Long> resyncTrigger;

    public StalePeerManager(BiConsumer<String, Long> resyncTrigger) {
        this.resyncTrigger = resyncTrigger;
    }

    /**
     * Called when a peer receives a STALE_PEER_NOTICE from another peer.
     * Records the floor and triggers a full resync for that peer.
     *
     * @param peerId   the peer that reported the stale condition
     * @param floorSeq the peer's current WAL minimum sequence number
     */
    public void onStalePeerNotice(String peerId, long floorSeq) {
        peerFloorSeq.put(peerId, floorSeq);
        logger.info("Peer {} reported stale WAL floor={} — initiating full resync",
                peerId, floorSeq);

        triggerResync(peerId, floorSeq);
    }

    /**
     * Returns the last reported floor sequence for a peer, or 0 if unknown.
     */
    public long getFloorSeq(String peerId) {
        return peerFloorSeq.getOrDefault(peerId, 0L);
    }

    private void triggerResync(String peerId, long floorSeq) {
        try {
            resyncTrigger.accept(peerId, floorSeq);
        } catch (Exception e) {
            logger.error("Resync trigger failed for peer {}: {}", peerId, e.getMessage(), e);
        }
    }
}