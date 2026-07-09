package com.polyglotdb.replication;

import com.polyglotdb.control.StaleLeaderObserver;
import com.polyglotdb.network.ConnectionState;
import com.polyglotdb.network.ErrorCode;
import com.polyglotdb.wal.WALEntry;
import io.netty.channel.Channel;

import java.util.Map;

public interface ReplicationManager {
    ConnectionState getOrCreateState(Channel channel);
    void onPeerConnected(String peerId);
    void onChannelInactive(Channel channel);
    void onPushReceived(String sourceNodeId, byte[] walBatch);
    void onPullRequest(String sourceNodeId, long fromSeq, int limit);
    void onPullResponse(String sourceNodeId, byte[] walBatch);
    void onAck(String peerId, long highestSeq);
    void onError(ErrorCode code, String message);
    void onStalePeerNotice(String sourceNodeId, long floorSeq);
    void onBackpressure(String peerId);
    boolean isBackpressureNeeded();
    long getPeerLag(String peerId);
    ReplicationPeerState getPeerState(String peerId);
    void markPeerFailed(String peerId);

/**
 * Returns the highest WAL sequence number this node has applied
 * for entries originating from {@code sourceNodeId}.
 *
 * Used by the channel handler to ACK the true current watermark
 * rather than the last sequence in a received batch, so that
 * duplicate pushes produce a correct (non-regressing) ACK.
 */
long getCurrentSequenceForPeer(String sourceNodeId);

/**
 * Called by the local write path (Phase 2: HybridReplicationCoordinator)
 * after a new entry has been durably appended to the local WAL. The
 * replication manager enqueues the entry for push to all known peers.
 *
 * <p>For Phase-1 (legacy mesh) this is a no-op — peers receive entries
 * via the channel handler. For Phase-2 (hybrid) this is the trigger
 * that schedules an outbound PUSH carrying the stamped leaderEpoch.
 */
void markLocalAndPush(WALEntry entry);

/**
 * Phase-2 (hybrid) receive-side fencing gate. Called by
 * {@code ReplicationChannelHandler} BEFORE the batch is appended to the
 * local WAL. Verifies the incoming {@code leaderEpoch} against this node's
 * last-seen high-water mark for the given {@code sourceNodeId}.
 *
 * <p>If accepted, the local high-water mark is advanced to
 * {@code incomingEpoch} (called "bump") so subsequent stale pushes from
 * the same old leader are rejected without ever touching the WAL.
 *
 * <p>Returns the {@link com.polyglotdb.replication.control.EpochGuard.Decision}
 * that captures the gate's verdict; the caller decides whether to apply
 * the batch, send an error, or drop silently on the channel.
 */
com.polyglotdb.replication.control.EpochGuard.Decision verifyIncomingEpoch(
    String sourceNodeId, long incomingEpoch,
    com.polyglotdb.replication.control.EpochGuard.BootMode mode);

/**
 * Register a {@link StaleLeaderObserver} to be notified when this manager
 * silently rejects a PUSH on the data plane. Observers are invoked from the
 * data-plane receive thread (the {@code replicationExecutor}); they MUST NOT
 * block or throw. Passing {@code null} unregisters (replaces with empty
 * observer set). Multiple registrations are allowed.
 */
default void addStaleLeaderObserver(StaleLeaderObserver observer) { /* empty default */ }
default void removeStaleLeaderObserver(StaleLeaderObserver observer) { /* empty default */ }
}