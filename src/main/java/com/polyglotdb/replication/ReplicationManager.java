package com.polyglotdb.replication;

import com.polyglotdb.control.StaleLeaderObserver;
import com.polyglotdb.network.ConnectionState;
import com.polyglotdb.network.ErrorCode;
import com.polyglotdb.wal.WALEntry;
import io.netty.channel.Channel;

import java.util.Map;

public interface ReplicationManager {
    /**
     * Phase-3 audit fix: explicit lifecycle hook. Implementations must
     * be idempotent (second call is a no-op) and must shut down all
     * background executors + drain the per-peer push queues before
     * returning. Called by {@code KVStore.doClose()} via the concrete
     * type so the rollback path can stop an instance whose concrete
     * type is known statically.
     *
     * <p>Default is a no-op so existing test stubs continue to compile.
     */
    default void stop() { /* no-op for test stubs */ }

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

    /**
     * Phase-4 I12: a peer has requested a full snapshot because our WAL
     * floor has advanced past its divergence gap. The implementation
     * should create a local engine checkpoint and stream it back as
     * {@code SNAPSHOT_CHUNK} frames. Default no-op for stubs.
     */
    default void onSnapshotRequest(String sourceNodeId, long floorSeq) { /* no-op */ }

    /**
     * Phase-4 I12: a chunk of an in-flight snapshot transfer.
     * Accumulated by the receiving side until {@link #onSnapshotDone}
     * triggers the install.
     */
    default void onSnapshotChunk(String sourceNodeId, int transferId, String fileName,
                                 int chunkIndex, int totalChunks, byte[] payload) { /* no-op */ }

    /**
     * Phase-4 I12: the sender has finished streaming the snapshot. The
     * receiving side should install it (engine dir swap + reopen + applied
     * seq bump) and transition the peer back to {@code SYNCED}.
     */
    default void onSnapshotDone(String sourceNodeId, int transferId, int totalFiles, long appliedSeq) { /* no-op */ }
    boolean isBackpressureNeeded();
    long getPeerLag(String peerId);
    ReplicationPeerState getPeerState(String peerId);
    void markPeerFailed(String peerId);

    /**
     * PR-2: number of distinct peers configured for this
     * {@code ReplicationManager}. Returns {@code 0} when no
     * {@link ReplicationConfig} has been wired (single-node / test
     * stubs). The default implementation walks
     * {@link com.polyglotdb.network.ConnectionState} maps where
     * available; concrete classes override for accuracy.
     */
    default int configuredPeerCount() {
        return 0;
    }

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

/**
 * Phase-5 (QUORUM_REPLICATED) — Block the caller until {@code minAckCount}
 * distinct peers have acked at least sequence {@code seq}, or until
 * {@code timeoutMs} elapses (whichever fires first).
 *
 * <p>Implementations return {@code true} when the quorum was reached
 * within the timeout (caller may proceed with ack-after-buffer fast
 * path), or {@code false} when the timeout fired (caller must fall back
 * to inline fsync to keep the write durable).
 *
 * <p>Default implementation returns {@code false} so stub instances
 * (used in single-node tests) force the inline-fsync fallback path.
 * Real implementations in {@link ReplicationManagerImpl} track per-seq
 * peer acks and wake blocked callers.
 *
 * @param seq         the WAL sequence number the caller is waiting on
 * @param minAckCount how many distinct peer ACKs are required
 * @param timeoutMs   maximum time to wait; 0 means do not wait
 * @return true if quorum reached, false on timeout
 */
default boolean awaitQuorum(long seq, int minAckCount, long timeoutMs) {
    return false;
}
}