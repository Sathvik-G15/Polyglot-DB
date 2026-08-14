package com.polyglotdb.replication.snapshot;

/**
 * Phase-4 invariant I12 stub: snapshot transfer between peers.
 *
 * <p>The {@link com.polyglotdb.replication.ReplicationManagerImpl}
 * detects the situation where a peer's WAL has truncated past a local
 * divergence gap (the {@code STALE_RESYNC} state). The truncated
 * entries cannot be recovered via {@code PULL_REQUEST} — the peer
 * simply does not have them anymore. Full snapshot transfer is the
 * only correct way to recover, and is currently unimplemented (see
 * {@code docs/plan.md} Phase-4 I12).
 *
 * <p>This interface is the extension point for Phase-4 I12. The
 * default implementation ({@link NoOpSnapshotTransfer}) logs the gap
 * and returns {@link Outcome#NOT_SUPPORTED}. A real implementation
 * would stream a local RocksDB/LMDB checkpoint over a gRPC streaming
 * RPC, install the snapshot on the peer, and transition the peer
 * back from {@code STALE_RESYNC} to {@code SYNCED}.
 *
 * <p>Pre-existing behaviour (an inline ERROR log inside
 * {@code ReplicationManagerImpl.markPeerForStaleResync}) has been
 * routed through this interface so future Phase-4 work has a single
 * place to wire in real snapshot transfer logic.
 */
public interface SnapshotTransferService {

    /**
     * Request a snapshot transfer to recover a peer whose WAL has
     * truncated past a divergence gap.
     *
     * @param peerId       the diverged peer
     * @param oldLastAcked the local last-acked sequence for this peer
     *                    before the gap was detected
     * @param peerFloorSeq the peer's reported WAL floor sequence; the
     *                    gap is {@code (oldLastAcked, peerFloorSeq)}
     * @return outcome of the request — see {@link Outcome}
     */
    Outcome requestSnapshotTransfer(String peerId,
                                    long oldLastAcked,
                                    long peerFloorSeq);

    /**
     * Outcome of a snapshot transfer request.
     */
    enum Outcome {
        /** A real snapshot transfer has been initiated. */
        INITIATED,
        /** Snapshot transfer is not supported in this build. */
        NOT_SUPPORTED,
        /** Snapshot transfer was attempted but failed; peer remains STALE_RESYNC. */
        FAILED
    }
}
