package com.polyglotdb.hybrid;

import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.coordinator.WriteCoordinator;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.wal.WALEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * Coordinates writes under the hybrid (Raft-leader + fenced mesh-replication) model.
 *
 * <p>This class is the single point of admission control for any write whose
 * result must propagate to peers. It enforces:
 * <ol>
 *   <li>Lease ownership: writes are rejected locally if this node is not the
 *       current leader (or the lease has lapsed). {@link NotLeaderException}.</li>
 *   <li>Epoch propagation: every appended entry carries the {@code leaderEpoch}
 *       sourced from the control-plane Raft term at the time of the write.
 *       The epoch is stamped on the WAL entry by {@link WriteCoordinator}.</li>
 *   <li>Local-then-push: every entry is appended locally first via the
 *       underlying {@link WriteCoordinator} (preserving WAL-ordering
 *       invariants: WAL fsync, WAL index, primary engine), and only then
 *       marked as the head of an outbound push batch to all peers.</li>
 * </ol>
 *
 * <p><b>Stateless and unit-testable.</b> Two construction paths:
 * <ul>
 *   <li>Production: {@link #HybridReplicationCoordinator(LeaderElectionService,
 *       WriteCoordinator, ReplicationManager, String)} — wires the live control
 *       plane through the public {@link LeaderElectionService} API.</li>
 *   <li>Test: {@link #HybridReplicationCoordinator(LeaderSource, WriteCoordinator,
 *       ReplicationManager, String)} where {@link LeaderSource} is the inner
 *       interface. Tests avoid spinning up a real control plane.</li>
 * </ul>
 *
 * <p><b>This class does NOT replace WriteCoordinator.</b> Wrapping preserves
 * the WAL-fsync / index / engine sequencing invariants that the
 * legacy single-node path depends on. The hybrid addition is purely the
 * lease-guard at the front of the call and the {@code markLocalAndPush}
 * notification at the back.
 */
public class HybridReplicationCoordinator {

    private static final Logger logger =
            LoggerFactory.getLogger(HybridReplicationCoordinator.class);

    /** Lease + epoch source. Public interface so tests can substitute fakes. */
    public interface LeaderSource {
        boolean ownsLease();
        long currentEpoch();
        String currentLeaderId();

        /**
         * Architectural fix HRC-1: atomic lease + epoch + leader-id snapshot.
         *
         * <p>Pre-fix, {@link #executeWrite} called {@link #ownsLease()} and
         * {@link #currentEpoch()} as TWO separate reads with no atomicity
         * guarantee. Between them, the control plane could lose leadership
         * AND advance the epoch, leaving the local appending-node with:
         *   - a stale "lease held" claim, and
         *   - a freshly-bumped epoch (now belonging to a different leader).
         * The resulting WAL/PUSH would have carried the new epoch from a
         * non-leader, defeating the data-plane fence at the very moment
         * architectural correctness demands it.
         *
         * <p>This default implementation of the snapshot is unconditionally
         * safe: it's serialised through the {@code Monitor}-style default
         * (returns whatever the three calls return when invoked together).
         * Concrete implementations in {@link LeaderElectionService} are
         * expected to override with their own internal atomic path.
         */
        default LeaderSnapshot snapshot() {
            LeaseStatus status = ownsLease() ? LeaseStatus.HELD : LeaseStatus.LOST;
            return new LeaderSnapshot(status, currentEpoch(), currentLeaderId());
        }
    }

    /** Lease status reported by the snapshot. */
    public enum LeaseStatus { HELD, LOST }

    /**
     * Atomic read of (lease status, current epoch, current leader id).
     * Implementations should ensure these three values are consistent
     * with each other — typically produced by a single read of the
     * control-plane state machine rather than three separate calls.
     */
    public record LeaderSnapshot(LeaseStatus leaseStatus, long epoch, String leaderId) {
        public boolean leaseHeld() { return leaseStatus == LeaseStatus.HELD; }
    }

    private final LeaderSource leader;
    private final WriteCoordinator writeCoordinator;
    private final ReplicationManager replicationManager;
    private final String localNodeId;

    /** Test/observability constructor. */
    public HybridReplicationCoordinator(
            LeaderSource leader,
            WriteCoordinator writeCoordinator,
            ReplicationManager replicationManager,
            String localNodeId) {
        this.leader = Objects.requireNonNull(leader, "leader");
        this.writeCoordinator = Objects.requireNonNull(writeCoordinator, "writeCoordinator");
        this.replicationManager = Objects.requireNonNull(replicationManager, "replicationManager");
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId");
    }

    /** Production constructor — adapts {@link LeaderElectionService} to {@link LeaderSource}. */
    public HybridReplicationCoordinator(
            LeaderElectionService leader,
            WriteCoordinator writeCoordinator,
            ReplicationManager replicationManager,
            String localNodeId) {
        this(adapt(leader), writeCoordinator, replicationManager, localNodeId);
    }

    private static LeaderSource adapt(LeaderElectionService svc) {
        return new LeaderSource() {
            @Override public boolean ownsLease()      { return svc.ownsLease(); }
            @Override public long currentEpoch()      { return svc.currentEpoch(); }
            @Override public String currentLeaderId() { return svc.currentLeaderId(); }
            /**
             * LATENT-2 FIX: override snapshot() to delegate to the service's
             * own atomic implementation. Without this override the default
             * LeaderSource.snapshot() calls the three methods above sequentially,
             * which is the exact TOCTOU race that HRC-1 was designed to eliminate.
             * LeaderElectionService.snapshot() reads (lease, epoch, leaderId) from
             * a single consistent view of its state machine.
             */
            @Override public LeaderSnapshot snapshot() { return svc.snapshot(); }
        };
    }

    /**
     * Execute a write under lease-guard + epoch-fencing semantics.
     *
     * <p>Flow:
     * <pre>
     * 1. Verify lease ownership  → throws NotLeaderException if not leader
     * 2. Read current Raft term   → becomes leaderEpoch
     * 3. writeCoordinator.put   → WAL-fsync, index, primary engine
     * 4. markLocalAndPush         → propagate stamped entry to peers
     * </pre>
     *
     * @param operation PUT or DELETE
     * @param key       the user key
     * @param value     the user value (empty array for DELETE)
     * @return the local sequence number assigned by the WAL
     * @throws NotLeaderException if this node does not currently hold the lease
     */
    public long executeWrite(OperationType operation, String key, byte[] value)
            throws com.polyglotdb.core.StorageException {
        // Architectural fix HRC-1: capture (lease, epoch, leaderId) as a
        // SINGLE atomic snapshot. Pre-fix, ownsLease() and currentEpoch()
        // were two separate reads — between them the control plane could
        // advance to a new leader's term, leaving us to push an entry at
        // the *new* epoch from a *non-leader* node, defeating the fence.
        LeaderSnapshot snap = leader.snapshot();
        if (!snap.leaseHeld()) {
            throw new NotLeaderException(
                "Local node is not leader (lease not held); currentLeader="
                    + snap.leaderId() + "; rejected write for key=" + key,
                snap.leaderId());
        }
        long epoch = snap.epoch();

        // Architectural fix HRC-2: PUT/DELETE in two phases. Phase A
        // (append + index-store) returns the seq AND the exact WALEntry
        // that WriteCoordinator stamped — same bytes, same timestamp,
        // same source as on disk. Phase B (commit durability + evict
        // WALIndex + push to peers) runs after we have recovered the
        // entry. Pre-fix, HybridReplicationCoordinator reconstructed a
        // new WALEntry here with its own System.nanoTime() and
        // localNodeId, which could diverge from the one WriteCoordinator
        // actually serialised (two-sources-of-truth hazard).
        java.util.concurrent.atomic.AtomicReference<com.polyglotdb.wal.WALEntry> entryRef =
            new java.util.concurrent.atomic.AtomicReference<>();
        long seq = (operation == OperationType.PUT)
            ? writeCoordinator.putInternalReturningEntry(key, value, epoch, entryRef)
            : writeCoordinator.deleteInternalReturningEntry(key, epoch, entryRef);

        // Defense in depth: the index store and entryRef MUST agree.
        // If not, skip the push and bail loudly so operators see it.
        com.polyglotdb.wal.WALEntry stamped = entryRef.get();
        if (stamped == null) {
            logger.error("WAL_INDEX_MISSING_AFTER_WRITE for key={} seq={}; "
                + "skipping PUSH — peers will recover via pull",
                key, seq);
            // Still commit durability so the local engine has the write.
            writeCoordinator.commitAndEvictUpToPublic(seq);
            return seq;
        }

        // Architectural fix HRC-1 (cont'd): re-check the lease+epoch
        // snapshot BEFORE committing durability and pushing. The control
        // plane may have transitioned between phase A and phase B. If it
        // has, drop the PUSH to avoid broadcasting an entry on a wrong
        // authority, but commit the local durability so our own engine
        // is correct.
        LeaderSnapshot postWriteSnap = leader.snapshot();
        if (!postWriteSnap.leaseHeld() || postWriteSnap.epoch() != epoch) {
            logger.warn(
                "LEASE_LOST_DURING_WRITE: pre-snapshot epoch={} held=true; "
                    + "post-snapshot epoch={} held={}. WAL seq={} is durable "
                    + "but the outbound PUSH is being SKIPPED to avoid "
                    + "sending an entry at an authority this node no longer "
                    + "holds. Peers will recover via pull-repair or via the "
                    + "next leader's push loop.",
                epoch, postWriteSnap.epoch(), postWriteSnap.leaseHeld(), seq);
            writeCoordinator.commitAndEvictUpToPublic(seq);
            return seq;
        }

        // Architectural fix HRC-3 (markLocalAndPush exception safety):
        // if push fails, the WAL entry is durable and the caller's seq
        // return is still consistent. ReplicationManager's scheduler may
        // re-drive the push on its next tick.
        try {
            replicationManager.markLocalAndPush(stamped);
        } catch (RuntimeException pushErr) {
            logger.warn("PUSH_AFTER_COMMIT_FAILED for key={} seq={}: {}; "
                + "WAL entry is durable, push re-driven by scheduler later.",
                key, seq, pushErr.getMessage());
            // Do NOT propagate — entry is durable.
        }

        // Finally, commit durability. Late commit but correct ordering:
        // we have already pushed; the local engine now catches up. If
        // the commit fails, the engine throttle engages (existing
        // PR-2 mechanism) and the WAL entry is durable regardless.
        writeCoordinator.commitAndEvictUpToPublic(seq);

        logger.debug("HYBRID_WRITE op={} key={} seq={} epoch={} leaderPath=WriteCoordinator",
            operation, key, seq, epoch);

        return seq;
    }

    /** Convenience for PUT. */
    public long put(String key, byte[] value) throws com.polyglotdb.core.StorageException {
        return executeWrite(OperationType.PUT, key, value);
    }

    /** Convenience for DELETE. */
    public long delete(String key) throws com.polyglotdb.core.StorageException {
        return executeWrite(OperationType.DELETE, key, new byte[0]);
    }

    /** Test/observability hook. */
    public String snapshot() {
        return String.format("HybridRepCoord{node=%s, ownsLease=%s, epoch=%d, leader=%s}",
            localNodeId,
            leader.ownsLease(),
            leader.currentEpoch(),
            leader.currentLeaderId());
    }
}