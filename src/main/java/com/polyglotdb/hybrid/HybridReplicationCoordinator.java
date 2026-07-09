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
        if (!leader.ownsLease()) {
            String leaderId = leader.currentLeaderId();
            throw new NotLeaderException(
                "Local node is not leader (lease not held); currentLeader="
                    + leaderId + "; rejected write for key=" + key,
                leaderId);
        }

        long epoch = leader.currentEpoch();

        long seq = (operation == OperationType.PUT)
            ? writeCoordinator.put(key, value, epoch)
            : writeCoordinator.delete(key, epoch);

        WALEntry stamped = (operation == OperationType.PUT)
            ? new WALEntry(seq, operation, key, value,
                System.nanoTime(), localNodeId, epoch)
            : new WALEntry(seq, operation, key, new byte[0],
                System.nanoTime(), localNodeId, epoch);

        replicationManager.markLocalAndPush(stamped);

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