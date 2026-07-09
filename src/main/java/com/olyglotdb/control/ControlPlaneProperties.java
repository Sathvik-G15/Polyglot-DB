package com.polyglotdb.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Timing and sizing constants for the control-plane Raft group.
 *
 * <p>All values are configurable via setters, which validate invariants
 * at set-time. Unsafe combinations are rejected immediately rather than
 * deferred to runtime.
 *
 * <p>Default values (all production-safe):
 * <ul>
 *   <li>{@link #ELECTION_TIMEOUT_MIN_MS} = 1500</li>
 *   <li>{@link #ELECTION_TIMEOUT_MAX_MS} = 3000</li>
 *   <li>{@link #LEASE_TIMEOUT_MS}         = 750</li>
 *   <li>{@link #HEARTBEAT_INTERVAL_MS}   = 250</li>
 *   <li>{@link #SNAPSHOT_TRIGGER_ENTRY_COUNT} = 100_000</li>
 * </ul>
 *
 * <p><b>Critical invariant:</b> {@code leaseTimeout < electionTimeoutMin}.
 * This ensures the lease expires before a new leader could be elected,
 * guaranteeing no two nodes hold a valid lease simultaneously.
 */
public class ControlPlaneProperties {

    private static final Logger logger =
            LoggerFactory.getLogger(ControlPlaneProperties.class);

    public static final long ELECTION_TIMEOUT_MIN_MS      = 1_500;
    public static final long ELECTION_TIMEOUT_MAX_MS      = 3_000;
    public static final long LEASE_TIMEOUT_MS             = 750;
    public static final long HEARTBEAT_INTERVAL_MS         = 250;
    public static final long SNAPSHOT_TRIGGER_ENTRY_COUNT  = 100_000;

    private long electionTimeoutMin  = ELECTION_TIMEOUT_MIN_MS;
    private long electionTimeoutMax  = ELECTION_TIMEOUT_MAX_MS;
    private long leaseTimeout        = LEASE_TIMEOUT_MS;
    private long heartbeatInterval   = HEARTBEAT_INTERVAL_MS;
    private long snapshotTriggerCount = SNAPSHOT_TRIGGER_ENTRY_COUNT;

    public long getElectionTimeoutMin() { return electionTimeoutMin; }
    public long getElectionTimeoutMax() { return electionTimeoutMax; }
    public long getLeaseTimeout()        { return leaseTimeout; }
    public long getHeartbeatInterval()   { return heartbeatInterval; }
    public long getSnapshotTriggerCount(){ return snapshotTriggerCount; }

    public void setElectionTimeoutMin(long ms) {
        if (ms <= 0) throw new IllegalArgumentException("electionTimeoutMin must be > 0, got: " + ms);
        if (ms >= electionTimeoutMax) {
            throw new IllegalArgumentException(
                "electionTimeoutMin (" + ms + ") must be < electionTimeoutMax (" + electionTimeoutMax + ")");
        }
        this.electionTimeoutMin = ms;
        validateLeaseBelowElectionMin();
    }

    public void setElectionTimeoutMax(long ms) {
        if (ms <= 0) throw new IllegalArgumentException("electionTimeoutMax must be > 0, got: " + ms);
        if (ms <= electionTimeoutMin) {
            throw new IllegalArgumentException(
                "electionTimeoutMax (" + ms + ") must be > electionTimeoutMin (" + electionTimeoutMin + ")");
        }
        this.electionTimeoutMax = ms;
        validateLeaseBelowElectionMin();
    }

    public void setLeaseTimeout(long ms) {
        if (ms <= 0) throw new IllegalArgumentException("leaseTimeout must be > 0, got: " + ms);
        this.leaseTimeout = ms;
        validateLeaseBelowElectionMin();
    }

    public void setHeartbeatInterval(long ms) {
        if (ms <= 0) throw new IllegalArgumentException("heartbeatInterval must be > 0, got: " + ms);
        this.heartbeatInterval = ms;
    }

    public void setSnapshotTriggerCount(long count) {
        if (count <= 0) throw new IllegalArgumentException("snapshotTriggerCount must be > 0, got: " + count);
        this.snapshotTriggerCount = count;
    }

    private void validateLeaseBelowElectionMin() {
        if (leaseTimeout >= electionTimeoutMin) {
            throw new IllegalStateException(
                "leaseTimeout (" + leaseTimeout + ") must be < electionTimeoutMin (" + electionTimeoutMin
                + "). Increase electionTimeoutMin or decrease leaseTimeout.");
        }
    }

    public static ControlPlaneProperties defaults() {
        return new ControlPlaneProperties();
    }

    @Override
    public String toString() {
        return "ControlPlaneProperties{leaseTimeout=" + leaseTimeout
            + "ms, heartbeat=" + heartbeatInterval
            + "ms, electionTimeout=[" + electionTimeoutMin + "," + electionTimeoutMax + "]ms}";
    }
}