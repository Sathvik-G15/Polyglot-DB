package com.polyglotdb.control;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ControlPlanePropertiesTest {

    @Test
    void defaultsAreProductionSafe() {
        ControlPlaneProperties p = ControlPlaneProperties.defaults();
        assertEquals(1_500, p.getElectionTimeoutMin());
        assertEquals(3_000, p.getElectionTimeoutMax());
        assertEquals(750, p.getLeaseTimeout());
        assertEquals(250, p.getHeartbeatInterval());
        assertEquals(100_000, p.getSnapshotTriggerCount());
    }

    @Test
    void leaseTimeoutMustBeBelowElectionTimeoutMin() {
        ControlPlaneProperties p = new ControlPlaneProperties();
        assertThrows(IllegalStateException.class,
            () -> p.setLeaseTimeout(1_500L)); // equal to electionTimeoutMin — not strictly less
    }

    @Test
    void electionTimeoutMinMustBeBelowMax() {
        ControlPlaneProperties p = new ControlPlaneProperties();
        assertThrows(IllegalArgumentException.class,
            () -> p.setElectionTimeoutMin(4_000));
        assertThrows(IllegalArgumentException.class,
            () -> p.setElectionTimeoutMax(1_000));
    }

    @Test
    void electionTimeoutMaxMustBeAboveMin() {
        ControlPlaneProperties p = new ControlPlaneProperties();
        p.setElectionTimeoutMin(1_200);
        assertEquals(1_200, p.getElectionTimeoutMin());
    }

    @Test
    void heartbeatIntervalPositive() {
        ControlPlaneProperties p = new ControlPlaneProperties();
        assertThrows(IllegalArgumentException.class,
            () -> p.setHeartbeatInterval(0));
        assertThrows(IllegalArgumentException.class,
            () -> p.setHeartbeatInterval(-100));
    }

    @Test
    void validOverrideIsAccepted() {
        ControlPlaneProperties p = new ControlPlaneProperties();
        p.setLeaseTimeout(500);
        p.setHeartbeatInterval(100);
        p.setElectionTimeoutMin(1_000);
        p.setElectionTimeoutMax(2_000);
        assertEquals(500, p.getLeaseTimeout());
        assertEquals(100, p.getHeartbeatInterval());
        assertEquals(1_000, p.getElectionTimeoutMin());
        assertEquals(2_000, p.getElectionTimeoutMax());
    }

    @Test
    void toStringDescribesState() {
        ControlPlaneProperties p = ControlPlaneProperties.defaults();
        String s = p.toString();
        assertTrue(s.contains("leaseTimeout=750"));
        assertTrue(s.contains("heartbeat=250"));
    }
}