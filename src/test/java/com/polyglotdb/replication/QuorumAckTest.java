package com.polyglotdb.replication;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import com.polyglotdb.network.BinaryMessage;
import com.polyglotdb.wal.WALEntry;

/**
 * Unit tests for {@link ReplicationManager#awaitQuorum} and the
 * QUORUM_REPLICATED ack-tracking plumbing in
 * {@link ReplicationManagerImpl}.
 *
 * <p>Phase-5 work product. These tests drive the wait/ack state machine
 * directly via {@link ReplicationManager#onAck} so we don't need a live
 * cluster harness to validate the core logic.
 */
class QuorumAckTest {

    /** Wait for {@code M} peer ACKs covering the given seq — should succeed. */
    @Test
    void awaitQuorum_succeeds_when_peers_ack() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long seq = 42L;
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong result = new AtomicLong(-1L);
            Thread waiter = new Thread(() -> {
                boolean ok = mgr.awaitQuorum(seq, 2, 1_000L);
                result.set(ok ? 1L : 0L);
                done.countDown();
            }, "await-quorum-test-waiter");
            waiter.setDaemon(true);
            waiter.start();

            // Give waiter time to register.
            Thread.sleep(50);

            // nodeB acks first — should NOT wake (need M=2).
            mgr.onAck("nodeB", seq);
            assertFalse(done.await(50, TimeUnit.MILLISECONDS),
                "Quorum should not be reached with only 1 peer ACK");

            // nodeC acks — should wake the waiter.
            mgr.onAck("nodeC", seq);
            assertTrue(done.await(1_000L, TimeUnit.MILLISECONDS),
                "Quorum should be reached after 2 peer ACKs");
            assertTrue(result.get() == 1L, "Quorum should report success");

            waiter.join(2_000L);
        } finally {
            mgr.stop();
        }
    }

    /** Coalesce: peer ACK covering seq>=X wakes waiters on seq=X. */
    @Test
    void awaitQuorum_wakes_when_peer_ack_exceeds_target_seq() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong result = new AtomicLong(-1L);
            Thread waiter = new Thread(() -> {
                // Wait for M=1 ack covering seq=100.
                boolean ok = mgr.awaitQuorum(100L, 1, 1_000L);
                result.set(ok ? 1L : 0L);
                done.countDown();
            }, "await-quorum-coalesce-waiter");
            waiter.setDaemon(true);
            waiter.start();

            Thread.sleep(50);

            // nodeB acks seq=150 (covers seq=100).
            mgr.onAck("nodeB", 150L);
            assertTrue(done.await(1_000L, TimeUnit.MILLISECONDS),
                "Quorum should be reached when peer ack exceeds target seq");
            assertTrue(result.get() == 1L, "Coalesced ack should report success");

            waiter.join(2_000L);
        } finally {
            mgr.stop();
        }
    }

    /** Timeout path: no peer ACK arrives within timeoutMs → false. */
    @Test
    void awaitQuorum_times_out_when_no_peers_ack() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long t0 = System.nanoTime();
            boolean ok = mgr.awaitQuorum(1L, 1, 50L);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            assertFalse(ok, "Should time out without peer ACK");
            assertTrue(elapsedMs >= 40L,
                "Should wait at least the timeout before returning; got " + elapsedMs + "ms");
        } finally {
            mgr.stop();
        }
    }

    /** timeoutMs == 0 → immediate check, no park. */
    @Test
    void awaitQuorum_returns_immediately_when_timeout_is_zero() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            // No prior ACK for seq=99.
            long t0 = System.nanoTime();
            boolean ok = mgr.awaitQuorum(99L, 1, 0L);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            assertFalse(ok, "Should report false when no ACK and zero timeout");
            assertTrue(elapsedMs < 50L,
                "Should return near-immediately when timeoutMs==0; got " + elapsedMs + "ms");
        } finally {
            mgr.stop();
        }
    }

    /** Distinct peers count, not duplicates. */
    @Test
    void awaitQuorum_requires_distinct_peers() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long seq = 7L;
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong result = new AtomicLong(-1L);
            Thread waiter = new Thread(() -> {
                boolean ok = mgr.awaitQuorum(seq, 2, 1_000L);
                result.set(ok ? 1L : 0L);
                done.countDown();
            }, "await-quorum-distinct-peers-waiter");
            waiter.setDaemon(true);
            waiter.start();

            Thread.sleep(50);

            // nodeB acks twice (should only count as 1 distinct peer).
            mgr.onAck("nodeB", seq);
            mgr.onAck("nodeB", seq);
            assertFalse(done.await(50, TimeUnit.MILLISECONDS),
                "Duplicate peer acks should not satisfy M=2 quorum");

            // Different peer nodeC acks.
            mgr.onAck("nodeC", seq);
            assertTrue(done.await(1_000L, TimeUnit.MILLISECONDS),
                "Distinct peer nodeC should satisfy M=2 quorum");
            assertTrue(result.get() == 1L, "Distinct peers should report success");

            waiter.join(2_000L);
        } finally {
            mgr.stop();
        }
    }

    /**
     * Build a minimally-wired {@link ReplicationManagerImpl} suitable for
     * driving the await/ack state machine in unit tests. The constructor
     * needs a real {@link ReplicationConfig} but we can pass nulls for the
     * collaborators it doesn't use.
     */
    private static ReplicationManagerImpl newStubManager() throws Exception {
        java.util.Properties props = new java.util.Properties();
        props.setProperty("node.id", "nodeA");
        props.setProperty("node.http.port", "18080");
        props.setProperty("node.data.dir", java.nio.file.Files.createTempDirectory("quorum-test").toString());
        props.setProperty("cluster.nodes", "nodeA,nodeB,nodeC");
        props.setProperty("nodeA.url", "http://127.0.0.1:18080");
        props.setProperty("nodeB.url", "http://127.0.0.1:18081");
        props.setProperty("nodeC.url", "http://127.0.0.1:18082");
        ReplicationConfig cfg = ReplicationConfig.load(props);

        ReplicationManagerImpl mgr = new ReplicationManagerImpl(
            cfg,
            /* wal */ null,
            /* engine */ null,
            cfg.localNodeId(),
            /* executor */ java.util.concurrent.Executors.newSingleThreadExecutor(),
            /* watermark */ null) {
            @Override
            public void markLocalAndPush(WALEntry entry) { /* no-op */ }
        };
        // Populate peerStates directly via reflection. We deliberately
        // avoid mgr.start() because the production start() spins up a
        // push worker pool that immediately NPEs on the null wal/engine.
        try {
            java.lang.reflect.Field f = ReplicationManagerImpl.class
                .getDeclaredField("peerStates");
            f.setAccessible(true);
            @SuppressWarnings("unchecked")
            java.util.Map<String, ReplicationPeerState> peerStates =
                (java.util.Map<String, ReplicationPeerState>) f.get(mgr);
            for (String peerId : cfg.peers().keySet()) {
                peerStates.put(peerId, new ReplicationPeerState(peerId));
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to seed peerStates", e);
        }
        return mgr;
    }

    // Sanity check that BinaryMessage.encodeAck doesn't blow up — we
    // don't actually use it here but the onAck path internally relies
    // on the ack frame format being valid.
    @Test
    void binaryMessage_ack_roundtrip() {
        byte[] frame = BinaryMessage.encodeAck("nodeB", 123L);
        BinaryMessage.Ack msg = BinaryMessage.decodeAck(frame);
        assertTrue("nodeB".equals(msg.sourceNodeId()));
        assertTrue(msg.highestSeq() == 123L);
    }

    /** Multiple waiters on the same seq coalesce onto a single {@link QuorumWaiter}. */
    @Test
    void awaitQuorum_coalesces_concurrent_waiters_on_same_seq() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long seq = 99L;
            int numWaiters = 4;
            int requiredM = 2;
            CountDownLatch ready = new CountDownLatch(numWaiters);
            CountDownLatch done = new CountDownLatch(numWaiters);
            AtomicLong woke = new AtomicLong(0L);
            Thread[] ts = new Thread[numWaiters];
            for (int i = 0; i < numWaiters; i++) {
                ts[i] = new Thread(() -> {
                    ready.countDown();
                    try {
                        // Block until the ready barrier releases this thread.
                        ready.await(2_000L, TimeUnit.MILLISECONDS);
                        boolean ok = mgr.awaitQuorum(seq, requiredM, 1_500L);
                        if (ok) woke.incrementAndGet();
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                }, "await-quorum-coalesce-" + System.nanoTime() + "-" + i);
                ts[i].setDaemon(true);
                ts[i].start();
            }
            try {
                // Wait until all waiter threads have entered awaitQuorum.
                ready.await(2_000L, TimeUnit.MILLISECONDS);
                Thread.sleep(80L);
                // Two peer acks should satisfy both waiters because the
                // count of distinct peers is shared via the same waiter
                // instance.
                mgr.onAck("nodeB", seq);
                mgr.onAck("nodeC", seq);
                assertTrue(done.await(2_000L, TimeUnit.MILLISECONDS),
                    "All coalesced waiters should wake on quorum");
                assertTrue(woke.get() == numWaiters,
                    "All " + numWaiters + " coalesced waiters should report success; got " + woke.get());
                for (Thread t : ts) t.join(2_000L);
            } finally {
                for (Thread t : ts) t.interrupt();
            }
        } finally {
            mgr.stop();
        }
    }

    /** {@code minAckCount <= 0} means "any peer ack suffices"; should
     *  succeed immediately without parking. */
    @Test
    void awaitQuorum_returns_true_for_zero_min_ack_count() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long t0 = System.nanoTime();
            boolean ok = mgr.awaitQuorum(7L, 0, 1_000L);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            assertTrue(ok, "Zero minAckCount should return true immediately");
            assertTrue(elapsedMs < 50L,
                "Zero minAckCount should not park; elapsed=" + elapsedMs + "ms");
        } finally {
            mgr.stop();
        }
    }

    /** {@code minAckCount < 0} (invalid) — defensive: should NOT park forever
     *  and should return true (the path that says "any ack counts"). */
    @Test
    void awaitQuorum_returns_immediately_for_negative_min_ack_count() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long t0 = System.nanoTime();
            boolean ok = mgr.awaitQuorum(11L, -3, 1_000L);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            assertTrue(ok, "Negative minAckCount should be treated as 'no quorum required'");
            assertTrue(elapsedMs < 50L,
                "Negative minAckCount should short-circuit; elapsed=" + elapsedMs + "ms");
        } finally {
            mgr.stop();
        }
    }

    /** {@link ReplicationManager#onAck} for an unknown peer is a no-op
     *  (no registered waiter, no peerState); should not throw. */
    @Test
    void onAck_for_unknown_peer_does_not_throw() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            // No registered waiter, no peer state for "stranger".
            mgr.onAck("stranger", 1L);
            mgr.onAck("stranger", 5L);
            // After unknown peer ack, a real wait should still fail (timeout)
            // because "stranger" did not count as a real peer.
            boolean ok = mgr.awaitQuorum(50L, 1, 50L);
            assertFalse(ok,
                "Unknown peer ack must not satisfy a quorum");
        } finally {
            mgr.stop();
        }
    }

    /** Higher-seq ack covers lower-seq waiter (coalesce across waiters). */
    @Test
    void awaitQuorum_higher_seq_ack_wakes_lower_seq_waiter() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            // Waiter on seq=10, then a peer acks seq=200 — waiter should wake.
            long t0 = System.nanoTime();
            boolean ok = mgr.awaitQuorum(10L, 1, 1_000L);
            long elapsedBeforeAck = (System.nanoTime() - t0) / 1_000_000;
            assertFalse(ok, "Should time out without any peer ack");
            assertTrue(elapsedBeforeAck >= 40L,
                "Should have parked for ~timeout; got " + elapsedBeforeAck + "ms");

            // Now register a waiter, deliver a higher-seq ack.
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong result = new AtomicLong(-1L);
            Thread waiter = new Thread(() -> {
                boolean w = mgr.awaitQuorum(10L, 1, 1_000L);
                result.set(w ? 1L : 0L);
                done.countDown();
            }, "await-quorum-higher-seq-coalesce-waiter");
            waiter.setDaemon(true);
            waiter.start();
            Thread.sleep(60L);
            // Peer acks a seq above the waiter seq — should wake waiter.
            mgr.onAck("nodeB", 200L);
            assertTrue(done.await(1_000L, TimeUnit.MILLISECONDS),
                "Higher-seq ack should wake the lower-seq waiter");
            assertTrue(result.get() == 1L,
                "Coalesced ack should report success; got " + result.get());
            waiter.join(2_000L);
        } finally {
            mgr.stop();
        }
    }

    /** Multiple distinct waiters across DIFFERENT seqs wake on the
     *  same peer ack. */
    @Test
    void awaitQuorum_single_ack_wakes_waiters_across_seqs() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long base = 500L;
            int numWaiters = 3;
            CountDownLatch done = new CountDownLatch(numWaiters);
            AtomicLong woke = new AtomicLong(0L);
            Thread[] ts = new Thread[numWaiters];
            for (int i = 0; i < numWaiters; i++) {
                long waiterSeq = base + i;
                ts[i] = new Thread(() -> {
                    boolean ok = mgr.awaitQuorum(waiterSeq, 1, 2_000L);
                    if (ok) woke.incrementAndGet();
                    done.countDown();
                }, "await-quorum-multi-seq-" + i);
                ts[i].setDaemon(true);
                ts[i].start();
            }
            Thread.sleep(80L);
            // One peer ack above the highest waiter seq (base + numWaiters - 1)
            // should wake every waiter.
            mgr.onAck("nodeB", base + numWaiters);
            assertTrue(done.await(2_000L, TimeUnit.MILLISECONDS),
                "Single high-seq ack should wake all waiters");
            assertTrue(woke.get() == numWaiters,
                "All waiters should report success; got " + woke.get() + "/" + numWaiters);
            for (Thread t : ts) t.join(2_000L);
        } finally {
            mgr.stop();
        }
    }

    /** {@link ReplicationManager#onAck} for a known peer with seq=0 (no
     *  progress yet) is a no-op against any seq>=1 waiter. */
    @Test
    void onAck_with_zero_seq_does_not_satisfy_seq_one_waiter() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            CountDownLatch done = new CountDownLatch(1);
            AtomicLong result = new AtomicLong(-1L);
            Thread waiter = new Thread(() -> {
                // Wait for M=1 ack covering seq=1.
                boolean ok = mgr.awaitQuorum(1L, 1, 200L);
                result.set(ok ? 1L : 0L);
                done.countDown();
            }, "await-quorum-zero-seq-waiter");
            waiter.setDaemon(true);
            waiter.start();
            Thread.sleep(50L);
            // Peer ack seq=0 must not satisfy a seq>=1 waiter.
            mgr.onAck("nodeB", 0L);
            assertFalse(done.await(80, TimeUnit.MILLISECONDS),
                "Zero-seq ack should not satisfy a seq=1 waiter");
            // Real ack for seq>=1 wakes the waiter.
            mgr.onAck("nodeC", 1L);
            assertTrue(done.await(1_000L, TimeUnit.MILLISECONDS),
                "Real seq=1 ack should wake the waiter");
            assertTrue(result.get() == 1L, "Quorum should report success");
            waiter.join(2_000L);
        } finally {
            mgr.stop();
        }
    }

    /** Pre-existing acks do NOT carry over to a fresh waiter (per-seq
     *  waiter registry is built on {@code fireQuorumWaiters}, not on
     *  per-peer state). This is the documented behavior — the
     *  sequence-number ack tracker is fundamentally
     *  <em>waiter-driven</em>. Assert the contract so a future
     *  "fast-path" change is deliberate. */
    @Test
    void awaitQuorum_does_not_replay_pre_existing_acks() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            // Pre-seed an ack for nodeB before any waiter.
            mgr.onAck("nodeB", 42L);
            // Now register a waiter that requires M=1 ack for seq=42.
            // It must time out — the ack was consumed (had no waiter)
            // and is not replayed.
            long t0 = System.nanoTime();
            boolean ok = mgr.awaitQuorum(42L, 1, 150L);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            assertFalse(ok,
                "Pre-existing ack must NOT satisfy a fresh waiter "
              + "(waiter registry is built on fireQuorumWaiters, "
              + "not on per-peer state)");
            assertTrue(elapsedMs >= 100L,
                "Waiter should park until timeout; elapsed=" + elapsedMs + "ms");
        } finally {
            mgr.stop();
        }
    }

    /** After a waiter fires, a subsequent waiter for the same seq with
     *  M=1 must NOT be carried by the original ack — because the waiter
     *  cleans itself up via {@code quorumWaiters.remove(seq, w)} on
     *  exit. This guards the rare "waiter left the map, late ack
     *  re-creates the entry" scenario. */
    @Test
    void awaitQuorum_subsequent_waiter_does_not_reuse_removed_entry() throws Exception {
        ReplicationManagerImpl mgr = newStubManager();
        try {
            long seq = 200L;
            // First waiter: ack seq=200 arrives; wakes it.
            boolean firstOk = mgr.awaitQuorum(seq, 1, 1_000L);
            assertFalse(firstOk, "No ack yet — should time out");
            // First peer ack.
            CountDownLatch firstDone = new CountDownLatch(1);
            AtomicLong firstResult = new AtomicLong(-1L);
            Thread firstWaiter = new Thread(() -> {
                boolean ok = mgr.awaitQuorum(seq, 1, 1_000L);
                firstResult.set(ok ? 1L : 0L);
                firstDone.countDown();
            }, "first-waiter-subsequent-test");
            firstWaiter.setDaemon(true);
            firstWaiter.start();
            Thread.sleep(50L);
            mgr.onAck("nodeB", seq);
            assertTrue(firstDone.await(1_000L, TimeUnit.MILLISECONDS),
                "First waiter should wake on first ack");
            assertTrue(firstResult.get() == 1L, "First waiter should report success");
            firstWaiter.join(2_000L);

            // Second waiter for the same seq — should time out because
            // the ack was already consumed by the first waiter.
            boolean secondOk = mgr.awaitQuorum(seq, 1, 100L);
            assertFalse(secondOk,
                "Second waiter for the same seq must time out — "
              + "the consumed ack doesn't carry over");
        } finally {
            mgr.stop();
        }
    }
}
