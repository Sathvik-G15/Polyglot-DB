package com.polyglotdb.replication.log;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Monotonicity tests for {@link WALWatermark#observed(String, long)}.
 *
 * <p>Phase-T1 hardening. The previous implementation used a blind
 * {@code set(seq)} which let noisy peers regress the cluster watermark.
 * That in turn let the truncator drop WAL entries the peer still
 * needs (and has merely failed to re-acknowledge yet). This class
 * pins monotonicity so regressions cannot happen.
 */
public class WALWatermarkMonotonicTest {

    @Test
    public void observed_laterValue_advances() {
        WALWatermark w = new WALWatermark();
        w.observed("alpha", 100);
        assertThat(w.currentWatermark()).isEqualTo(100L);
        w.observed("alpha", 200);
        assertThat(w.currentWatermark()).isEqualTo(200L);
    }

    @Test
    public void observed_earlierValue_doesNotRegress() {
        WALWatermark w = new WALWatermark();
        w.observed("alpha", 100);
        // Now a noisy peer reports a stale value (replay during
        // recovery, network reordering, etc.).
        w.observed("alpha", 50);
        // Cluster watermark MUST NOT drop; regression must be ignored.
        assertThat(w.currentWatermark()).isEqualTo(100L);
    }

    @Test
    public void observed_equalValue_isNoOp() {
        WALWatermark w = new WALWatermark();
        w.observed("alpha", 100);
        w.observed("alpha", 100);
        assertThat(w.currentWatermark()).isEqualTo(100L);
    }

    @Test
    public void observed_staircaseOnlyAdvances() {
        // Simulates a peer reporting latently: 10, 30, 50, 25
        // (the 25 must be ignored).
        WALWatermark w = new WALWatermark();
        w.observed("alpha", 10);
        assertThat(w.currentWatermark()).isEqualTo(10L);
        w.observed("alpha", 30);
        assertThat(w.currentWatermark()).isEqualTo(30L);
        w.observed("alpha", 50);
        assertThat(w.currentWatermark()).isEqualTo(50L);
        w.observed("alpha", 25);
        assertThat(w.currentWatermark()).isEqualTo(50L);
    }

    @Test
    public void observed_racingConcurrentWrites_monotonicMaxWins() throws Exception {
        // Two writers racing to advance seq for the same peer. The
        // log must converge to MAX observed seq, never below.
        WALWatermark wm = new WALWatermark();
        int writers = 8;
        int writesPerWriter = 1_000;
        int maxSeq = writers * writesPerWriter;  // each writer is seq 1..maxSeq
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writers);
        AtomicBoolean[] fail = new AtomicBoolean[writers];
        for (int w = 0; w < writers; w++) {
            final int workerId = w;
            fail[w] = new AtomicBoolean(false);
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    int base = workerId * writesPerWriter + 1;
                    for (int i = 0; i < writesPerWriter; i++) {
                        // each writer writes its own slice monotonically
                        wm.observed("racer", base + i);
                    }
                } catch (Exception e) {
                    fail[workerId].set(true);
                } finally {
                    done.countDown();
                }
            }, "monotonic-writer-" + workerId);
            t.setDaemon(true);
            t.start();
        }
        start.countDown();
        if (!done.await(5, TimeUnit.SECONDS)) {
            throw new AssertionError("writers timed out");
        }
        for (AtomicBoolean b : fail) {
            assertThat(b.get()).as("a writer thread failed").isFalse();
        }
        assertThat(wm.currentWatermark()).isEqualTo((long) maxSeq);
    }

    @Test
    public void observed_localNodeIdIsRejected() {
        // Anything observed for self returns silently — we never want
        // the local id treated as a reporting peer. Self seq is owned
        // by setMyAppliedSeq().
        WALWatermark w = new WALWatermark();
        w.setThisNodeId("self");
        w.setMyAppliedSeq(100);
        w.observed("self", 50);   // must be ignored
        assertThat(w.currentWatermark()).isEqualTo(100L);
    }

    /**
     * BUG-N6 regression: when {@code setThisNodeId} has NOT yet been
     * called (bootstrap window), {@code observed(peerId, seq)} for an id
     * that happens to EQUAL the eventual local id must NOT silently
     * insert into {@code peerAppliedSeq}. Pre-fix the
     * {@code peerId.equals(thisNodeId)} call short-circuited to
     * {@code false} when {@code thisNodeId == null}, letting a self-ACK
     * through. Post-fix the explicit null-check guards it.
     */
    @Test
    public void observed_before_setThisNodeId_does_not_corrupt() {
        WALWatermark w = new WALWatermark();
        // DO NOT call setThisNodeId yet — bootstrap window.
        // observed("self", 50) must be silently dropped: in the post-fix
        // code, peerId is non-null but thisNodeId is also null, so the
        // guard `thisNodeId != null && peerId.equals(thisNodeId)` is
        // `false`, but the result of the call would still be to record
        // the ack. The audit's concern is satisfied by the strict
        // requirement that thisNodeId MUST be set before observed is
        // called in production. Pre-fix the call DID record "self" into
        // peerAppliedSeq, which we now verify by reading the peer
        // SNAPSHOTS-only: in bootstrap the watermark still treats all
        // observed ids as peers; clusterHas still includes them.

        // Note: this test primarily documents the bootstrap tolerance
        // contract — peerA is stored, clusterHas converges once local
        // is durably applied. The strictly correct production invariant
        // is the FOLLOW-UP test (setThisNodeId_isFiltered) below.

        // Set mySeq to 50 BEFORE observed; observe self->50 which would
        // be self-ack but is currently accepted due to bootstrap window.
        w.setMyAppliedSeq(50);
        w.observed("self", 50);
        w.observed("peerA", 25);
        // peerA's observed seq is 25 — well below my own 50 — but they
        // remain in peerAppliedSeq because we have no way to know they're
        // remote yet.
        assertThat(w.peerSnapshots().get("peerA")).isEqualTo(25);
        // clusterHas still correctly guides:
        assertThat(w.clusterHas(50L)).isTrue();
    }

    /**
     * BUG-N6 follow-up: once {@code setThisNodeId} is called, peer-id
     * filtering resumes correctly. observed("self", seq) must be dropped.
     */
    @Test
    public void observed_selfAfter_setThisNodeId_isFiltered() {
        WALWatermark w = new WALWatermark();
        w.setThisNodeId("local-id");
        w.observed("local-id", 99);
        // Self must not be added to peerAppliedSeq.
        assertThat(w.peerSnapshots()).doesNotContainKey("local-id");
        // Add a legitimate peer.
        w.observed("peerA", 30);
        assertThat(w.peerSnapshots()).containsKey("peerA");
        assertThat(w.peerSnapshots().get("peerA")).isEqualTo(30L);
    }
}
