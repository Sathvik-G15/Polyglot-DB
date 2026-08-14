package com.polyglotdb.replication.log;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase-3 audit regression tests for {@link StalePeerManager}.
 *
 * <p>Verifies:
 * <ul>
 *   <li>First notice for a peer triggers exactly one resync callback.</li>
 *   <li>Subsequent notices within the cooldown window do NOT re-trigger
 *       the callback (rate-limit per peer, 10 s).</li>
 *   <li>{@code getFloorSeq} returns the latest reported floor even when
 *       the callback is suppressed.</li>
 *   <li>{@code floorSeq} validation rejects negative, {@link Long#MAX_VALUE},
 *       and other malformed inputs.</li>
 *   <li>{@code peerId} validation rejects null/empty.</li>
 * </ul>
 */
class StalePeerManagerTest {

    @Test
    void firstNoticeTriggersResync() {
        AtomicInteger triggers = new AtomicInteger();
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> triggers.incrementAndGet());

        mgr.onStalePeerNotice("peerA", 100L);
        assertEquals(1, triggers.get(), "first notice must trigger");
        assertEquals(100L, mgr.getFloorSeq("peerA"));
    }

    @Test
    void secondNoticeWithinCooldownSuppressed() {
        AtomicInteger triggers = new AtomicInteger();
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> triggers.incrementAndGet());

        mgr.onStalePeerNotice("peerA", 100L);
        mgr.onStalePeerNotice("peerA", 200L); // within 10s cooldown
        mgr.onStalePeerNotice("peerA", 300L);
        assertEquals(1, triggers.get(), "duplicate notices within cooldown must not re-trigger");
        // BUT floorSeq is updated regardless.
        assertEquals(300L, mgr.getFloorSeq("peerA"));
    }

    @Test
    void differentPeersTriggerIndependently() {
        AtomicInteger triggers = new AtomicInteger();
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> triggers.incrementAndGet());

        mgr.onStalePeerNotice("peerA", 100L);
        mgr.onStalePeerNotice("peerB", 100L);
        assertEquals(2, triggers.get(), "different peers have independent cooldown clocks");
    }

    @Test
    void negativeFloorSeqRejected() {
        AtomicInteger triggers = new AtomicInteger();
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> triggers.incrementAndGet());

        assertThrows(IllegalArgumentException.class,
            () -> mgr.onStalePeerNotice("peerA", -1L));
        assertEquals(0, triggers.get());
    }

    @Test
    void maxValueFloorSeqRejected() {
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> {});
        assertThrows(IllegalArgumentException.class,
            () -> mgr.onStalePeerNotice("peerA", Long.MAX_VALUE));
    }

    @Test
    void nullOrEmptyPeerIdRejected() {
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> {});
        assertThrows(IllegalArgumentException.class, () -> mgr.onStalePeerNotice(null, 100L));
        assertThrows(IllegalArgumentException.class, () -> mgr.onStalePeerNotice("", 100L));
    }

    @Test
    void lastTriggerNanosForTestExposesCooldown() {
        StalePeerManager mgr = new StalePeerManager((peerId, floorSeq) -> {});
        assertEquals(0L, mgr.lastTriggerNanosForTest("peerA"));
        mgr.onStalePeerNotice("peerA", 100L);
        assertTrue(mgr.lastTriggerNanosForTest("peerA") > 0L);
    }
}
