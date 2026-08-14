package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression tests for BUG-N1 and BUG-N2 in {@link WALIndex}.
 *
 * <p><b>BUG-N1</b>: {@code remove()} was doing an O(n) {@code removeIf} sweep
 * then unconditionally re-inserting the key back into {@code bySeq}. The resulting
 * phantom entry caused {@code evictUpToSequence} to skip eviction and left {@code
 * count} inconsistent.
 *
 * <p><b>BUG-N2</b>: {@code put()} called {@code count.incrementAndGet()} on both
 * true inserts AND overwrites. After N overwrites of the same key the count would
 * be N instead of 1.
 */
class WALIndexBugN1N2Test {

    private WALIndex index;

    @BeforeEach
    void setUp() {
        index = new WALIndex(1000);
    }

    // ── BUG-N1 tests ──────────────────────────────────────────────────────────

    /** After remove(), get() must return empty and size must drop by one. */
    @Test
    void n1_remove_then_get_returns_empty() {
        WALEntry e = entry(1L, "k");
        index.put("k", e);
        assertEquals(1L, index.size());

        index.remove("k");

        assertFalse(index.get("k").isPresent(), "get after remove must be empty");
        assertEquals(0L, index.size(), "count must be 0 after remove");
    }

    /**
     * BUG-N1 core scenario: remove() followed by evictUpToSequence().
     * The old code left a phantom (seq -> key) in bySeq; evict would see it,
     * check byKey (empty), and skip decrement leaving count wrong.
     */
    @Test
    void n1_remove_then_evict_leaves_no_phantom_and_correct_count() {
        index.put("alpha", entry(1L, "alpha"));
        index.put("beta",  entry(2L, "beta"));
        assertEquals(2L, index.size());

        index.remove("alpha");
        assertEquals(1L, index.size());

        index.evictUpToSequence(2L);

        assertFalse(index.get("alpha").isPresent());
        assertFalse(index.get("beta").isPresent());
        assertEquals(0L, index.size(),
            "count must be 0 after remove+evict; phantom entry would make it -1");
    }

    /** remove() on a key that doesn't exist must not change size. */
    @Test
    void n1_remove_nonexistent_no_effect() {
        index.put("exists", entry(1L, "exists"));
        index.remove("does-not-exist");
        assertEquals(1L, index.size());
    }

    /** Calling remove() twice on the same key must not double-decrement count. */
    @Test
    void n1_double_remove_is_idempotent() {
        index.put("k", entry(1L, "k"));
        index.remove("k");
        index.remove("k");
        assertEquals(0L, index.size(), "double remove must not make count negative");
    }

    // ── BUG-N2 tests ──────────────────────────────────────────────────────────

    /**
     * BUG-N2 core scenario: overwriting the same key multiple times must keep
     * count at exactly 1, not increment for every overwrite.
     */
    @Test
    void n2_multiple_overwrites_same_key_count_stays_one() {
        index.put("x", entry(1L, "x"));
        index.put("x", entry(2L, "x"));
        index.put("x", entry(3L, "x"));
        index.put("x", entry(4L, "x"));

        assertEquals(1L, index.size(),
            "count must be 1 regardless of overwrite count (BUG-N2)");

        Optional<WALEntry> live = index.get("x");
        assertTrue(live.isPresent());
        assertEquals(4L, live.get().sequenceNumber(), "latest seq must win");
    }

    /** Count stays correct across a mix of insert + overwrite + evict. */
    @Test
    void n2_insert_overwrite_evict_count_correct() {
        index.put("a", entry(1L, "a"));  // insert -> count=1
        index.put("b", entry(2L, "b"));  // insert -> count=2
        index.put("a", entry(3L, "a"));  // overwrite -> count still 2

        assertEquals(2L, index.size(), "one overwrite must not bump count");

        index.evictUpToSequence(2L);
        assertFalse(index.get("b").isPresent());
        assertTrue(index.get("a").isPresent());
        assertEquals(1L, index.size(), "count must be 1 after evicting b");
    }

    // ── helper ────────────────────────────────────────────────────────────────

    private static WALEntry entry(long seq, String key) {
        return new WALEntry(seq, OperationType.PUT, key,
            ("v-" + seq).getBytes(), System.nanoTime());
    }
}
