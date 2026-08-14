package com.polyglotdb.coordinator;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression test for BUG-N4: {@link SecondaryOverflowJournal#writeEntry}
 * never wrote the {@code srcBytes} content to disk.
 *
 * <p>When the overflow journal was drained after a simulated crash/restart,
 * {@code readEntry()} called {@code file.readFully(srcBytes)} and consumed
 * the next entry's bytes, corrupting {@code sourceNodeId} for every
 * deserialized overflow entry.
 *
 * <p>The fix: {@code file.write(srcBytes)} is now the final write in
 * {@code writeEntry()}, matching what {@code readEntry()} expects to read.
 */
class SecondaryOverflowJournalSrcTest {

    @TempDir
    Path tempDir;

    private SecondaryOverflowJournal journal;

    @BeforeEach
    void setUp() throws IOException {
        journal = new SecondaryOverflowJournal(tempDir);
    }

    @AfterEach
    void tearDown() throws IOException {
        journal.close();
    }

    /** After appending and draining in the same session, sourceNodeId is preserved. */
    @Test
    void sourceNodeId_preserved_during_drain() throws IOException {
        WALEntry entry = entry(1L, "k1", "node-leader-42");
        journal.append(entry);

        List<WALEntry> drained = drainAll();

        assertEquals(1, drained.size());
        assertEquals("node-leader-42", drained.get(0).sourceNodeId(),
            "sourceNodeId must survive write+read round-trip (BUG-N4)");
    }

    /**
     * BUG-N4 core scenario: reopen the journal (simulating a crash/restart)
     * and verify the sourceNodeId is still correct.
     */
    @Test
    void sourceNodeId_preserved_across_journal_reopen() throws IOException {
        WALEntry e1 = entry(1L, "alpha", "node-A");
        WALEntry e2 = entry(2L, "beta",  "node-B");
        journal.append(e1);
        journal.append(e2);
        journal.close();

        // Reopen — simulates restart
        try (SecondaryOverflowJournal reopened =
                 new SecondaryOverflowJournal(tempDir)) {

            List<WALEntry> drained = new ArrayList<>();
            reopened.drainAll(drained::addAll);

            assertEquals(2, drained.size(),
                "all entries must survive reopen");
            assertEquals("node-A", drained.get(0).sourceNodeId(),
                "first entry sourceNodeId corrupted (BUG-N4)");
            assertEquals("node-B", drained.get(1).sourceNodeId(),
                "second entry sourceNodeId corrupted (BUG-N4)");
            assertEquals(1L, drained.get(0).sequenceNumber());
            assertEquals(2L, drained.get(1).sequenceNumber());
            assertEquals("alpha", drained.get(0).key());
            assertEquals("beta",  drained.get(1).key());
        }
    }

    /** Multiple entries with distinct nodeIds all survive a reopen. */
    @Test
    void multiple_sources_all_preserved() throws IOException {
        String[] nodes = {"node-primary", "node-replica-1", "node-replica-2"};
        for (int i = 0; i < nodes.length; i++) {
            journal.append(entry(i + 1L, "key-" + i, nodes[i]));
        }
        journal.close();

        try (SecondaryOverflowJournal reopened =
                 new SecondaryOverflowJournal(tempDir)) {
            List<WALEntry> drained = new ArrayList<>();
            reopened.drainAll(drained::addAll);

            assertEquals(nodes.length, drained.size());
            for (int i = 0; i < nodes.length; i++) {
                assertEquals(nodes[i], drained.get(i).sourceNodeId(),
                    "sourceNodeId at index " + i + " is wrong");
            }
        }
    }

    /** After drainAll the journal count resets to zero. */
    @Test
    void drain_resets_count_to_zero() throws IOException {
        journal.append(entry(1L, "x", "node-x"));
        assertEquals(1, journal.entryCount());
        drainAll();
        assertEquals(0, journal.entryCount());
    }

    // ── helpers ───────────────────────────────────────────────────────────────

    private WALEntry entry(long seq, String key, String sourceNodeId) {
        return new WALEntry(seq, OperationType.PUT, key,
            ("val-" + key).getBytes(), System.nanoTime(), sourceNodeId, 1L);
    }

    private List<WALEntry> drainAll() throws IOException {
        List<WALEntry> result = new ArrayList<>();
        journal.drainAll(result::addAll);
        return result;
    }
}
