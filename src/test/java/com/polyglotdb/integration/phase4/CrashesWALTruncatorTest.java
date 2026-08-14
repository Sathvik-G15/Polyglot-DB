package com.polyglotdb.integration.phase4;

import com.polyglotdb.KVStore;
import com.polyglotdb.replication.log.WALTruncator;
import com.polyglotdb.replication.log.WALWatermark;
import com.polyglotdb.testutil.FaultHook;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Phase-4 / invariant I10 — WAL truncation atomicity.
 *
 * <p>The truncator rewrites the WAL to a temp file, fsyncs it, then
 * performs an atomic rename. Three dangerous windows are observable:
 *
 * <ol>
 *   <li>{@link FaultHook.Window#WAL_TRUNCATOR_BEFORE_FSYNC} — a crash
 *       leaves a half-written tmp file which the OS reclaims.</li>
 *   <li>{@link FaultHook.Window#WAL_TRUNCATOR_BEFORE_RENAME} — a crash
 *       leaves a fully-durable tmp file plus the (untouched) original
 *       wal.log. On restart, recovery reads wal.log verbatim and
 *       ignores the orphan tmp.</li>
 *   <li>{@link FaultHook.Window#WAL_TRUNCATOR_BEFORE_LAST_TRUNCATED_BUMP}
 *       — a crash between rename and the in-memory floor bump; the
 *       renamed wal.log is the source of truth, the next attempt
 *       re-runs with the same input and idempotently renames again.</li>
 * </ol>
 */
class CrashesWALTruncatorTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
        // Populate enough entries that the truncator has work to do.
        for (int i = 0; i < 32; i++) {
            store.put("k" + i, ("v" + i).getBytes());
        }
    }

    @AfterEach
    void tearDown() {
        if (store != null) {
            try { store.close(); } catch (Exception ignored) {}
        }
        FaultHook.reset();
    }

    @Test
    void crashBeforeFsync_leavesValidWAL() throws Exception {
        assumeTrue(faultHookEnabled(),
            "FaultHook requires -Dtest.mode=true (Phase-4 crash-window hatch)");
        FaultHook.install(FaultHook.Window.WAL_TRUNCATOR_BEFORE_FSYNC, FaultHook.Action.CRASH);

        WALTruncator trunc = newTruncator();
        assertThrows(FaultHook.CrashException.class, trunc::performTruncation);

        var entries = store.getWal().readFrom(0);
        assertFalse(entries.isEmpty(), "no entries recovered");
        for (int i = 1; i < entries.size(); i++) {
            assertTrue(entries.get(i).sequenceNumber() > entries.get(i - 1).sequenceNumber(),
                "monotonicity violated");
        }
    }

    @Test
    void crashBeforeRename_leavesValidWAL() throws Exception {
        assumeTrue(faultHookEnabled());
        FaultHook.install(FaultHook.Window.WAL_TRUNCATOR_BEFORE_RENAME, FaultHook.Action.CRASH);

        WALTruncator trunc = newTruncator();
        assertThrows(FaultHook.CrashException.class, trunc::performTruncation);

        var entries = store.getWal().readFrom(0);
        assertFalse(entries.isEmpty());
    }

    @Test
    void crashBeforeLastTruncatedBump_isRecoverable() throws Exception {
        assumeTrue(faultHookEnabled());
        FaultHook.install(FaultHook.Window.WAL_TRUNCATOR_BEFORE_LAST_TRUNCATED_BUMP, FaultHook.Action.CRASH);

        WALTruncator trunc = newTruncator();
        assertThrows(FaultHook.CrashException.class, trunc::performTruncation);

        var entries = store.getWal().readFrom(0);
        assertFalse(entries.isEmpty());
        assertTrue(trunc.getLastTruncatedSeq() >= 0);
    }

    /**
     * Build a truncator wired to a watermark set high enough that the
     * truncation floor pushes past the existing entry window, causing
     * a real rewrite to occur.
     */
    private WALTruncator newTruncator() {
        WALWatermark wm = new WALWatermark();
        // Mock an "all replicas applied up to seq 100" outcome.
        wm.setMyAppliedSeq(100L);
        // headRoom = 4 → floor = 96. Anything strictly < 96 is dropped.
        return new WALTruncator(store.getWal(), wm, 4L, 50L);
    }

    private boolean faultHookEnabled() {
        return Boolean.getBoolean("test.mode");
    }
}
