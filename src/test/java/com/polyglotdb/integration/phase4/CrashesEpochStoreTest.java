package com.polyglotdb.integration.phase4;

import com.polyglotdb.replication.control.EpochStore;
import com.polyglotdb.testutil.FaultHook;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Phase-4 / invariant I11 — epoch sidecar persistence atomicity.
 *
 * <p>{@link EpochStore} writes {@code epoch.meta} tmp + fsync + atomic
 * rename. The three dangerous windows must each keep the persisted
 * epoch consistent (no torn writes; recovery always parses).
 */
class CrashesEpochStoreTest {

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        FaultHook.reset();
    }

    @AfterEach
    void tearDown() {
        FaultHook.reset();
    }

    @Test
    void crashBeforeFsync_leavesReadableEpoch() throws Exception {
        assumeTrue(faultHookEnabled(), "Phase-4 crash-window hatch");
        FaultHook.install(FaultHook.Window.EPOCH_GUARD_BEFORE_FSYNC, FaultHook.Action.CRASH);

        EpochStore store = new EpochStore(tempDir);
        assertThrows(FaultHook.CrashException.class, () -> store.bump(7L, true));
        // On reload, persisted epoch must parse without corruption.
        EpochStore fresh = new EpochStore(tempDir);
        assertTrue(fresh.lastSeenEpoch() >= 0L,
            "post-crash epoch.meta must still parse");
    }

    @Test
    void crashBeforeRename_leavesReadableEpoch() throws Exception {
        assumeTrue(faultHookEnabled());
        FaultHook.install(FaultHook.Window.EPOCH_GUARD_BEFORE_RENAME, FaultHook.Action.CRASH);

        EpochStore store = new EpochStore(tempDir);
        assertThrows(FaultHook.CrashException.class, () -> store.bump(11L, true));

        EpochStore fresh = new EpochStore(tempDir);
        assertTrue(fresh.lastSeenEpoch() >= 0L);
    }

    @Test
    void crashBeforeInMemFlip_persistsNewEpoch() throws Exception {
        assumeTrue(faultHookEnabled());
        FaultHook.install(FaultHook.Window.EPOCH_GUARD_BEFORE_INMEM_FLIP, FaultHook.Action.CRASH);

        EpochStore store = new EpochStore(tempDir);
        assertThrows(FaultHook.CrashException.class, () -> store.bump(13L, true));

        EpochStore fresh = new EpochStore(tempDir);
        // The persisted file is the truth; a crash between rename and
        // the in-memory flip leaves the file with the new value.
        assertTrue(fresh.lastSeenEpoch() >= 13L, "renamed file must show new epoch");
    }

    private boolean faultHookEnabled() {
        return Boolean.getBoolean("test.mode");
    }
}
