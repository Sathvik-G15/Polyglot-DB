package com.polyglotdb.integration.phase4;

import com.polyglotdb.replication.control.EpochStore;
import com.polyglotdb.testutil.FaultHook;
import com.polyglotdb.testutil.ForkedCrashDriver;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Phase-4 / invariant I11 — epoch sidecar persistence atomicity at the
 * <em>JVM level</em>.
 *
 * <p>{@link EpochStore} persists {@code epoch.meta} via tmp + fsync +
 * atomic rename with three observable windows. This test drives a forked
 * JVM that arms {@code HARD_EXIT} at each window and dies with exit 86
 * mid-write. The parent then reopens {@code EpochStore} on the same
 * {@code dataDir} and asserts the durable fence:
 *
 * <ul>
 *   <li>crash <b>before fsync</b> → fresh store parses {@code epoch.meta}
 *       (no torn bytes); last-seen is either 0 (no prior marker) or the
 *       pre-crash value — never corrupt;</li>
 *   <li>crash <b>before rename</b> → the tmp is durable but the marker is
 *       untouched; reload parses cleanly;</li>
 *   <li>crash <b>before in-mem flip</b> → the renamed file already holds
 *       the new epoch; reload must see {@code >= 100}.</li>
 * </ul>
 */
class EpochUpdateCrashTest {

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
    void crashBeforeFsync_epochMetaStillParses() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChild(FaultHook.Window.EPOCH_GUARD_BEFORE_FSYNC);
        assertEquals(ForkedCrashDriver.CRASH_EXIT_CODE, exit, "child must hard-exit at the window");

        EpochStore reopened = new EpochStore(tempDir);
        reopened.load();
        assertTrue(reopened.lastSeenEpoch() >= 0L, "post-crash epoch.meta must parse");
    }

    @Test
    void crashBeforeRename_epochMetaStillParses() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChild(FaultHook.Window.EPOCH_GUARD_BEFORE_RENAME);
        assertEquals(ForkedCrashDriver.CRASH_EXIT_CODE, exit);

        EpochStore reopened = new EpochStore(tempDir);
        reopened.load();
        assertTrue(reopened.lastSeenEpoch() >= 0L, "post-crash epoch.meta must parse");
    }

    @Test
    void crashBeforeInMemFlip_renamedFileHoldsNewEpoch() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChild(FaultHook.Window.EPOCH_GUARD_BEFORE_INMEM_FLIP);
        assertEquals(ForkedCrashDriver.CRASH_EXIT_CODE, exit);

        EpochStore reopened = new EpochStore(tempDir);
        reopened.load();
        assertTrue(reopened.lastSeenEpoch() >= 100L,
            "renamed epoch.meta must carry the new epoch after crash-before-flip");
    }

    @Test
    void noCrash_epochBumpPersistsAndReloads() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChildNoFault();
        assertEquals(0, exit, "child with no fault injection must exit 0");

        EpochStore reopened = new EpochStore(tempDir);
        reopened.load();
        assertEquals(100L, reopened.lastSeenEpoch());
    }

    // ---------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------

    private int runCrashChild(FaultHook.Window window) throws Exception {
        return runDriver("epoch", window.name());
    }

    private int runCrashChildNoFault() throws Exception {
        return runDriver("epoch", "NONE");
    }

    private int runDriver(String scenario, String windowArg) throws Exception {
        Path marker = tempDir.resolve("epochchild.out");
        Files.createDirectories(tempDir);
        Files.deleteIfExists(marker);

        var javaBin = Path.of(System.getProperty("java.home"), "bin",
            "java" + (isWindows() ? ".exe" : ""));

        Process p = new ProcessBuilder(
                javaBin.toString(),
                "-Dtest.mode=true",
                "-cp",
                System.getProperty("java.class.path"),
                ForkedCrashDriver.class.getName(),
                scenario,
                tempDir.toString(),
                windowArg)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.to(marker.toFile()))
            .start();
        boolean finished = p.waitFor(120, TimeUnit.SECONDS);
        if (!finished) {
            p.destroyForcibly();
            fail("forked epoch child timed out; log at " + marker);
        }
        String log = Files.exists(marker) ? Files.readString(marker) : "";
        if (p.exitValue() != 0 && p.exitValue() != ForkedCrashDriver.CRASH_EXIT_CODE) {
            fail("child exited " + p.exitValue() + " unexpectedly.\n" + log);
        }
        return p.exitValue();
    }

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase().contains("win");
    }
}