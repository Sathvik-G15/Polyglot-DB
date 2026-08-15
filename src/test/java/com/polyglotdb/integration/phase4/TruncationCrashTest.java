package com.polyglotdb.integration.phase4;

import com.polyglotdb.KVStore;
import com.polyglotdb.testutil.FaultHook;
import com.polyglotdb.testutil.ForkedCrashDriver;
import com.polyglotdb.wal.WALEntry;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Phase-4 / invariant I10 — WAL truncation crash atomicity at the
 * <em>JVM level</em>.
 *
 * <p>Unlike {@link CrashesWALTruncatorTest} (which throws an in-process
 * {@code CrashException}), this test drives a <b>real crash</b>: a forked
 * JVM runs {@link ForkedCrashDriver}, which arms {@link
 * FaultHook.Action#HARD_EXIT} at one of the three truncator windows and
 * calls {@code System.exit(86)} the moment the window is entered. The
 * parent then reopens the store on the same {@code dataDir} and verifies
 * that:
 *
 * <ul>
 *   <li>all 64 written entries are recoverable ({@code get} after reopen),</li>
 *   <li>the WAL parses cleanly and stays monotonic,</li>
 *   <li>no orphan {@code wal.trunc.tmp} prevents startup.</li>
 * </ul>
 *
 * <p>Gated on {@code -Dtest.mode=true} (via {@code -Pphase4-tests}); the
 * forked child is launched with {@code -Dtest.mode=true} explicitly so the
 * hook is armed inside the child regardless of the parent's own flag.
 */
class TruncationCrashTest {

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
    void crashBeforeFsync_reopenRecoversAllData() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChild("truncator", FaultHook.Window.WAL_TRUNCATOR_BEFORE_FSYNC);
        assertEquals(ForkedCrashDriver.CRASH_EXIT_CODE, exit, "child must hard-exit at the window");
        verifyReopenRecovery();
    }

    @Test
    void crashBeforeRename_reopenRecoversAllData() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChild("truncator", FaultHook.Window.WAL_TRUNCATOR_BEFORE_RENAME);
        assertEquals(ForkedCrashDriver.CRASH_EXIT_CODE, exit, "child must hard-exit at the window");
        verifyReopenRecovery();
    }

    @Test
    void crashBeforeLastTruncatedBump_reopenRecoversAllData() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        int exit = runCrashChild("truncator", FaultHook.Window.WAL_TRUNCATOR_BEFORE_LAST_TRUNCATED_BUMP);
        assertEquals(ForkedCrashDriver.CRASH_EXIT_CODE, exit, "child must hard-exit at the window");
        verifyReopenRecovery();
    }

    @Test
    void noCrash_cleanTruncationThenReopen() throws Exception {
        assumeTrue(Boolean.getBoolean("test.mode"), "Phase-4 crash-window hatch");
        // Baseline: the driver without an installed window (RECORD_ONLY default)
        // must complete and leave a fully recoverable store.
        FaultHook.reset();
        int exit = runCrashChildNoFault("truncator");
        assertEquals(0, exit, "child with no fault injection must exit 0");
        verifyReopenRecovery();
    }

    // ---------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------

    private void verifyReopenRecovery() throws Exception {
        // A leftover trunc tmp is tolerated by recovery (ignored), but it
        // must not be confused with the real shard file.
        try (KVStore reopened = new KVStore.Builder().dataDir(tempDir).build()) {
            for (int i = 0; i < 64; i++) {
                byte[] v = reopened.get("k" + i);
                assertNotNull(v, "key k" + i + " lost after crash+reopen");
                assertEquals("v" + i, new String(v));
            }
            List<WALEntry> entries = reopened.getWal().readFrom(0);
            for (int i = 1; i < entries.size(); i++) {
                assertTrue(entries.get(i).sequenceNumber() > entries.get(i - 1).sequenceNumber(),
                    "WAL monotonicity violated after crash+reopen");
            }
        }
    }

    /** Launch the driver with a fault injected; expect it to die with 86. */
    private int runCrashChild(String scenario, FaultHook.Window window) throws Exception {
        return runDriver(scenario, window.name(), true);
    }

    /** Launch the driver with no installed fault; expect exit 0. */
    private int runCrashChildNoFault(String scenario) throws Exception {
        return runDriver(scenario, null, false);
    }

    private int runDriver(String scenario, String windowName, boolean injectFault) throws Exception {
        Path marker = tempDir.resolve("child.invocation");
        Files.createDirectories(tempDir);
        Files.deleteIfExists(marker);

        var javaBin = Path.of(System.getProperty("java.home"), "bin", "java" + (isWindows() ? ".exe" : ""));
        assertTrue(Files.isExecutable(javaBin) || Files.exists(javaBin), "java binary: " + javaBin);

        java.util.List<String> cmd = new java.util.ArrayList<>();
        cmd.add(javaBin.toString());
        cmd.add("-Dtest.mode=true");
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(ForkedCrashDriver.class.getName());
        cmd.add(scenario);
        cmd.add(tempDir.toString());
        if (injectFault) {
            cmd.add(windowName);
        } else {
            cmd.add("NONE");
        }

        Process p = new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.to(marker.toFile()))
            .start();
        boolean finished = p.waitFor(120, TimeUnit.SECONDS);
        if (!finished) {
            p.destroyForcibly();
            fail("forked crash child timed out; log at " + marker);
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
