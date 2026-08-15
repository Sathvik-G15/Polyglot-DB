package com.polyglotdb.testutil;

import com.polyglotdb.KVStore;
import com.polyglotdb.replication.control.EpochStore;
import com.polyglotdb.replication.log.WALTruncator;
import com.polyglotdb.replication.log.WALWatermark;
import com.polyglotdb.wal.WAL;

import java.nio.file.Path;

/**
 * Forked-JVM crash driver for Phase-4 crash-window tests.
 *
 * <p>Runs as its own process (spawned by {@code TruncationCrashTest} and
 * {@code EpochUpdateCrashTest}). It builds a real {@link KVStore} (or an
 * {@link EpochStore}), arms {@link FaultHook} with {@link
 * FaultHook.Action#HARD_EXIT} at one of the dangerous windows, then drives
 * the dangerous operation. When the window is hit the JVM dies with exit
 * code 86 — a genuine crash, not an in-process exception. The parent test
 * then reopens the store on the same {@code dataDir} and verifies recovery.
 *
 * <p>Usage: {@code java -Dtest.mode=true -cp <classpath>
 * com.polyglotdb.testutil.ForkedCrashDriver <scenario> <dataDir> [window]}
 *
 * <ul>
 *   <li>{@code scenario} = {@code truncator} | {@code epoch}</li>
 *   <li>{@code window}   = a {@link FaultHook.Window} enum name, or
 *       {@code NONE} to run the operation without any injected fault
 *       (baseline, expect exit 0).</li>
 * </ul>
 *
 * <p>Truncator scenario performs a two-phase run inside the child:
 * <ol>
 *   <li><b>prepare:</b> open the store, write {@code N} entries,
 *       {@code flush()} them, then close cleanly — so the engine has all
 *       data durably before any crash point;</li>
 *   <li><b>crash:</b> reopen the store, install the fault, run
 *       {@code performTruncation()}, and crash at the requested window.</li>
 * </ol>
 *
 * <p>Exit codes: {@code 86} on injected crash (expected); {@code 0} if the
 * operation completed without hitting the window; any other code on setup
 * failure.
 */
public final class ForkedCrashDriver {

    public static final int CRASH_EXIT_CODE = 86;

    public static void main(String[] args) throws Exception {
        FaultHook.assertTestMode(); // fail loudly if -Dtest.mode unset

        if (args.length < 3) {
            System.err.println("usage: ForkedCrashDriver <scenario> <dataDir> [window|NONE]");
            System.exit(99);
        }
        String scenario = args[0];
        Path dataDir = Path.of(args[1]);
        String windowArg = args[2];
        FaultHook.Window window = "NONE".equals(windowArg)
            ? null
            : FaultHook.Window.valueOf(windowArg);

        FaultHook.reset();
        if (window != null) {
            FaultHook.install(window, FaultHook.Action.HARD_EXIT);
        }

        switch (scenario) {
            case "truncator" -> crashTruncator(dataDir, window);
            case "epoch" -> crashEpoch(dataDir, window);
            default -> {
                System.err.println("unknown scenario: " + scenario);
                System.exit(99);
            }
        }

        // Only reached if the window was never exercised — a test failure.
        System.err.println("ForkedCrashDriver: window " + window
            + " not hit; process survived (expected crash exit " + CRASH_EXIT_CODE + ")");
        System.exit(0);
    }

    private static void crashTruncator(Path dataDir, FaultHook.Window window) throws Exception {
        // Phase A — prepare: persist the data so engine durability is
        // independent of the crash point.
        try (KVStore prepare = new KVStore.Builder().dataDir(dataDir).build()) {
            for (int i = 0; i < 64; i++) {
                prepare.put("k" + i, ("v" + i).getBytes());
            }
            prepare.flush();
        }

        // Phase B — crash: reopen, arm the fault, run truncation.
        try (KVStore store = new KVStore.Builder().dataDir(dataDir).build()) {
            WAL wal = store.getWal();
            WALWatermark wm = new WALWatermark();
            wm.setMyAppliedSeq(200L); // floor = 200 - 8 = 192 → all 64 dropped
            try (WALTruncator trunc = new WALTruncator(wal, wm, 8L, 50L)) {
                trunc.performTruncation();
            }
        }
    }

    private static void crashEpoch(Path dataDir, FaultHook.Window window) throws Exception {
        EpochStore store = new EpochStore(dataDir);
        store.load();
        store.bump(100L, true);
    }
}
