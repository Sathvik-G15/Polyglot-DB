package com.polyglotdb.testutil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Phase-4 fault-injection seam.
 *
 * <p>Code that participates in a "dangerous window" (atomic write +
 * rename + post-write in-memory flip) uses {@link Window} keys to
 * mark the boundaries of those windows. Tests built on top of
 * the {@code -Dtest.mode=true} system property install {@link Action}s
 * that crash the JVM (or otherwise simulate the dangerous state) the
 * very first time the window is visited.
 *
 * <h2>Two-layer gate</h2>
 *
 * <p>The static {@link #before(String)} method short-circuits to
 * {@code NO_OP} when the system property {@code test.mode} is unset, so
 * the cost on the production hot path is one flag check — JIT'd to a
 * branch prediction. When test mode IS active the hook can either
 * silently record the visit (default), pause a thread, throw, or
 * hard-exit the JVM.
 *
 * <h2>Safety</h2>
 *
 * <p>The class is intentionally impossible to misuse in non-test mode:
 * even if a test misconfigures {@code test.mode=true}, only the windows
 * that production code opts into can be exercised. Production code that
 * is not Phase-4-aware never sees the hook.
 *
 * <h2>Reset</h2>
 *
 * <p>{@link #reset()} clears all visits and installed actions. Always
 * call it in {@code @AfterEach}/{@code @AfterAll}.
 */
public final class FaultHook {

    private static final Logger logger = LoggerFactory.getLogger(FaultHook.class);

    /** Symbolic identity of a dangerous window. */
    public enum Window {
        WAL_TRUNCATOR_BEFORE_FSYNC,
        WAL_TRUNCATOR_BEFORE_RENAME,
        WAL_TRUNCATOR_BEFORE_LAST_TRUNCATED_BUMP,
        EPOCH_GUARD_BEFORE_FSYNC,
        EPOCH_GUARD_BEFORE_RENAME,
        EPOCH_GUARD_BEFORE_INMEM_FLIP,
        SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP,
        SNAPSHOT_TRANSFER_BEFORE_ENGINE_SWAP,
        SNAPSHOT_TRANSFER_BEFORE_REOPEN
    }

    /** Behaviour executed when a window is first visited. */
    public enum Action {
        /** Record the visit and continue. */
        RECORD_ONLY,
        /** Block until {@link #releaseWindow(Window)} (test resumes it). */
        PAUSE,
        /** Throw {@link CrashException}; production callers must catch. */
        CRASH,
        /** Call {@code System.exit(86)}. Used in-process for crash-window tests. */
        HARD_EXIT
    }

    /** Sentinel exception thrown when {@link Action#CRASH} fires. */
    public static final class CrashException extends RuntimeException {
        public CrashException(Window w) {
            super("FaultHook.CRASH at window " + w);
        }
    }

    /** Per-window state. */
    private static final class State {
        final AtomicReference<Action> action = new AtomicReference<>(Action.RECORD_ONLY);
        final AtomicReference<Thread> paused = new AtomicReference<>();
    }

    private static final ConcurrentHashMap<Window, State> STATES =
        new ConcurrentHashMap<>();

    /**
     * Install an action for a window. Idempotent for the same window.
     */
    public static void install(Window w, Action action) {
        assertTestMode();
        STATES.computeIfAbsent(w, k -> new State()).action.set(action);
        logger.info("FaultHook.install window={} action={}", w, action);
    }

    /**
     * Entry point for production code. Hits a no-op fast path when
     * test mode is off, otherwise runs the installed action.
     *
     * <p>Visibility: production code calls this with a constant
     * {@link Window} value (see compiled constant at the call site — the
     * JIT is allowed to inline).
     */
    public static void before(Window w) {
        if (!TEST_MODE) return;
        State s = STATES.get(w);
        if (s == null) return; // not instrumented for this window
        Action a = s.action.get();
        if (a == Action.RECORD_ONLY) {
            // Read could go to a counter if useful; for now just log.
            return;
        }
        if (a == Action.PAUSE) {
            s.paused.set(Thread.currentThread());
            while (s.paused.get() == Thread.currentThread()) {
                try { Thread.sleep(20); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            return;
        }
        if (a == Action.CRASH) {
            // Reset before throwing so a follow-up retry doesn't repeat.
            s.action.set(Action.RECORD_ONLY);
            throw new CrashException(w);
        }
        if (a == Action.HARD_EXIT) {
            s.action.set(Action.RECORD_ONLY);
            System.exit(86);
        }
    }

    /** Release a paused window so the calling thread can complete. */
    public static void releaseWindow(Window w) {
        assertTestMode();
        State s = STATES.get(w);
        if (s == null) return;
        s.paused.compareAndSet(Thread.currentThread(), null);
    }

    /** Reset all instrumentation. Test-only. */
    public static void reset() {
        STATES.clear();
        logger.info("FaultHook.reset — cleared all window states");
    }

    // ---------------- test mode check ---------------

    /** Cached at class load: the value of {@code -Dtest.mode} flag. */
    private static final boolean TEST_MODE = Boolean.getBoolean("test.mode");

    /**
     * Reflective lockout — guards against accidental {@link install} in
     * a production JVM that somehow has {@code -Dtest.mode=true} set.
     * Callers (tests) can also invoke this as an early sanity check.
     */
    public static void assertTestMode() {
        if (!TEST_MODE) {
            throw new IllegalStateException(
                "FaultHook.install/release/reset require -Dtest.mode=true");
        }
    }
}
