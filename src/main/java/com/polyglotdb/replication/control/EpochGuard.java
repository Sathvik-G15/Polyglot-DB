package com.polyglotdb.replication.control;

/**
 * Pure decision logic for epoch-based admission control.
 *
 * <p>No I/O, no state. The caller supplies the inputs and reads the {@link Decision}.
 *
 * <p>This class is referenced from {@link #verify(long, long, BootMode)}.
 *
 * <p>Three decision paths:
 * <ol>
 *   <li><b>Warm</b> — local highest-seen epoch is known.
 *      <ul>
 *        <li>{@code incoming >= localHigh}: ACCEPT_AND_BUMP. {@link Decision#newLocalHigh()} returns {@code incoming}.</li>
 *        <li>{@code incoming <  localHigh}: REJECT_STALE. No state change.</li>
 *      </ul></li>
 *   <li><b>Cold-boot</b> — local store is empty.
 *      <ul>
 *        <li>{@code incoming == 0 && localHigh == 0}: ACCEPT (bootstrap epoch 0). Returned as ACCEPT_BOOTSTRAP.</li>
 *        <li>Anything else: REJECT_UNTRUSTED_BOOT. The follower refuses pushes until the control plane issues a bootstrap epoch.</li>
 *      </ul></li>
 * </ol>
 */
public final class EpochGuard {

    /** Modes that configure the no-I/O decision path. */
    public enum BootMode {
        /** Local store has data; normal admission. */
        WARM,
        /** Brand-new node; only the bootstrap channel is trusted. */
        COLD_BOOT
    }

    public enum Action {
        ACCEPT_AND_BUMP,
        ACCEPT_BOOTSTRAP,
        REJECT_STALE,
        REJECT_UNTRUSTED_BOOT
    }

    /** Result of {@link EpochGuard#verify}. */
    public record Decision(Action action, long newLocalHigh, String reason) {
        public boolean accepted() {
            return action == Action.ACCEPT_AND_BUMP || action == Action.ACCEPT_BOOTSTRAP;
        }
    }

    public Decision verify(long incomingEpoch, long localHigh, BootMode mode) {
        if (mode == BootMode.COLD_BOOT) {
            if (incomingEpoch == 0L && localHigh == 0L) {
                return new Decision(Action.ACCEPT_BOOTSTRAP, 0L,
                        "cold-boot: bootstrap epoch=0 permitted");
            }
            return new Decision(Action.REJECT_UNTRUSTED_BOOT, localHigh,
                    "cold-boot: incoming epoch " + incomingEpoch
                        + " not trusted without bootstrap");
        }
        if (incomingEpoch >= localHigh) {
            return new Decision(Action.ACCEPT_AND_BUMP, incomingEpoch,
                    "warm: incoming >= localHigh");
        }
        return new Decision(Action.REJECT_STALE, localHigh,
                "warm: incoming=" + incomingEpoch + " < localHigh=" + localHigh);
    }
}
