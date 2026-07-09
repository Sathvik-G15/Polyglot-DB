package com.polyglotdb.replication.control;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EpochGuardTest {

    @Test
    void warmAcceptsAndBumpsForIncomingAtOrAboveLocalHigh() {
        EpochGuard guard = new EpochGuard();
        // Equal
        EpochGuard.Decision d0 = guard.verify(5L, 5L, EpochGuard.BootMode.WARM);
        assertThat(d0.action()).isEqualTo(EpochGuard.Action.ACCEPT_AND_BUMP);
        assertThat(d0.newLocalHigh()).isEqualTo(5L);
        // Higher
        EpochGuard.Decision d1 = guard.verify(7L, 5L, EpochGuard.BootMode.WARM);
        assertThat(d1.action()).isEqualTo(EpochGuard.Action.ACCEPT_AND_BUMP);
        assertThat(d1.newLocalHigh()).isEqualTo(7L);
    }

    @Test
    void warmRejectsIncomingBelowLocalHigh() {
        EpochGuard guard = new EpochGuard();
        EpochGuard.Decision d = guard.verify(3L, 5L, EpochGuard.BootMode.WARM);
        assertThat(d.action()).isEqualTo(EpochGuard.Action.REJECT_STALE);
        assertThat(d.newLocalHigh()).isEqualTo(5L);
        assertThat(d.reason()).contains("localHigh=5");
    }

    @Test
    void coldBootAcceptsOnlyZeroEpochZeroLocalHigh() {
        EpochGuard guard = new EpochGuard();
        EpochGuard.Decision d = guard.verify(0L, 0L, EpochGuard.BootMode.COLD_BOOT);
        assertThat(d.action()).isEqualTo(EpochGuard.Action.ACCEPT_BOOTSTRAP);
        assertThat(d.accepted()).isTrue();
    }

    @Test
    void coldBootRejectsAnyNonZero() {
        EpochGuard guard = new EpochGuard();
        EpochGuard.Decision d1 = guard.verify(1L, 0L, EpochGuard.BootMode.COLD_BOOT);
        assertThat(d1.action()).isEqualTo(EpochGuard.Action.REJECT_UNTRUSTED_BOOT);
        assertThat(d1.accepted()).isFalse();
    }

    @Test
    void coldBootRejectsZeroIfLocalHighAlreadyNonZero() {
        EpochGuard guard = new EpochGuard();
        EpochGuard.Decision d = guard.verify(0L, 7L, EpochGuard.BootMode.COLD_BOOT);
        assertThat(d.action()).isEqualTo(EpochGuard.Action.REJECT_UNTRUSTED_BOOT);
    }
}