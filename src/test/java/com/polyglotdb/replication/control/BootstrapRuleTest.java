package com.polyglotdb.replication.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class BootstrapRuleTest {

    @TempDir
    Path tempDir;

    @Test
    void coldBootAcceptsZeroEpochWhenStoreIsPure() throws Exception {
        EpochStore store = new EpochStore(tempDir);
        store.load();
        BootstrapRule rule = new NoOpBootstrap(() -> 0L, store);
        assertThat(rule.canAcceptOnColdBoot()).isTrue();
    }

    @Test
    void coldBootRejectsIfEngineHasAnyEntry() throws Exception {
        EpochStore store = new EpochStore(tempDir);
        store.load();
        BootstrapRule rule = new NoOpBootstrap(() -> 1L, store);
        assertThat(rule.canAcceptOnColdBoot()).isFalse();
    }

    @Test
    void coldBootRejectsIfEpochMarkerIsNonZero() throws Exception {
        EpochStore store = new EpochStore(tempDir);
        store.load();
        store.bump(7L, true);
        BootstrapRule rule = new NoOpBootstrap(() -> 0L, store);
        assertThat(rule.canAcceptOnColdBoot()).isFalse();
    }
}
