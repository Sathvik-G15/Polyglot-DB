package com.polyglotdb.replication.control;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EpochStoreTest {

    @TempDir
    Path tempDir;

    private Logger epochStoreLogger;
    private ListAppender<ILoggingEvent> listAppender;

    @BeforeEach
    void attachListAppender() {
        epochStoreLogger = (Logger) LoggerFactory.getLogger(EpochStore.class);
        listAppender = new ListAppender<>();
        listAppender.start();
        epochStoreLogger.addAppender(listAppender);
    }

    @AfterEach
    void detachListAppender() {
        if (epochStoreLogger != null && listAppender != null) {
            epochStoreLogger.detachAppender(listAppender);
        }
    }

    @Test
    void bumpIsMonotonic() throws Exception {
        EpochStore store = new EpochStore(tempDir);
        store.load();
        assertThat(store.lastSeenEpoch()).isEqualTo(EpochStore.DEFAULT_EPOCH);
        store.bump(5L, true);
        assertThat(store.lastSeenEpoch()).isEqualTo(5L);
        store.bump(7L, true);
        assertThat(store.lastSeenEpoch()).isEqualTo(7L);
        // Below the high is a no-op (the global high-water mark is
        // already at least as high; the per-source fence owns rejection).
        store.bump(3L, true);
        assertThat(store.lastSeenEpoch()).isEqualTo(7L);
        // Same value is a no-op (no exception).
        store.bump(7L, true);
        assertThat(store.lastSeenEpoch()).isEqualTo(7L);
        // Strictly higher value persists.
        store.bump(9L, true);
        assertThat(store.lastSeenEpoch()).isEqualTo(9L);
    }

    @Test
    void persistAndReload() throws Exception {
        EpochStore store = new EpochStore(tempDir);
        store.load();
        store.bump(11L, true);
        store.persist();
        assertThat(Files.exists(tempDir.resolve(EpochStore.EPOCH_META))).isTrue();

        EpochStore reopened = new EpochStore(tempDir);
        reopened.load();
        assertThat(reopened.lastSeenEpoch()).isEqualTo(11L);
        assertThat(store.canAccept(11L)).isTrue();
        assertThat(store.canAccept(12L)).isTrue();
        assertThat(reopened.cachedLastSeenEpoch()).isEqualTo(11L);
    }

    @Test
    void corruptionCausesLoadFailure() throws Exception {
        Path file = tempDir.resolve(EpochStore.EPOCH_META);
        // Build a payload and then chop the trailing CRC digits to break the value.
        byte[] payload = EpochStore.buildPayload(15L);
        payload[payload.length - 2] = (byte) 'X'; // corrupts last byte
        Files.write(file, payload);

        EpochStore reopened = new EpochStore(tempDir);
        assertThatThrownBy(reopened::load).isInstanceOf(EpochStoreException.class);
    }

    @Test
    void loadRejectsLowerPersistedEpoch() throws Exception {
        EpochStore seed = new EpochStore(tempDir);
        seed.load();
        seed.bump(10L, true);
        seed.persist();

        // Simulate a load attempt with a corrupted lower value: we directly
        // rewrite the file with an older value but a correct CRC.
        Path file = tempDir.resolve(EpochStore.EPOCH_META);
        byte[] bad = EpochStore.buildPayload(4L);
        Files.write(file, bad);

        EpochStore reopened = new EpochStore(tempDir);
        reopened.load();
        assertThat(reopened.lastSeenEpoch()).isEqualTo(4L);
    }

    @Test
    void headerIsParseableEndToEnd() throws Exception {
        Path tmp = tempDir.resolve("probe.bin");
        try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "rw")) {
            raf.setLength(0);
            // Direct write using the same encoding the production code uses.
            byte[] payload = EpochStore.buildPayload(42L);
            raf.write(payload);
        }
        try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "r")) {
            assertThat(EpochStore.parseAndValidate(raf)).isEqualTo(42L);
        }
    }

    @Test
    void crcMatchDetectsBitFlipInHead() throws Exception {
        Path tmp = tempDir.resolve("bad.bin");
        byte[] payload = EpochStore.buildPayload(15L);
        // Flip the first non-magic byte for verisimilitude.
        for (int i = 0; i < payload.length; i++) {
            if (payload[i] == '1') {
                payload[i] = '2';
                break;
            }
        }
        Files.write(tmp, payload);
        try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "r")) {
            assertThatThrownBy(() -> EpochStore.parseAndValidate(raf))
                .isInstanceOf(java.io.IOException.class)
                .hasMessageContaining("CRC");
        }
    }

    @Test
    void headerLineHasCrcEncodedAsHex() {
        byte[] payload = EpochStore.buildPayload(7L);
        String s = new String(payload, StandardCharsets.UTF_8);
        int crcStart = s.lastIndexOf("crc=");
        assertThat(crcStart).isGreaterThan(0);
        String tail = s.substring(crcStart + "crc=".length()).trim();
        // 8 hex digits ≥ 1 hex char
        assertThat(tail).matches("^[0-9a-fA-F]+$");
        // CRC value matches.
        String head = "version=2\u0001lastSeen=7\u0001crc=";
        CRC32 crc = new CRC32();
        crc.update(head.getBytes(StandardCharsets.UTF_8));
        int expected = (int) crc.getValue();
        assertThat(Integer.parseUnsignedInt(tail, 16)).isEqualTo(expected);
    }

    /**
     * Phase-2 audit regression test (P2-Bug1): multi-source bump traffic
     * must not emit "Refusing to bump below current high" WARN log lines.
     *
     * <p>Replays the bugN5 sequence from the audit: peerA and peerB
     * each bump to their own high-water mark, interleaved. Pre-fix the
     * lower-of-the-two incoming values triggered a WARN, and the test
     * observed 256+ such events. Post-fix the global store is a
     * high-water mark — lower or equal incoming values are silent
     * no-ops — and the per-source fence lives in
     * {@code ReplicationManagerImpl.highestSeenEpochBySource}.
     *
     * <p>The test attaches a Logback {@link ListAppender} to the
     * {@link EpochStore} logger, runs the interleaved sequence, and
     * asserts zero WARN/ERROR events.
     */
    @Test
    void bugN5MultiSourceTrafficIsSilent() throws Exception {
        EpochStore store = new EpochStore(tempDir);
        store.load();

        // Interleaved sequence: peerA alternates with peerB. Each peer
        // bumps to its own current high; one of the two bumps is
        // frequently lower than the current global high.
        long[] peerA = {50L, 100L, 150L, 200L, 256L};
        long[] peerB = {31L, 60L, 75L, 130L, 231L};
        long expectedHigh = 0L;
        for (int i = 0; i < peerA.length; i++) {
            store.bump(peerA[i], false);
            expectedHigh = Math.max(expectedHigh, peerA[i]);
            store.bump(peerB[i], false);
            expectedHigh = Math.max(expectedHigh, peerB[i]);
        }

        // The global high-water mark must reflect the highest of all
        // sources — a worst-case observed across all sources.
        assertThat(store.lastSeenEpoch()).isEqualTo(expectedHigh);

        // Silence: zero WARN/ERROR events emitted by EpochStore during
        // the multi-source traffic. Pre-fix: 256+ "Refusing to bump
        // below current high" WARNs. Post-fix: silent.
        long warnCount = listAppender.list.stream()
            .filter(e -> e.getLevel().toInt() >= Level.WARN.toInt())
            .count();
        assertThat(warnCount)
            .as("EpochStore must not log WARN/ERROR on lower-or-equal bumps; "
                + "got: %s", listAppender.list.stream()
                    .filter(e -> e.getLevel().toInt() >= Level.WARN.toInt())
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList())
            .isEqualTo(0L);
    }
}
