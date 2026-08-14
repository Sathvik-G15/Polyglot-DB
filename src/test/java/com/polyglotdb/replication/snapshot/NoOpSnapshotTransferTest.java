package com.polyglotdb.replication.snapshot;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the default {@link SnapshotTransferService} implementation.
 *
 * <p>Phase-2 audit Action 8: the
 * {@link com.polyglotdb.replication.ReplicationManagerImpl}
 * route the STALE_RESYNC gap through {@link SnapshotTransferService}.
 * The default impl is {@link NoOpSnapshotTransfer}, which logs a
 * rate-limited WARN and reports {@link SnapshotTransferService.Outcome#NOT_SUPPORTED}.
 */
class NoOpSnapshotTransferTest {

    private Logger stubLogger;
    private ListAppender<ILoggingEvent> listAppender;

    @BeforeEach
    void attachListAppender() {
        stubLogger = (Logger) LoggerFactory.getLogger(NoOpSnapshotTransfer.class);
        listAppender = new ListAppender<>();
        listAppender.start();
        stubLogger.addAppender(listAppender);
    }

    @AfterEach
    void detachListAppender() {
        if (stubLogger != null && listAppender != null) {
            stubLogger.detachAppender(listAppender);
        }
    }

    @Test
    void returnsNotSupported() {
        SnapshotTransferService svc = new NoOpSnapshotTransfer();
        assertThat(svc.requestSnapshotTransfer("peerA", 10L, 50L))
            .isEqualTo(SnapshotTransferService.Outcome.NOT_SUPPORTED);
    }

    @Test
    void logsGapDetailsOnFirstRequest() {
        SnapshotTransferService svc = new NoOpSnapshotTransfer();
        svc.requestSnapshotTransfer("peerA", 10L, 50L);

        long warnCount = listAppender.list.stream()
            .filter(e -> e.getLevel().toInt() >= Level.WARN.toInt())
            .count();
        assertThat(warnCount).isEqualTo(1L);

        ILoggingEvent first = listAppender.list.get(0);
        assertThat(first.getFormattedMessage())
            .contains("STALE_RESYNC peer peerA")
            .contains("oldLastAcked=10")
            .contains("peerFloorSeq=50")
            .contains("Phase-4 I12");
    }

    @Test
    void rateLimitedAfterFirstRequest() {
        SnapshotTransferService svc = new NoOpSnapshotTransfer();
        // First call: logs.
        svc.requestSnapshotTransfer("peerA", 10L, 50L);
        // Subsequent calls within 60 s: no new logs.
        for (int i = 0; i < 50; i++) {
            svc.requestSnapshotTransfer("peerA", 10L, 50L);
        }
        long warnCount = listAppender.list.stream()
            .filter(e -> e.getLevel().toInt() >= Level.WARN.toInt())
            .count();
        assertThat(warnCount)
            .as("rate-limited: only the first request should emit a WARN log")
            .isEqualTo(1L);
    }

    // -------- Phase-3 audit fix: per-PEAR rate-limit, not per-class --------

    @Test
    void rateLimitIsPerPeer() {
        SnapshotTransferService svc = new NoOpSnapshotTransfer();
        // peerA first request: logs.
        svc.requestSnapshotTransfer("peerA", 10L, 50L);
        // peerB first request: also logs (independent clock).
        svc.requestSnapshotTransfer("peerB", 10L, 50L);
        // peerC first request: also logs.
        svc.requestSnapshotTransfer("peerC", 10L, 50L);

        long warnCount = listAppender.list.stream()
            .filter(e -> e.getLevel().toInt() >= Level.WARN.toInt())
            .count();
        assertThat(warnCount)
            .as("each peer's first request must log (per-peer rate-limit)")
            .isEqualTo(3L);
    }
}
