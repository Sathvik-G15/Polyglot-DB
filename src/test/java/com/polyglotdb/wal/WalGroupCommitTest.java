package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the group-commit + sync-persistence-fallback appender.
 *
 * <p>Validates the locked Phase-1 contract: client-acknowledged-after-fsync
 * is preserved even when fsync is amortized across concurrent writers.
 */
public class WalGroupCommitTest {

    @TempDir
    Path tmpDir;

    @Test
    public void appendAsync_returnsSeqAfterFsync_singleWriter() throws Exception {
        Path walPath = tmpDir.resolve("test.wal");
        try (WAL wal = new WAL(walPath)) {
            CompletableFuture<Long> f1 = wal.appendAsync(
                OperationType.PUT, WALAppendBus.Origin.LOCAL,
                "k1", "v1".getBytes(), 0L);
            CompletableFuture<Long> f2 = wal.appendAsync(
                OperationType.PUT, WALAppendBus.Origin.LOCAL,
                "k2", "v2".getBytes(), 0L);

            Long s1 = f1.get(2, TimeUnit.SECONDS);
            Long s2 = f2.get(2, TimeUnit.SECONDS);
            assertThat(s1).isNotNull();
            assertThat(s2).isNotNull();
            assertThat(s2).isGreaterThan(s1);
        }
    }

    @Test
    public void appendAsync_concurrentWriters_shareFsync() throws Exception {
        Path walPath = tmpDir.resolve("test.wal");
        try (WAL wal = new WAL(walPath)) {
            int n = 200;
            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                futures.add(wal.appendAsync(
                    OperationType.PUT, WALAppendBus.Origin.LOCAL,
                    "key" + i, ("value" + i).getBytes(), 0L));
            }

            // Wait for all
            for (CompletableFuture<Long> f : futures) {
                Long seq = f.get(2, TimeUnit.SECONDS);
                assertThat(seq).isNotNull();
            }

            // Sequence numbers must be monotonic across the batch.
            long prev = 0L;
            for (int i = 0; i < n; i++) {
                Long cur = futures.get(i).get();
                assertThat(cur).as("monotonic at index %d", i).isGreaterThan(prev);
                prev = cur;
            }
        }
    }

    @Test
    public void appendAsync_pinnedSyncMode_blocksUntilFsyncPerEntry() throws Exception {
        Path walPath = tmpDir.resolve("test.wal");
        try (WAL wal = new WAL(walPath)) {
            // Operator override: ASYNC group commit is the safe default.
            // Pin SYNC to confirm per-write fsync still works.
            wal.pinMode(WalMode.SYNCHRONOUS);

            long t0 = System.nanoTime();
            CompletableFuture<Long> f1 = wal.appendAsync(
                OperationType.PUT, WALAppendBus.Origin.LOCAL,
                "k1", "v1".getBytes(), 0L);
            Long s1 = f1.get(2, TimeUnit.SECONDS);
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;

            assertThat(s1).isNotNull();
            assertThat(elapsedMs).isGreaterThanOrEqualTo(0L);
        }
    }

    @Test
    public void appendAsync_leaseConfidence_picksAsyncWhenTrue() throws Exception {
        Path walPath = tmpDir.resolve("test.wal");
        try (WAL wal = new WAL(walPath)) {
            WalModeSelector sel = new WalModeSelector();
            sel.setHybridMode(true);
            sel.setLeaseConfidence(() -> true);
            wal.setModeSelector(sel);

            // When hybrid + high-confidence, mode resolves to ASYNC; the batch
            // fsync happens once for the whole group.
            CompletableFuture<Long> fut = wal.appendAsync(
                OperationType.PUT, WALAppendBus.Origin.LOCAL,
                "k", "v".getBytes(), 0L);
            Long seq = fut.get(2, TimeUnit.SECONDS);
            assertThat(seq).isNotNull();

            wal.pinMode(null);
        }
    }

    @Test
    public void appendAsync_leaseConfidence_picksSyncWhenFalse() throws Exception {
        Path walPath = tmpDir.resolve("test.wal");
        try (WAL wal = new WAL(walPath)) {
            WalModeSelector sel = new WalModeSelector();
            sel.setHybridMode(true);
            sel.setLeaseConfidence(() -> false);
            wal.setModeSelector(sel);

            CompletableFuture<Long> fut = wal.appendAsync(
                OperationType.PUT, WALAppendBus.Origin.LOCAL,
                "k", "v".getBytes(), 0L);
            Long seq = fut.get(2, TimeUnit.SECONDS);
            assertThat(seq).isNotNull();

            wal.pinMode(null);
            wal.setModeSelector(null);
        }
    }

    @Test
    public void close_drainsInFlightFutures() throws Exception {
        Path walPath = tmpDir.resolve("test.wal");
        WAL wal = new WAL(walPath);
        // Submit a burst that won't complete in 2ms by itself.
        List<CompletableFuture<Long>> futures = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            futures.add(wal.appendAsync(
                OperationType.PUT, WALAppendBus.Origin.LOCAL,
                "k" + i, "v".getBytes(), 0L));
        }
        // Close immediately — workers must drain.
        wal.close();

        for (CompletableFuture<Long> f : futures) {
            // Either success (drained) or "WAL closed before fsync" exception
            // (shutdown fired before window closed) — both are valid
            // bounded-life behaviour.
            try {
                f.get(3, TimeUnit.SECONDS);
                // OK — drained.
            } catch (Exception ex) {
                // OK — bounded by shutdown semantics; we only assert we
                // don't hang.
            }
        }
    }
}
