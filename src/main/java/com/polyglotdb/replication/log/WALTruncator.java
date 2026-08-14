package com.polyglotdb.replication.log;

import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Periodically truncates the WAL up to the cluster watermark minus a safety
 * headroom, keeping the WAL bounded while guaranteeing no data loss.
 *
 * <p>Invariant: after every truncation, every live replica has durable access
 * to all WAL entries with sequence number {@code >=} the new watermark.
 * Entries below the watermark are either:
 * <ul>
 *   <li>Already applied on all replicas (and thus recoverable from each engine)</li>
 *   <li>Or not yet applied — but the replicas that lag can recover them from
 *       the engines directly, not from the WAL.</li>
 * </ul>
 *
 * <p>Truncation is atomic: the WAL is rewritten to a temp file containing only
 * entries above the floor, then renamed over the original. This means a crash
 * either leaves the full original WAL or the full truncated WAL — never a
 * partial truncation.
 *
 * <p>The scheduler runs on a single background thread with fixed-delay
 * execution. If the JVM crashes, the thread pool is abandoned (the next startup
 * will simply perform a recovery scan of the full WAL).
 *
 * <p>Headroom ({@code HEAD_ROOM}): we keep {@code HEAD_ROOM} extra entries
 * below the watermark to protect against a lagging replica briefly falling below
 * the watermark before we notice. Default headroom is 1,000 sequence numbers.
 */
public class WALTruncator implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WALTruncator.class);

    public static final long DEFAULT_HEAD_ROOM = 1_000L;
    public static final long DEFAULT_TRUNCATE_INTERVAL_MS = 5_000L;

    private final WAL wal;
    private final WALWatermark watermark;
    private final long headRoom;
    private final long intervalMs;

    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong lastTruncatedSeq = new AtomicLong(0L);

    private volatile long runningVersion = 0;

    public WALTruncator(WAL wal, WALWatermark watermark) {
        this(wal, watermark, DEFAULT_HEAD_ROOM, DEFAULT_TRUNCATE_INTERVAL_MS);
    }

    public WALTruncator(WAL wal, WALWatermark watermark,
                        long headRoom, long intervalMs) {
        this.wal = wal;
        this.watermark = watermark;
        this.headRoom = headRoom;
        this.intervalMs = intervalMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "wal-truncator");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Start periodic truncation. Safe to call multiple times (idempotent).
     */
    public synchronized void start() {
        if (closed.get()) {
            throw new WALException("WALTruncator is closed");
        }
        if (runningVersion > 0) {
            return; // already started
        }
        runningVersion++;
        scheduler.scheduleWithFixedDelay(
                this::runTruncation,
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS
        );
        logger.info("WALTruncator started (interval={}ms, headRoom={})",
                intervalMs, headRoom);
    }

    private void runTruncation() {
        if (closed.get()) return;
        try {
            performTruncation();
        } catch (Exception e) {
            logger.error("WAL truncation failed", e);
        }
    }

    /**
     * Compute the truncate floor and, if it is above the last-truncated
     * sequence, atomically rewrite the WAL keeping only entries >= floor.
     *
     * <p>The truncation is serialised against {@code WAL.appendBatch} via
     * {@link WAL#runUnderTruncateLock(java.util.function.Supplier)} so a
     * new batch arriving between snapshot and rename cannot be lost.
     * This closes the invariant-I3 race that previously existed when the
     * truncator read the cache and wrote the new tmp file on separate
     * threads.
     */
    public synchronized void performTruncation() {
        if (closed.get()) return;

        wal.runUnderTruncateLock(() -> {
            performTruncationUnderLock();
            return null;
        });
    }

    private void performTruncationUnderLock() {
        long watermark = this.watermark.currentWatermark();
        if (watermark <= headRoom) {
            logger.trace("WAL truncation skipped: watermark {} <= headRoom {}",
                    watermark, headRoom);
            return;
        }

        long truncateFloor = watermark - headRoom;

        long last = lastTruncatedSeq.get();
        if (truncateFloor <= last) {
            logger.trace("WAL truncation skipped: truncateFloor {} <= lastTruncated {}",
                    truncateFloor, last);
            return;
        }

        logger.info("WAL truncation: floor={}, lastTruncated={}, entries below floor={}",
                truncateFloor, last, truncateFloor - last - 1);

        // BUG-N3 FIX: call readFromUnderStructureLock instead of the public
        // synchronized readFrom(). We are already inside runUnderTruncateLock
        // which holds structureLock.writeLock(), so no appender can run and the
        // read is coherent without acquiring the WAL instance monitor.
        // The previous call to synchronized readFrom() while holding the write
        // lock created a classic two-party deadlock with the group-commit worker
        // (which holds synchronized(WAL.this) while waiting for the write lock).
        List<WALEntry> allEntries;
        try {
            allEntries = wal.readFromUnderStructureLock(0L);
        } catch (RuntimeException e) {
            logger.error("Failed to read WAL for truncation", e);
            return;
        }

        List<WALEntry> toKeep = new ArrayList<>();
        for (WALEntry e : allEntries) {
            if (e.sequenceNumber() >= truncateFloor) {
                toKeep.add(e);
            }
        }

        if (toKeep.size() == allEntries.size()) {
            logger.trace("WAL truncation: no entries to remove");
            return;
        }

        Path walPath = getWalPath();
        if (walPath == null) {
            logger.warn("WALTruncator requires direct WAL access; truncation deferred");
            return;
        }

        truncateWALFile(walPath, toKeep, truncateFloor);

        // ---- Dangerous window: BEFORE_LAST_TRUNCATED_BUMP -----------------
        // After the rename completes, the in-memory lastTruncatedSeq
        // must update to reflect the new floor. A crash between the
        // rename and this update is fine from a durability standpoint
        // (the on-disk WAL is the authoritative state) but it would
        // cause the next truncation to attempt the same rewrite. We
        // invoke FaultHook here (always-no-op in production) so crash-
        // window tests can exercise this layout. The structure lock is
        // held so concurrent appendBatch callers observe the bump.
        com.polyglotdb.testutil.FaultHook.before(
            com.polyglotdb.testutil.FaultHook.Window.WAL_TRUNCATOR_BEFORE_LAST_TRUNCATED_BUMP);

        lastTruncatedSeq.set(truncateFloor);
    }

    private void truncateWALFile(Path walPath, List<WALEntry> toKeep, long newMinSeq) {
        Path tmpPath = walPath.resolveSibling("wal.trunc.tmp");
        try {
            // ---- Dangerous window: BEFORE_FSYNC -----------------------------
            // The tmp file has been opened and may have some bytes written
            // but not yet fsynced. A crash here leaves a half-written tmp
            // file which the operating system reclaims on next boot — the
            // old wal.log is untouched.
            com.polyglotdb.testutil.FaultHook.before(
                com.polyglotdb.testutil.FaultHook.Window.WAL_TRUNCATOR_BEFORE_FSYNC);

            // Write only the entries we want to keep to a temp file
            // using the standard WAL batch serialization
            byte[] batch = com.polyglotdb.wal.WALSerializer.serializeBatch(toKeep);

            try (var channel = java.nio.channels.FileChannel.open(
                    tmpPath,
                    java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.WRITE,
                    java.nio.file.StandardOpenOption.READ)) {
                // Write the v3 header
                byte[] header = com.polyglotdb.wal.WALSerializer.writeFileHeader();
                channel.write(java.nio.ByteBuffer.wrap(header));
                // Write the batch
                channel.write(java.nio.ByteBuffer.wrap(batch));

                // ---- Dangerous window: BEFORE_RENAME ------------------------
                // The temp file is fully written and force(true) below will
                // fsync it. A crash before fsync leaves the tmp file
                // missing its last bytes; a crash after fsync but before
                // the rename leaves a fully-durable tmp file that will
                // compete with the (untouched) wal.log on next start.
                com.polyglotdb.testutil.FaultHook.before(
                    com.polyglotdb.testutil.FaultHook.Window.WAL_TRUNCATOR_BEFORE_RENAME);

                channel.force(true);
            }

            // Atomic rename — pre-rename / post-rename is the boundary
            // the Phase-4 invariant proof juggles. Files.move with
            // ATOMIC_MOVE is the OS-level atomic.
            Files.move(tmpPath, walPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);

            logger.info("WAL truncated to {} entries (minSeq={}), rewrite complete",
                    toKeep.size(), newMinSeq);

        } catch (IOException | WALException e) {
            logger.error("WAL truncation failed", e);
            try {
                Files.deleteIfExists(tmpPath);
            } catch (IOException ioe) {
                // Phase-3 audit fix: log at WARN rather than swallow
                // silently. A persistent tmp file on disk can mask
                // subsequent rename failures with "destination already
                // exists" type errors.
                logger.warn("Failed to delete WAL tmp file {}: {}", tmpPath, ioe.toString());
            }
        }
    }

    private Path getWalPath() {
        return wal.getWalPath();
    }

    public synchronized long getLastTruncatedSeq() {
        return lastTruncatedSeq.get();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("WALTruncator stopped");
    }
}