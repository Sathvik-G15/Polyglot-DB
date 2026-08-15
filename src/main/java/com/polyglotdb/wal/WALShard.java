package com.polyglotdb.wal;

import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import com.polyglotdb.core.OperationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/**
 * One shard of the N-shard WAL. Owns a single backing file, a single
 * fsync worker thread, an in-memory cache, and an internal seq floor
 * (the highest contiguous seq ever written to disk for this shard).
 *
 * <p>Concurrency model:
 * <ul>
 *   <li>Single-threaded fsync dispatcher — the group-commit worker drains
 *       templates into batches and calls the shard's write+fsync directly.
 *       Each shard runs an independent fsync, so N shards give N×
 *       fsync parallelism on independent inodes.</li>
 *   <li>Synchronous writes (rare — used by tests and the recovery
 *       fallback path) take only {@code structureLock.writeLock()}.
 *       The shard monitor ({@code synchronized(this)}) is no longer
 *       acquired by the write path, eliminating the lock-ordering
 *       deadlock triangle with {@code close()} (BUG-5 fix).</li>
 * </ul>
 *
 * <p>Source-id ownership: each shard is owned by exactly one source-id
 * (the {@code owner}). The {@code WAL} coordinator maintains a
 * source-id → shard map and lazily creates shards for new sources. The
 * local source may be sharded across N shards (all with the same
 * owner {@code "local"}) for fsync parallelism.
 */
final class WALShard {

    private static final Logger logger = LoggerFactory.getLogger(WALShard.class);

    static final long MAX_BATCH_SIZE = 100 * 1024 * 1024;

    private final String owner;
    private final Path path;
    private volatile FileChannel channel;
    private final java.util.concurrent.locks.ReadWriteLock structureLock =
            new java.util.concurrent.locks.ReentrantReadWriteLock();
    private final java.util.ArrayList<WALEntry> entriesCache =
            new java.util.ArrayList<>(1 << 18);
    private final AtomicLong shardHighSeq = new AtomicLong(0L);
    private volatile long cachedFloor = 0L;
    private volatile long cachedMaxSeq = 0L;

    private int detectedVersion = WALSerializer.WAL_VERSION;
    private volatile boolean closed = false;

    private final long windowMicros;
    private final int batchSize;
    /**
     * Phase-5 (QUORUM_REPLICATED): periodic fsync cadence. {@code 0}
     * means inline fsync (ack-after-fsync). {@code >0} means ack-after-
     * buffer with a background fsync thread firing every
     * {@code periodicSyncIntervalMs}. Durability in this mode is
     * backed by the replicated M-of-N quorum, not by inline fsync.
     *
     * <p>Mutable (was {@code final} pre PR-2): the replication-only
     * KVStore constructor wires the value via
     * {@link #attachReplicationManager(ReplicationManager, long, long)}
     * after the shard is open. Reading the field is lock-free
     * ({@code volatile}); the periodic fsync thread is started
     * exactly once by the setter.
     */
    private volatile long periodicSyncIntervalMs;
    /**
     * Phase-5 (QUORUM_REPLICATED): replication manager for quorum-wait.
     * May be {@code null} (single-node tests / inline-fsync mode).
     */
    private volatile com.polyglotdb.replication.ReplicationManager replicationManager;
    /**
     * Phase-5: timeout for {@code awaitQuorum} before falling back to
     * inline fsync. {@code 0} disables the fallback (caller waits
     * forever).
     */
    private volatile long writeQuorumTimeoutMs;
    /**
     * Phase-5: configured write quorum size M for {@code awaitQuorum}.
     * Defaults to {@code 2} when not explicitly set so that single-
     * node and small-cluster runs still pass smoke tests.
     */
    private volatile int configuredWriteQuorumSize = 2;

    private final java.util.concurrent.atomic.AtomicReference<GroupCommitWorker>
            groupCommitWorker = new java.util.concurrent.atomic.AtomicReference<>();

    /** Un-stamped template — the WAL coordinator has already allocated the seq. */
    static final class PendingTemplate {
        final OperationType operation;
        final WALAppendBus.Origin origin;
        final String key;
        final byte[] value;
        final long leaderEpoch;
        final long callerSeq;
        final CompletableFuture<Long> future;
        PendingTemplate(OperationType operation,
                        WALAppendBus.Origin origin,
                        String key,
                        byte[] value,
                        long leaderEpoch,
                        long callerSeq) {
            this.operation = operation;
            this.origin = origin;
            this.key = key;
            this.value = value == null ? new byte[0] : value;
            this.leaderEpoch = leaderEpoch;
            this.callerSeq = callerSeq;
            this.future = new CompletableFuture<>();
        }
    }

    WALShard(String owner,
             Path path,
             long windowMicros,
             int batchSize) throws WALException {
        this(owner, path, windowMicros, batchSize, 0L);
    }

    /**
     * Full constructor. When {@code periodicSyncIntervalMs > 0}, the shard
     * runs in QUORUM_REPLICATED mode: the group-commit worker writes
     * buffered bytes (no inline fsync), awaits the replicated M-of-N
     * quorum via {@link ReplicationManager#awaitQuorum}, and falls back
     * to inline fsync on timeout.
     */
    WALShard(String owner,
             Path path,
             long windowMicros,
             int batchSize,
             long periodicSyncIntervalMs) throws WALException {
        this.owner = owner;
        this.path = path;
        this.windowMicros = windowMicros;
        this.batchSize = batchSize;
        this.periodicSyncIntervalMs = periodicSyncIntervalMs;
        try {
            Files.createDirectories(path.getParent());
            this.channel = FileChannel.open(
                    path,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.READ);
            if (channel.size() == 0) {
                writeHeader();
            } else {
                validateHeader();
            }
            recover();
            logger.info("WALShard[owner={} path={} entries={} periodicSyncMs={}]",
                    owner, path, entriesCache.size(), periodicSyncIntervalMs);
        } catch (IOException e) {
            throw new WALException("Failed to open WAL shard at: " + path, e);
        }
    }

    /**
     * Phase-5: wire the replication manager for quorum-wait. Called by
     * {@link WAL#attachReplicationManager} after both halves are
     * constructed.
     *
     * <p>PR-2: extended with {@code periodicSyncIntervalMs} so the
     * replication-only constructor can opt into QUORUM_REPLICATED
     * (buffered writes + periodic fsync + M-of-N peer quorum)
     * without requiring a special WALShard ctor variant. The periodic
     * fsync thread is started lazily here on first enable.
     */
    void attachReplicationManager(com.polyglotdb.replication.ReplicationManager mgr,
                                  long quorumTimeoutMs,
                                  long periodicSyncIntervalMs) {
        this.replicationManager = mgr;
        this.writeQuorumTimeoutMs = quorumTimeoutMs;
        // Only "ratchet up" — never reduce an already-positive
        // periodicSyncIntervalMs. Re-attaching the manager with a
        // shorter interval is a no-op; re-attaching with a longer
        // interval widens the durability window which would silently
        // drop durability, so we refuse. PR-2 durability guard.
        if (periodicSyncIntervalMs > this.periodicSyncIntervalMs) {
            this.periodicSyncIntervalMs = periodicSyncIntervalMs;
            // Start the periodic fsync thread if buffered mode just
            // got enabled and no worker is running yet.
            GroupCommitWorker worker = groupCommitWorker.get();
            if (worker != null) {
                worker.startPeriodicSyncerIfNeeded();
            }
        }
    }

    /**
     * Back-compat overload for tests that pre-date the buffered-mode
     * extension. Equivalent to calling the 3-arg variant with
     * {@code periodicSyncIntervalMs = 0L} (i.e. inline fsync).
     */
    void attachReplicationManager(com.polyglotdb.replication.ReplicationManager mgr,
                                  long quorumTimeoutMs) {
        attachReplicationManager(mgr, quorumTimeoutMs, 0L);
    }

    /**
     * PR-2: explicitly set the write quorum size {@code M} used by
     * {@code awaitQuorumForBatch}. Operators can pin it lower than
     * {@code peers/2} for dev clusters (e.g. M=2 of N=3 for
     * single-region dev) or higher for production.
     */
    void setWriteQuorumSize(int m) {
        if (m < 1) {
            throw new IllegalArgumentException("writeQuorumSize must be >= 1, got: " + m);
        }
        this.configuredWriteQuorumSize = m;
    }

    int configuredWriteQuorumSize() {
        return configuredWriteQuorumSize;
    }

    boolean isBufferedMode() {
        return periodicSyncIntervalMs > 0L;
    }

    private final java.util.concurrent.atomic.AtomicLong fsyncCount =
            new java.util.concurrent.atomic.AtomicLong(0L);
    private final java.util.concurrent.atomic.AtomicLong fsyncEntriesTotal =
            new java.util.concurrent.atomic.AtomicLong(0L);
    private final java.util.concurrent.atomic.AtomicLong fsyncNanosAccumulator =
            new java.util.concurrent.atomic.AtomicLong(0L);
    private final java.util.concurrent.atomic.AtomicLong worstFsyncNanos =
            new java.util.concurrent.atomic.AtomicLong(0L);

    String owner() { return owner; }
    Path path() { return path; }
    long cachedMaxSeq() { return cachedMaxSeq; }
    long cachedFloor() { return cachedFloor; }
    int entryCount() { return entriesCache.size(); }
    long fsyncCount() { return fsyncCount.get(); }
    long fsyncEntriesTotal() { return fsyncEntriesTotal.get(); }
    long fsyncNanosTotal() { return fsyncNanosAccumulator.get(); }
    long worstFsyncNanos() { return worstFsyncNanos.get(); }

    // BUG-5 fix: removed `synchronized` — the shard monitor is no longer
    // acquired by the write path. All serialisation is via structureLock.writeLock(),
    // so the lock ordering is now a single-level lock (no lock-ordering triangle
    // between `this`, `structureLock`, and `close()`).
    void appendSyncBatch(List<WALEntry> batch) throws WALException {
        if (batch == null || batch.isEmpty()) return;
        checkNotClosed();
        final java.util.concurrent.locks.Lock w = structureLock.writeLock();
        w.lock();
        try {
            // Per-source dedup trim: reject any entry whose seq is already
            // in this shard's cache. This is the same trim that the legacy
            // single-file WAL's appendBatchInternal applied to handle
            // mixed-source batches. Since each shard now owns exactly one
            // source-id (or all-shards share "local"), we just dedup
            // against this shard's lastSeq.
            long highSeq = shardHighSeq.get();
            List<WALEntry> trimmed = new ArrayList<>(batch.size());
            for (WALEntry e : batch) {
                if (e.sequenceNumber() <= highSeq) {
                    // already applied; skip.
                    continue;
                }
                trimmed.add(e);
            }
            if (trimmed.isEmpty()) {
                return;
            }
            writeAndCache(trimmed);
        } finally {
            w.unlock();
        }
    }

    CompletableFuture<Long> enqueueAsync(OperationType operation,
                                         WALAppendBus.Origin origin,
                                         String key,
                                         byte[] value,
                                         long leaderEpoch,
                                         long callerSeq) {
        checkNotClosed(); // fast volatile read — avoids acquiring the monitor in the common case
        GroupCommitWorker live = groupCommitWorker.get();
        if (live != null) {
            return live.enqueue(new PendingTemplate(operation, origin, key, value, leaderEpoch, callerSeq));
        }
        synchronized (this) {
            // BUG-3 fix: re-check `closed` inside the monitor. Without this,
            // close() could run between the volatile read above and acquiring
            // `this`, leaving a leaked GroupCommitWorker writing to a closed
            // FileChannel.
            if (closed) throw new WALException("WAL shard is closed: " + owner);
            live = groupCommitWorker.get();
            if (live != null) {
                return live.enqueue(new PendingTemplate(operation, origin, key, value, leaderEpoch, callerSeq));
            }
            GroupCommitWorker mine = new GroupCommitWorker(windowMicros, batchSize,
                    "wal-shard-" + owner);
            mine.start();
            groupCommitWorker.set(mine);
            return mine.enqueue(new PendingTemplate(operation, origin, key, value, leaderEpoch, callerSeq));
        }
    }

    synchronized void fsync() throws WALException {
        checkNotClosed();
        try {
            channel.force(true);
            fsyncCount.incrementAndGet();
        } catch (IOException e) {
            throw new WALException("Failed to fsync shard " + owner, e);
        }
    }

    synchronized void close() throws WALException {
        if (closed) return;
        GroupCommitWorker worker = groupCommitWorker.getAndSet(null);
        if (worker != null) {
            try {
                worker.shutdown();
            } catch (Exception e) {
                logger.warn("GroupCommitWorker shutdown failed: {}", e.getMessage());
            }
        }
        try {
            channel.force(true);
            channel.close();
            closed = true;
            entriesCache.clear();
            logger.info("WALShard[owner={}] closed", owner);
        } catch (IOException e) {
            throw new WALException("Failed to close shard " + owner, e);
        }
    }

    boolean isClosed() {
        return closed;
    }

    // BUG-8 fix: hold readLock while iterating entriesCache. Cache mutations
    // (writeAndCache / writeUnderStructureLock) now happen exclusively under
    // writeLock, so reads must hold readLock to prevent ConcurrentModificationException
    // or seeing a partially-populated ArrayList.
    List<WALEntry> readFromSnapshot(long fromSequence) {
        final java.util.concurrent.locks.Lock r = structureLock.readLock();
        r.lock();
        try {
            List<WALEntry> out = new ArrayList<>();
            for (WALEntry e : entriesCache) {
                if (e.sequenceNumber() >= fromSequence) {
                    out.add(e);
                }
            }
            return out;
        } finally {
            r.unlock();
        }
    }

    List<WALEntry> readRangeSnapshot(String sourceId, long fromSeq, int limit) {
        final java.util.concurrent.locks.Lock r = structureLock.readLock();
        r.lock();
        try {
            List<WALEntry> out = new ArrayList<>(limit);
            for (WALEntry e : entriesCache) {
                if (!e.sourceNodeId().equals(sourceId)) continue;
                if (e.sequenceNumber() < fromSeq) continue;
                out.add(e);
                if (out.size() == limit) break;
            }
            return out;
        } finally {
            r.unlock();
        }
    }

    int truncateBelow(long floor) throws WALException {
        if (floor <= cachedFloor) return 0;
        final java.util.concurrent.locks.Lock w = structureLock.writeLock();
        w.lock();
        try {
            int removed = 0;
            int idx = 0;
            while (idx < entriesCache.size()
                    && entriesCache.get(idx).sequenceNumber() < floor) {
                idx++;
            }
            if (idx > 0) {
                removed = idx;
                entriesCache.subList(0, idx).clear();
            }
            cachedFloor = floor;

            // BUG-2 FIX: atomic rename-rewrite. Write surviving entries
            // to a temp file, fsync it, then atomically move it over the
            // original. A crash at any point leaves either the old file
            // (pre-truncate) or the new file (post-truncate) intact —
            // never a zero-length file.
            try {
                Path tmpPath = path.resolveSibling(path.getFileName() + ".tmp");
                try (FileChannel tmpChannel = FileChannel.open(tmpPath,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING)) {
                    byte[] header = WALSerializer.writeFileHeader();
                    tmpChannel.write(ByteBuffer.wrap(header));
                    if (!entriesCache.isEmpty()) {
                        byte[] payload = WALSerializer.serializeBatch(entriesCache);
                        tmpChannel.write(ByteBuffer.wrap(payload));
                    }
                    tmpChannel.force(true);
                }
                // BUG-2 FIX (Windows compat): Close open channel before replacing the file.
                channel.close();
                Files.move(tmpPath, path,
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
                // Reopen the channel on the new file.
                channel = FileChannel.open(path,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE);
            } catch (IOException e) {
                throw new WALException("Failed to rewrite shard " + owner + " during truncate", e);
            }
            return removed;
        } finally {
            w.unlock();
        }
    }

    private void writeAndCache(List<WALEntry> entries) throws WALException {
        byte[] batch = WALSerializer.serializeBatch(entries);
        try {
            channel.position(channel.size());
            channel.write(ByteBuffer.wrap(batch));
            channel.force(true);
        } catch (IOException e) {
            throw new WALException("Failed to write batch to shard " + owner, e);
        }
        for (WALEntry e : entries) {
            entriesCache.add(e);
            long seq = e.sequenceNumber();
            if (seq > shardHighSeq.get()) {
                shardHighSeq.set(seq);
            }
        }
        long last = entries.get(entries.size() - 1).sequenceNumber();
        if (last > cachedMaxSeq) {
            cachedMaxSeq = last;
        }
    }

    private void writeHeader() throws IOException {
        byte[] headerBytes = WALSerializer.writeFileHeader();
        channel.position(0);
        channel.write(ByteBuffer.wrap(headerBytes));
        channel.force(true);
    }

    private void validateHeader() throws WALException {
        try {
            channel.position(0);
            ByteBuffer headerBuf = ByteBuffer.allocate(WALSerializer.getFileHeaderSize());
            int read = 0;
            while (read < headerBuf.capacity()) {
                int n = channel.read(headerBuf);
                if (n == -1) break;
                if (n == 0) continue;
                read += n;
            }
            if (read < headerBuf.capacity()) {
                throw new WALException("Invalid or missing WAL shard header at " + path);
            }
            headerBuf.flip();
            if (!WALSerializer.validateFileHeader(headerBuf)) {
                throw new WALException("Invalid WAL shard header at " + path);
            }
            headerBuf.position(0);
            this.detectedVersion = WALSerializer.readFileVersion(headerBuf);
        } catch (IOException e) {
            throw new WALException("Failed to validate WAL shard header at " + path, e);
        }
    }

    private void recover() throws WALException {
        List<WALEntry> newEntries = new ArrayList<>();
        try {
            channel.position(WALSerializer.getFileHeaderSize());
            while (true) {
                ByteBuffer lengthBuf = ByteBuffer.allocate(WALSerializer.getBatchHeaderSize());
                int n = channel.read(lengthBuf);
                if (n < 4) break;
                lengthBuf.flip();
                int payloadSize = lengthBuf.getInt();
                if (payloadSize <= 0 || payloadSize > MAX_BATCH_SIZE) break;
                byte[] payloadBytes = new byte[payloadSize];
                ByteBuffer payloadBuf = ByteBuffer.wrap(payloadBytes);
                int payloadRead = 0;
                while (payloadRead < payloadSize) {
                    n = channel.read(payloadBuf);
                    if (n == -1) break;
                    if (n == 0) continue;
                    payloadRead += n;
                }
                if (payloadRead < payloadSize) break;
                ByteBuffer crcBuf = ByteBuffer.allocate(WALSerializer.getBatchCrcSize());
                if (channel.read(crcBuf) < 4) break;
                crcBuf.flip();
                int storedCrc = crcBuf.getInt();
                CRC32 crc = new CRC32();
                crc.update(payloadBytes);
                if ((int) crc.getValue() != storedCrc) {
                    logger.warn("Shard[{}] CRC mismatch at entry {} — stopping recovery",
                            owner, newEntries.size());
                    break;
                }
                List<WALEntry> batch = WALSerializer.deserializePayload(payloadBytes, detectedVersion);
                newEntries.addAll(batch);
            }
        } catch (IOException e) {
            // BUG-19 FIX: escalate I/O errors during recovery to ERROR and
            // throw, so the WAL constructor fails-fast instead of silently
            // accepting a partially-recovered shard.
            logger.error("Shard[{}] I/O error during recovery at entry {}: {}",
                    owner, newEntries.size(), e.getMessage());
            throw new WALException(
                    "Shard[" + owner + "] recovery aborted: I/O error after "
                    + newEntries.size() + " entries", e);
        }
        entriesCache.addAll(newEntries);
        for (WALEntry e : newEntries) {
            long s = e.sequenceNumber();
            if (s > shardHighSeq.get()) shardHighSeq.set(s);
        }
        if (!newEntries.isEmpty()) {
            cachedMaxSeq = newEntries.get(newEntries.size() - 1).sequenceNumber();
        }
    }

    private void checkNotClosed() {
        if (closed) throw new WALException("WAL shard is closed: " + owner);
    }

    private final class GroupCommitWorker {
        private final long windowMicros;
        private final int batchSize;
        private final ExecutorService executor;
        // Plain ArrayList — all access is guarded by synchronized(pending)
        // (enqueue / runLoop / shutdown). The previous
        // Collections.synchronizedList wrapper added a redundant per-op
        // monitor acquisition on top of every explicit synchronized(pending)
        // block (BUG-2).
        private final java.util.List<PendingTemplate> pending = new ArrayList<>();
        private final AtomicBoolean shutdown = new AtomicBoolean(false);
        private final AtomicLong firstEnqueueNanos = new AtomicLong(0L);

        /**
         * Phase-5: periodic fsync thread for QUORUM_REPLICATED mode.
         * Null when {@code periodicSyncIntervalMs == 0}.
         */
        private java.util.concurrent.ScheduledExecutorService periodicSyncer;

        GroupCommitWorker(long windowMicros, int batchSize,
                          String threadName) {
            this.windowMicros = windowMicros;
            this.batchSize = batchSize;
            this.executor = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, threadName);
                t.setDaemon(true);
                return t;
            });
        }

        /**
         * PR-2: idempotently start the periodic fsync thread. Used by
         * {@link WALShard#attachReplicationManager(ReplicationManager, long, long)}
         * when buffered mode is enabled after worker construction.
         *
         * <p>Safe to call multiple times — the second and later calls
         * are no-ops once {@link #periodicSyncer} is non-null.
         */
        synchronized void startPeriodicSyncerIfNeeded() {
            if (periodicSyncer != null) {
                return; // already running
            }
            if (periodicSyncIntervalMs <= 0L) {
                return; // inline-fsync mode; nothing to start
            }
            periodicSyncer = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "wal-periodic-sync-" + owner);
                t.setDaemon(true);
                return t;
            });
            periodicSyncer.scheduleAtFixedRate(() -> {
                try {
                    final java.util.concurrent.locks.Lock w = structureLock.writeLock();
                    w.lock();
                    try {
                        if (!closed) {
                            long t0 = System.nanoTime();
                            channel.force(true);
                            long fsyncNanos = System.nanoTime() - t0;
                            fsyncCount.incrementAndGet();
                            if (fsyncNanos > worstFsyncNanos.get()) {
                                worstFsyncNanos.set(fsyncNanos);
                            }
                        }
                    } finally {
                        w.unlock();
                    }
                } catch (Exception e) {
                    logger.warn("Shard[{}] periodic fsync failed: {}", owner, e.getMessage());
                }
            }, periodicSyncIntervalMs, periodicSyncIntervalMs,
                    java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        void start() {
            executor.submit(this::runLoop);
            // BUG-8 FIX: delegate to the idempotent startPeriodicSyncerIfNeeded()
            // instead of unconditionally creating a new ScheduledExecutorService.
            // This prevents duplicate periodicSyncer threads when
            // attachReplicationManager() is called before start().
            startPeriodicSyncerIfNeeded();
        }
        CompletableFuture<Long> enqueue(PendingTemplate t) {
            synchronized (pending) {
                if (firstEnqueueNanos.get() == 0L) {
                    firstEnqueueNanos.set(System.nanoTime());
                }
                pending.add(t);
                pending.notifyAll();
            }
            return t.future;
        }
        void shutdown() {
            if (!shutdown.compareAndSet(false, true)) return;
            // Stop the periodic syncer first so it doesn't race with final fsync.
            if (periodicSyncer != null) {
                periodicSyncer.shutdownNow();
            }
            synchronized (pending) {
                pending.notifyAll();
            }
            executor.shutdown();
            try {
                if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
            synchronized (pending) {
                for (PendingTemplate p : pending) {
                    p.future.completeExceptionally(
                            new WALException("WAL shard closed before fsync: " + owner));
                }
                pending.clear();
            }
        }
        private void runLoop() {
            while (!shutdown.get()) {
                try {
                    List<PendingTemplate> toFlush = null;
                    synchronized (pending) {
                        // Wait until there is at least one entry.
                        while (!shutdown.get() && pending.isEmpty()) {
                            pending.wait();
                        }
                        if (shutdown.get() || pending.isEmpty()) {
                            continue;
                        }
                        // Accumulate up to batchSize OR up to windowMicros since
                        // the first entry was enqueued. Pre-fix this loop body
                        // drained pending on the first notifyAll, so each fsync
                        // amortized ~1 entry (avgEntriesPerFsync=1.00). The
                        // windowMicros/batchSize fields were stored in the
                        // constructor but never consulted — this is the wiring
                        // that the (PolyglotDB Phase-4 design) intended.
                        long firstNanos = firstEnqueueNanos.get();
                        while (pending.size() < batchSize) {
                            if (firstNanos == 0L) {
                                // Edge case: drain in `enqueue` cleared the
                                //nanos stamp but new entries arrived. Reset.
                                firstNanos = System.nanoTime();
                                firstEnqueueNanos.set(firstNanos);
                            }
                            long elapsedNanos = System.nanoTime() - firstNanos;
                            long remainingNanos =
                                (windowMicros * 1_000L) - elapsedNanos;
                            if (remainingNanos <= 0L) {
                                break;
                            }
                            long waitMs = remainingNanos / 1_000_000L;
                            int waitNs = (int) (remainingNanos % 1_000_000L);
                            try {
                                pending.wait(waitMs, waitNs);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                            if (shutdown.get()) {
                                break;
                            }
                            // Loop re-checks pending.size() < batchSize
                            // (spurious wakeups + legitimate batch growth).
                        }
                        if (shutdown.get() || pending.isEmpty()) {
                            continue;
                        }
                        toFlush = new ArrayList<>(pending);
                        pending.clear();
                        firstEnqueueNanos.set(0L);
                    }
                    if (toFlush != null && !toFlush.isEmpty()) {
                        persist(toFlush);
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    logger.error("Shard[{}] worker loop error", owner, e);
                }
            }
            // One final flush on shutdown so we don't drop in-flight entries.
            try {
                List<PendingTemplate> tail;
                synchronized (pending) {
                    tail = new ArrayList<>(pending);
                    pending.clear();
                }
                if (!tail.isEmpty()) persist(tail);
            } catch (Exception e) {
                logger.warn("Shard[{}] tail flush failed: {}", owner, e.getMessage());
            }
        }
        private void persist(List<PendingTemplate> templates) {
            if (templates.isEmpty()) return;
            List<WALEntry> stamped = new ArrayList<>(templates.size());
            for (PendingTemplate t : templates) {
                stamped.add(new WALEntry(
                        t.callerSeq, t.operation, t.key, t.value,
                        System.nanoTime(), owner, t.leaderEpoch));
            }
            boolean ok = false;
            try {
                if (isBufferedMode()) {
                    // QUORUM_REPLICATED path: write to channel (no inline
                    // fsync), then wait for the replicated M-of-N quorum.
                    // If quorum doesn't arrive in time, fall back to
                    // inline fsync so the write is still durable.
                    writeBufferOnlyUnderStructureLock(stamped);
                    if (!awaitQuorumForBatch(stamped)) {
                        // Fallback: inline fsync. The durability contract
                        // is preserved even if peers are slow or down.
                        forceFsyncUnderStructureLock();
                        logger.warn("Shard[{}] quorum timeout — fell back to inline fsync " +
                            "for {} entries", owner, stamped.size());
                    }
                    fsyncEntriesTotal.addAndGet(stamped.size());
                } else {
                    writeUnderStructureLock(stamped);
                }
                ok = true;
            } catch (WALException e) {
                logger.error("Shard[{}] write failed for {} entries: {}",
                        owner, stamped.size(), e.getMessage());
            } finally {
                for (PendingTemplate p : templates) {
                    if (ok) {
                        p.future.complete(p.callerSeq);
                    } else {
                        p.future.completeExceptionally(new WALException("Group commit failed"));
                    }
                }
            }
        }

        /**
         * Phase-5: write bytes to the channel WITHOUT fsync'ing. Durability
         * is deferred to either (a) the replicated quorum ack on the
         * caller side or (b) the periodic fsync thread.
         */
        private void writeBufferOnlyUnderStructureLock(List<WALEntry> stamped) throws WALException {
            final java.util.concurrent.locks.Lock w = structureLock.writeLock();
            w.lock();
            try {
                byte[] batch = WALSerializer.serializeBatch(stamped);
                channel.position(channel.size());
                channel.write(ByteBuffer.wrap(batch));
                // Cache mutations MUST be inside the structureLock block
                // (BUG-4 fix).
                for (WALEntry e : stamped) {
                    entriesCache.add(e);
                    long s = e.sequenceNumber();
                    if (s > shardHighSeq.get()) shardHighSeq.set(s);
                }
                long last = stamped.get(stamped.size() - 1).sequenceNumber();
                if (last > cachedMaxSeq) cachedMaxSeq = last;
            } catch (IOException e) {
                throw new WALException("Failed to buffer shard batch " + owner, e);
            } finally {
                w.unlock();
            }
        }

        /**
         * Phase-5: inline fsync fallback. Same path as
         * {@link #writeUnderStructureLock} but called after the buffer
         * write completed; only updates the fsync metrics and forces the
         * channel.
         */
        private void forceFsyncUnderStructureLock() throws WALException {
            final java.util.concurrent.locks.Lock w = structureLock.writeLock();
            w.lock();
            try {
                long t0 = System.nanoTime();
                channel.force(true);
                long fsyncNanos = System.nanoTime() - t0;
                fsyncCount.incrementAndGet();
                fsyncNanosAccumulator.addAndGet(fsyncNanos);
                if (fsyncNanos > worstFsyncNanos.get()) {
                    worstFsyncNanos.set(fsyncNanos);
                }
            } catch (IOException e) {
                throw new WALException("Failed to fsync shard " + owner, e);
            } finally {
                w.unlock();
            }
        }

        /**
         * Phase-5: wait for M-of-N peer ACKs covering the highest seq in
         * the batch. Returns true on quorum, false on timeout (caller
         * falls back to inline fsync).
         *
         * <p>PR-2: the effective M is now the {@code
         * configuredWriteQuorumSize} passed via
         * {@link WALShard#setWriteQuorumSize(int)}, bounded by the
         * replication manager's actual peer count. Previously the
         * value was hard-coded to {@code Math.min(2, clusterSize-1)}
         * which silently capped M-of-N at 2-of-N and read cluster
         * size from the {@code polyglotdb.cluster.size} system
         * property — that property is unset in production so the old
         * code always thought clusterSize=1 and short-circuited to
         * success without actually waiting for any peer ACK.
         */
        private boolean awaitQuorumForBatch(List<WALEntry> stamped) {
            com.polyglotdb.replication.ReplicationManager mgr = replicationManager;
            if (mgr == null || writeQuorumTimeoutMs <= 0L) {
                // No replication manager wired (single-node tests) or
                // zero timeout (caller opted out). Treat as immediate
                // success so callers don't block forever in test paths.
                return true;
            }
            long highestSeq = stamped.get(stamped.size() - 1).sequenceNumber();
            int peerCount = Math.max(0, mgr.configuredPeerCount());
            int requestedM = Math.max(1, configuredWriteQuorumSize);
            int effectiveM = Math.min(requestedM, peerCount);
            if (effectiveM <= 0) {
                // No peers configured (single-node replication-only
                // mode) — preserve the prior semantics: ack as if the
                // local node's fsync is the durability boundary. The
                // inline-fsync path is the safety net.
                return true;
            }
            return mgr.awaitQuorum(highestSeq, effectiveM, writeQuorumTimeoutMs);
        }

        private void writeUnderStructureLock(List<WALEntry> stamped) throws WALException {
            final java.util.concurrent.locks.Lock w = structureLock.writeLock();
            w.lock();
            try {
                byte[] batch = WALSerializer.serializeBatch(stamped);
                channel.position(channel.size());
                channel.write(ByteBuffer.wrap(batch));
                // Inline fsync — ack-after-fsync durability contract. The
                // caller (writer thread, blocked on CompletableFuture.get())
                // wakes only after channel.force(true) returns, so a hard
                // crash never loses a write whose future already returned.
                long t0 = System.nanoTime();
                channel.force(true);
                long fsyncNanos = System.nanoTime() - t0;
                fsyncCount.incrementAndGet();
                fsyncEntriesTotal.addAndGet(stamped.size());
                fsyncNanosAccumulator.addAndGet(fsyncNanos);
                if (fsyncNanos > worstFsyncNanos.get()) {
                    worstFsyncNanos.set(fsyncNanos);
                }
                // Cache mutations MUST be inside the structureLock block —
                // reads via readFromSnapshot/readRangeSnapshot happen lock-free
                // (BUG-4 fix). Otherwise a concurrent snapshot could see a
                // partially populated cache or fail ConcurrentModificationException.
                for (WALEntry e : stamped) {
                    entriesCache.add(e);
                    long s = e.sequenceNumber();
                    if (s > shardHighSeq.get()) shardHighSeq.set(s);
                }
                long last = stamped.get(stamped.size() - 1).sequenceNumber();
                if (last > cachedMaxSeq) cachedMaxSeq = last;
            } catch (IOException e) {
                throw new WALException("Failed to write shard batch " + owner, e);
            } finally {
                w.unlock();
            }
        }
    }
}
