package com.polyglotdb.wal;

import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import com.polyglotdb.core.OperationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

public class WAL implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WAL.class);
    private static final long MAX_BATCH_SIZE = 100 * 1024 * 1024;

    /**
     * Default group-commit window (microseconds). Mode selectors default to
     * {@code ASYNC_GROUP_COMMIT} on the writer's hot path; the contained batch
     * fsyncs here OR at the batch-size cap, whichever fires first.
     */
    public static final long DEFAULT_GROUP_COMMIT_WINDOW_MICROS = 2_000L;

    /**
     * Default group-commit batch cap. When the in-flight queue reaches this
     * many entries, fsync fires immediately rather than waiting for the
     * window.
     */
    public static final int DEFAULT_GROUP_COMMIT_BATCH_SIZE = 1000;

    private final Path walPath;
    private final Path checkpointPath;
    private final FileChannel channel;
    private final String localNodeId;
    private volatile boolean closed = false;
    private int detectedVersion = WALSerializer.WAL_VERSION;

    /**
     * Read/write lock separating {@link #appendBatch(java.util.List)} (write
     * path) and any concurrent reader/observer ({@link WALTruncator},
     * replication push loop, snapshot transfer). All mutable-data methods
     * that need a coherent snapshot must use {@link #runUnderAppendLock} or
     * {@link #runUnderTruncateLock}.
     *
     * <p>The lock is acquired by the truncator in PR-3 to serialise
     * truncate-vs-append so a window between {@code readAll} (to compute
     * the keep-set) and {@code Files.move(ATOMIC_MOVE)} (to publish the
     * truncated file) cannot lose entries.
     */
    private final java.util.concurrent.locks.ReadWriteLock structureLock =
        new java.util.concurrent.locks.ReentrantReadWriteLock();

    private final List<WALEntry> entriesCache = new ArrayList<>();
    private final Map<String, Long> lastSeenPerSource = new HashMap<>();

    /**
     * Optional publication bus. Set via {@link #setAppendBus(WALAppendBus)}
     * after construction. The bus is invoked synchronously after each
     * batch fsync.
     */
    private volatile WALAppendBus appendBus = null;

    /**
     * Optional mode selector. When supplied, the {@link #appendAsync(...)}
     * family consults {@link WalModeSelector#determine()} on every call
     * and dispatches to either the per-write fsync path or the
     * group-commit fsync path. When {@code null}, all async appends go
     * through group commit (the default for single-node).
     */
    private volatile WalModeSelector modeSelector = null;

    /**
     * Optional override of the runtime mode. When non-{@code null}, all
     * async appends use this mode regardless of {@link #modeSelector}.
     * Used by tests and operators who want to pin a mode at WAL
     * construction without configuring the selector.
     */
    private volatile WalMode pinnedMode = null;

    /**
     * Background scheduler that group-fsyncs the in-flight queue.
     * Lazily created on the first {@link #appendAsync(...)} call so
     * single-threaded unit tests don't pay the scheduler cost.
     */
    private final java.util.concurrent.atomic.AtomicReference<GroupCommitWorker>
        groupCommitWorker = new java.util.concurrent.atomic.AtomicReference<>();

    /**
     * Default constructor for single-node / test usage.
     * Uses "local" as the default nodeId.
     */
    public WAL(Path walPath) throws WALException {
        this(walPath, "local");
    }

    /**
     * Constructor with explicit nodeId for replication mode.
     */
    public WAL(Path walPath, String localNodeId) throws WALException {
        this.walPath = walPath;
        this.checkpointPath = walPath.resolveSibling("checkpoint");
        this.localNodeId = localNodeId;

        try {
            Files.createDirectories(walPath.getParent());

            this.channel = FileChannel.open(
                walPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.READ
            );

            if (channel.size() == 0) {
                writeV3Header();
            } else {
                validateHeader();
            }

            readAll();

            logger.info("WAL opened at: {} localNodeId={} entries={} sources={}",
                walPath, localNodeId, entriesCache.size(), lastSeenPerSource.size());

        } catch (IOException e) {
            throw new WALException("Failed to open WAL at: " + walPath, e);
        }
    }

    private void writeV3Header() throws IOException {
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
                throw new WALException("Invalid or missing WAL header");
            }
            headerBuf.flip();
            if (!WALSerializer.validateFileHeader(headerBuf)) {
                throw new WALException("Invalid or missing WAL header");
            }
            // Rewind to read the version byte for deserializer dispatch
            headerBuf.position(0);
            this.detectedVersion = WALSerializer.readFileVersion(headerBuf);
        } catch (WALException e) {
            throw e;
        } catch (IOException e) {
            throw new WALException("Failed to validate WAL header", e);
        }
    }

    public synchronized long append(OperationType operation,
                                    String key,
                                    byte[] value) throws WALException {
        return append(operation, com.polyglotdb.coordinator.subscribe
                .WALAppendBus.Origin.ALL, key, value, WALEntry.DEFAULT_EPOCH);
    }

    /**
     * Variants of {@link #append(OperationType, String, byte[])} that stamp
     * the {@link com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin}
     * so listeners can filter.
     */
    public synchronized long append(OperationType operation,
                                    com.polyglotdb.coordinator.subscribe
                                            .WALAppendBus.Origin origin,
                                    String key,
                                    byte[] value) throws WALException {
        return append(operation, origin, key, value, WALEntry.DEFAULT_EPOCH);
    }

    /**
     * Append a single entry stamped with the supplied {@code leaderEpoch}.
     * Phase-2 hybrid writes thread the lease epoch through this method
     * so the durable WAL record carries the same fence the in-memory
     * index carries.
     */
    public synchronized long append(OperationType operation,
                                    com.polyglotdb.coordinator.subscribe
                                            .WALAppendBus.Origin origin,
                                    String key,
                                    byte[] value,
                                    long leaderEpoch) throws WALException {
        checkNotClosed();
        if (origin == null) {
            origin = com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.ALL;
        }
        if (leaderEpoch < 0L) {
            throw new IllegalArgumentException("leaderEpoch cannot be negative");
        }

        long seq = getNextSequence();
        WALEntry entry = new WALEntry(
            seq,
            operation,
            key,
            value,
            System.nanoTime(),
            localNodeId,
            leaderEpoch
        );

        appendBatch(List.of(entry), origin);
        return seq;
    }

    // =====================================================================
    // Async-appender API (Phase-1, group-commit + sync fallback).
    //
    // The synchronous {@link #append(...)} family above continues to do
    // per-write fsync inside the calling thread. The async family below
    // dispatches based on the active {@link WalMode}:
    //
    //   ASYNC_GROUP_COMMIT: append returns a CompletableFuture that
    //     completes after the containing group-fsync flushes. Multiple
    //     concurrent appenders share one fsync — the "ack after fsync"
    //     contract is preserved per individual caller, but throughput
    //     climbs by orders of magnitude on multi-writer workloads.
    //
    //   SYNCHRONOUS: the future completes only after a per-write fsync
    //     has run. Same durability as the legacy synchronous path, but
    //     exposes the awaiting semantics that {@code WriteCoordinator}
    //     uses to drive post-commit work via {@code thenApply}.
    //
    // Callers SHOULD use {@code appendAsync} on hot paths; the
    // {@code WriteCoordinator} constructor accepts an optional
    // {@link WalModeSelector} so hybrid mode can flip between ASYNC
    // (high-confidence leader) and SYNCHRONOUS (lease-uncertain leader).
    // =====================================================================

    /**
     * Attach a mode selector. After this call, every subsequent
     * {@code appendAsync} consults the selector at call time.
     */
    public void setModeSelector(WalModeSelector selector) {
        this.modeSelector = selector;
        logger.info("WAL mode selector attached");
    }

    /**
     * Pin a specific mode for testing or operator override. Bypasses the
     * selector if non-null. Pass {@code null} to clear the pin and defer
     * to the selector (or the default mode).
     */
    public void pinMode(WalMode mode) {
        this.pinnedMode = mode;
        logger.info("WAL mode pinned to {}", mode);
    }

    /**
     * Variant of {@link #append(OperationType, WALAppendBus.Origin, String, byte[], long)}
     * returning a future resolved after the group's fsync. Honoured by
     * callers that have wired a {@link WalModeSelector}; absent one, this
     * routes through {@link WalMode#ASYNC_GROUP_COMMIT} (the safe default).
     *
     * <p>Sequence numbers are assigned inside the worker at the moment the
     * batch lands in the WAL. The caller sees the assigned seq in the
     * returned future only after fsync; until then the seq is unknown.
     */
    public CompletableFuture<Long> appendAsync(OperationType operation,
                                               WALAppendBus.Origin origin,
                                               String key,
                                               byte[] value,
                                               long leaderEpoch) {
        checkNotClosed();
        if (origin == null) {
            origin = WALAppendBus.Origin.ALL;
        }
        if (leaderEpoch < 0L) {
            throw new IllegalArgumentException("leaderEpoch cannot be negative");
        }

        WalMode effective = resolveMode();
        if (effective == WalMode.SYNCHRONOUS) {
            // Per-write fsync path — preserves legacy semantics; the
            // returned future resolves only after the fsync of THIS entry.
            CompletableFuture<Long> fut = new CompletableFuture<>();
            try {
                long seq;
                synchronized (this) {
                    seq = getNextSequence();
                    WALEntry entry = new WALEntry(seq, operation, key, value,
                        System.nanoTime(), localNodeId, leaderEpoch);
                    appendBatch(List.of(entry), origin);
                }
                fut.complete(seq);
            } catch (WALException e) {
                fut.completeExceptionally(e);
            }
            return fut;
        }

        // ASYNC_GROUP_COMMIT: the worker owns both sequence allocation
        // (inside the persist monitor) and persistence. The pending
        // entry holds an UNSTAMPED WALEntry template; seqs are assigned
        // only when the batch lands in the WAL.
        GroupCommitWorker worker = groupCommitWorker.get();
        if (worker == null) {
            worker = groupCommitWorker.updateAndGet(prev -> {
                if (prev != null) return prev;
                GroupCommitWorker created = new GroupCommitWorker(
                    DEFAULT_GROUP_COMMIT_WINDOW_MICROS,
                    DEFAULT_GROUP_COMMIT_BATCH_SIZE);
                created.start();
                return created;
            });
            // Race: another thread may have created first; if so, close ours.
            if (groupCommitWorker.get() != worker) {
                worker.shutdown();
            }
        }
        GroupCommitWorker.PendingTemplate template =
            new GroupCommitWorker.PendingTemplate(
                operation, origin, key, value, leaderEpoch);
        return worker.enqueue(template);
    }

    /**
     * Resolve the runtime mode: explicit pin first, then selector, then
     * default (=ASYNC_GROUP_COMMIT for single-node, AUTO with default
     * selector picking sync for hybrid).
     */
    private WalMode resolveMode() {
        if (pinnedMode != null && pinnedMode != WalMode.AUTO) {
            return pinnedMode;
        }
        WalModeSelector selector = this.modeSelector;
        if (selector != null) {
            WalMode m = selector.determine();
            if (m == WalMode.AUTO) {
                return WalMode.ASYNC_GROUP_COMMIT;
            }
            return m;
        }
        return WalMode.ASYNC_GROUP_COMMIT;
    }

    public synchronized void appendBatch(List<WALEntry> entries) throws WALException {
        appendBatch(entries, com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.ALL);
    }

    /**
     * Like {@link #appendBatch(java.util.List)} but tags the listener
     * publication origin. PR-8 introduced this so
     * {@link com.polyglotdb.replication.ReplicationManagerImpl} can flag
     * replicated pushes and {@link com.polyglotdb.coordinator.WriteCoordinator}
     * can flag locally-originated writes.
     */
    public synchronized void appendBatch(List<WALEntry> entries,
                                        com.polyglotdb.coordinator.subscribe
                                                .WALAppendBus.Origin origin)
                                        throws WALException {
        checkNotClosed();
        if (entries == null || entries.isEmpty()) return;

        // Guard against absurd batch sizes BEFORE we measure and write.
        // Without this a single 100+ MiB entry could OOM the heap during
        // serialization; downstream peer-side validation in
        // {@code BinaryMessage.validateFrame} would reject the frame but
        // only after paying the producer-side memory cost.
        int payloadSize = WALSerializer.calculatePayloadSize(entries);
        if (payloadSize > MAX_BATCH_SIZE) {
            throw new WALException(
                "Batch too large: payloadSize=" + payloadSize
                + " bytes exceeds MAX_BATCH_SIZE=" + MAX_BATCH_SIZE
                + " (limit individual entries consumer-side; "
                + "this is a hard wire format cap)");
        }

        // Acquire the write lock so concurrent truncators (which take the
        // write lock themselves via {@link #runUnderTruncateLock}) cannot
        // take a snapshot just before our fsync and overwrite the file.
        // The instance monitor is still acquired so concurrent appenders
        // serialise on the per-WAL ordering too — this is not an extra
        // source of contention: the locking is in fact narrower than the
        // monitor because readers (snapshot consumers) intentionally do NOT
        // call this method.
        final java.util.concurrent.locks.Lock w = structureLock.writeLock();
        w.lock();
        try {
            appendBatchInternal(entries);
        } finally {
            w.unlock();
        }

        // Outside the lock: publish to the bus tagged with origin.
        WALAppendBus bus = this.appendBus;
        if (bus != null) {
            bus.publish(origin, entries);
        }
    }

    /**
     * Implementation body of {@link #appendBatch(java.util.List)}; runs
     * under the structure lock so concurrent truncators cannot race the
     * snapshot+rename dance.
     */
    private void appendBatchInternal(List<WALEntry> entries) throws WALException {

        // --- Duplicate / overlap trimming -----------------------------------
        // Find how many leading entries are already applied so we can skip
        // them instead of throwing a monotonicity error on re-delivery.
        String sourceId   = entries.get(0).sourceNodeId();
        long   walLastSeq = lastSeenPerSource.getOrDefault(sourceId, 0L);
        long   batchFirst = entries.get(0).sequenceNumber();

        if (batchFirst <= walLastSeq) {
            long overlap = walLastSeq - batchFirst + 1;
            if (overlap >= entries.size()) {
                // Entire batch already applied — silently ignore (idempotent).
                logger.debug("DUPLICATE_BATCH source={} batchFirst={} walLast={} — skipped",
                        sourceId, batchFirst, walLastSeq);
                return;
            }
            // Partial overlap — trim the already-applied prefix.
            entries = entries.subList((int) overlap, entries.size());
            logger.debug("PARTIAL_OVERLAP source={} trimmed {} entries, resuming seq={}",
                    sourceId, overlap, entries.get(0).sequenceNumber());
        }

        // --- Monotonicity check on the (trimmed) batch ----------------------
        Map<String, Long> tempLastSeen = new HashMap<>(lastSeenPerSource);
        for (WALEntry entry : entries) {
            String src     = entry.sourceNodeId();
            long   lastSeq = tempLastSeen.getOrDefault(src, 0L);
            if (entry.sequenceNumber() != lastSeq + 1) {
                throw new IllegalArgumentException(
                    "Monotonicity violation for " + src +
                    ": expected " + (lastSeq + 1) +
                    ", got " + entry.sequenceNumber()
                );
            }
            tempLastSeen.put(src, entry.sequenceNumber());
        }

        // --- Persist --------------------------------------------------------
        byte[] batch = WALSerializer.serializeBatch(entries);
        try {
            channel.position(channel.size());
            channel.write(ByteBuffer.wrap(batch));
            channel.force(true);
        } catch (IOException e) {
            throw new WALException("Failed to write batch", e);
        }

        for (WALEntry entry : entries) {
            entriesCache.add(entry);
            lastSeenPerSource.put(entry.sourceNodeId(), entry.sequenceNumber());
        }

        // NB: bus publication moved to the public {@link #appendBatch(List)}
        // overloads so callers can pass an {@link Origin} tag. We do NOT
        // publish here so a unit test that exercises appendBatchInternal
        // does not double-fire listeners.

        logger.debug("Appended batch of {} entries, lastSeenPerSource={}",
                entries.size(), lastSeenPerSource);
    }

    /**
     * Attach (or replace) the publication bus for this WAL. Pass
     * {@code null} to disable publication. The setter is volatile-safe
     * so it is publish to other threads via {@code volatile} semantics
     * without an outer lock.
     */
    public void setAppendBus(WALAppendBus bus) {
        this.appendBus = bus;
    }

    /**
     * Run a chunk-of-work that needs the structure-level exclusive lock —
     * currently only used by {@link com.polyglotdb.replication.log.WALTruncator}.
     * While the supplier executes, no other thread can call
     * {@link #appendBatch(java.util.List)}, ensuring the truncation
     * snapshot fully represents the on-disk state at the moment the
     * supplier starts, and the supplier's writes to the cache (e.g.
     * bumping {@code lastTruncatedSeq}) are visible to subsequent
     * appenders.
     *
     * <p>The supplier MUST catch its own runtime exceptions if it
     * wants them visible to the caller. The lock is always released.
     */
    public <T> T runUnderTruncateLock(java.util.function.Supplier<T> work) {
        final java.util.concurrent.locks.Lock w = structureLock.writeLock();
        w.lock();
        try {
            return work.get();
        } finally {
            w.unlock();
        }
    }

    /**
     * Convenience variant of {@link #runUnderTruncateLock(java.util.function.Supplier)}
     * for work that does not return a value.
     */
    public void runUnderTruncateLock(Runnable work) {
        runUnderTruncateLock(() -> { work.run(); return null; });
    }

    /**
     * Convenience accessor — used by the truncator to know whether the WAL
     * has been closed. Tests can drive a race that would otherwise take the
     * full lock just to discover the WAL is gone.
     */
    public boolean isClosed() {
        return closed;
    }

    private synchronized long getNextSequence() {
        return lastSeenPerSource.getOrDefault(localNodeId, 0L) + 1;
    }

    public synchronized void sync() throws WALException {
        checkNotClosed();
        try {
            channel.force(true);
        } catch (IOException e) {
            throw new WALException("Failed to sync WAL", e);
        }
    }

    public synchronized List<WALEntry> readAll() throws WALException {
        // Build into local lists first; only swap onto the instance fields
        // when the entire replay finishes successfully. This guarantees a
        // mid-loop exception (e.g. CRC mismatch, malformed payload) cannot
        // leave the in-memory WAL state empty and trigger spurious "first
        // entry from this source" semantics in ReplicationManagerImpl.
        List<WALEntry> newEntries = new ArrayList<>();
        Map<String, Long> newLastSeen = new HashMap<>();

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
                    logger.warn("Batch CRC mismatch at entry {} - stopping recovery",
                        newEntries.size());
                    break;
                }

                List<WALEntry> batch = WALSerializer.deserializePayload(payloadBytes, detectedVersion);
                for (WALEntry entry : batch) {
                    newEntries.add(entry);
                    newLastSeen.merge(entry.sourceNodeId(), entry.sequenceNumber(),
                        Math::max);
                }
            }
        } catch (IOException | RuntimeException e) {
            String detail = (e instanceof IOException)
                ? "I/O error during WAL replay"
                : "Unexpected error during WAL replay";
            logger.warn(detail + ": {}", e.getMessage());
            // Fall through to commit whatever was decoded so far — the WAL
            // can be deserialised up to the corruption boundary, and the
            // window is preserved.
            if (!(e instanceof IOException)) {
                throw new WALException(detail, e);
            }
        }

        // Atomic swap: only NOW do we replace the in-memory state. If the
        // caller reached this line, the cache holds everything we could
        // read until the first corrupt batch (if any) — the same knowledge
        // the previous in-place implementation had on success, but on
        // failure we keep the partial state instead of an empty cache.
        entriesCache.clear();
        entriesCache.addAll(newEntries);
        lastSeenPerSource.clear();
        lastSeenPerSource.putAll(newLastSeen);

        logger.info("WAL recovery complete: {} entries, {} sources, lastSeenPerSource={}",
            entriesCache.size(), lastSeenPerSource.size(), lastSeenPerSource);

        return Collections.unmodifiableList(entriesCache);
    }

    public synchronized List<WALEntry> readFrom(long fromSequence) {
        List<WALEntry> result = new ArrayList<>();
        for (WALEntry entry : entriesCache) {
            if (entry.sequenceNumber() >= fromSequence) {
                result.add(entry);
            }
        }
        return result;
    }

    /**
     * Stream the post-checkpoint WAL entries to a chunk consumer in batches
     * of at most {@code chunkSize}. Bounded memory usage — the entire backlog
     * is never materialized into a single list.
     *
     * <p>This is intended for rehydration paths that must process large WAL
     * backlogs without spiking heap usage.
     *
     * <p>If {@code fromSequence < 0}, the iteration starts at sequence 0.
     * The consumer may be invoked 0..N times with the empty list — implementations
     * must tolerate an empty final invocation if they want to know the boundary.
     *
     * <p>Order matches {@link #readFrom(long)} (cache iteration order).
     *
     * @param fromSequence  first sequence number to include (inclusive)
     * @param chunkSize     maximum entries per chunk (≥ 1)
     * @param consumer      invoked once per non-empty chunk; never receives null
     * @return number of entries delivered in total
     */
    public synchronized long drainFrom(long fromSequence,
                                       int chunkSize,
                                       java.util.function.Consumer<List<WALEntry>> consumer) {
        if (chunkSize < 1) {
            throw new IllegalArgumentException("chunkSize must be >= 1, got " + chunkSize);
        }
        long delivered = 0;
        List<WALEntry> chunk = new ArrayList<>(chunkSize);
        for (WALEntry entry : entriesCache) {
            if (entry.sequenceNumber() < fromSequence) continue;
            chunk.add(entry);
            if (chunk.size() >= chunkSize) {
                consumer.accept(chunk);
                delivered += chunk.size();
                chunk = new ArrayList<>(chunkSize);
            }
        }
        if (!chunk.isEmpty()) {
            consumer.accept(chunk);
            delivered += chunk.size();
        }
        return delivered;
    }

    public synchronized List<WALEntry> readRange(String sourceId,
                                                  long fromSeq,
                                                  int limit) {
        List<WALEntry> result = new ArrayList<>(limit);
        for (WALEntry entry : entriesCache) {
            if (!entry.sourceNodeId().equals(sourceId)) continue;
            if (entry.sequenceNumber() < fromSeq) continue;
            result.add(entry);
            if (result.size() == limit) break;
        }
        return result;
    }

    public synchronized void markCheckpoint(long confirmedSequence) throws WALException {
        try {
            Path tmp = checkpointPath.resolveSibling("checkpoint.tmp");
            // PRE-PR-9: use a versioned, CRC-protected payload so a torn
            // write does not silently return 0 from {@link #readCheckpoint}.
            // The format is:
            //   "version=1\x01seq=<long>\x01len=<hex crc-len>\x01crc=<hex8>\n"
            //
            // Backward-compat: a plain-integer file (legacy) still parses
            // because we attempt strict-format first, then fall back.
            String seqStr = String.valueOf(confirmedSequence);
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            String head = "version=1\u0001seq=" + seqStr + "\u0001len=" + seqStr.length() + "\u0001crc=";
            byte[] headBytes = head.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            crc.update(headBytes);
            byte[] tailBytes = String.format("%08x%n", (int) crc.getValue())
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] payload = new byte[headBytes.length + tailBytes.length];
            System.arraycopy(headBytes, 0, payload, 0, headBytes.length);
            System.arraycopy(tailBytes, 0, payload, headBytes.length, tailBytes.length);

            Files.write(tmp, payload);
            // fsync the parent dir's metadata change to make the rename durable
            // — Phase-4 invariant I10 mandates an atomic timeline of "either
            // the old checkpoint or the new one".
            try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "rw")) {
                raf.getFD().sync();
            }
            Files.move(tmp, checkpointPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            logger.debug("Checkpoint written at sequence: {}", confirmedSequence);
        } catch (IOException e) {
            throw new WALException("Failed to write checkpoint", e);
        }
    }

    public synchronized long readCheckpoint() {
        try {
            if (!Files.exists(checkpointPath)) {
                return 0L;
            }
            try (RandomAccessFile raf = new RandomAccessFile(checkpointPath.toFile(), "r")) {
                long len = raf.length();
                if (len <= 0 || len > 256) return 0L;
                byte[] data = new byte[(int) len];
                raf.readFully(data);
                String content = new String(data, java.nio.charset.StandardCharsets.UTF_8).trim();
                // Compatibility ladder: strict-format → legacy plain integer.
                if (content.startsWith("version=1\u0001seq=")) {
                    Long parsed = tryParseCheckpointStrictContent(content);
                    if (parsed != null) return parsed;
                    return 0L;
                }
                try {
                    return Long.parseLong(content);
                } catch (NumberFormatException nfe) {
                    logger.warn("Unparseable legacy checkpoint: {}", nfe.getMessage());
                    return 0L;
                }
            }
        } catch (IOException e) {
            logger.warn("Could not read checkpoint: {}", e.getMessage());
        }
        return 0L;
    }

    /**
     * Strict-format parser for the {@code version=1} checkpoint payload.
     * Returns the seq on success; {@code null} if the payload is corrupt
     * (caller falls back to 0 rather than throwing).
     */
    private static Long tryParseCheckpointStrictContent(String content) {
        try {
            String headTail = "\u0001crc=";
            int idx = content.indexOf(headTail);
            if (idx < 0) return null;
            String head = content.substring(0, idx + headTail.length());
            String tail = content.substring(idx + headTail.length()).trim();
            // Find the crc's hex (last token).
            int tokEnd = tail.length();
            int tokStart = tail.lastIndexOf(' ', tokEnd - 1);
            if (tokStart < 0) tokStart = 0;
            String crcHex = tail.substring(tokStart).trim();
            if (crcHex.length() != 8) return null;
            int expected;
            try {
                expected = Integer.parseUnsignedInt(crcHex, 16);
            } catch (NumberFormatException nfe) {
                return null;
            }
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            crc.update(head.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            if (((int) crc.getValue()) != expected) {
                return null;
            }
            // Parse seq= from the head section
            int seqStart = head.indexOf("seq=");
            if (seqStart < 0) return null;
            String rest = head.substring(seqStart + "seq=".length());
            int seqEnd = rest.indexOf('\u0001');
            if (seqEnd < 0) return null;
            return Long.parseLong(rest.substring(0, seqEnd));
        } catch (Exception e) {
            return null;
        }
    }

    public synchronized long getCurrentSequence() {
        return lastSeenPerSource.getOrDefault(localNodeId, 0L);
    }

    public synchronized long getCurrentSequence(String sourceId) {
        return lastSeenPerSource.getOrDefault(sourceId, 0L);
    }

    public Path getWalPath() {
        return walPath;
    }

    /**
     * Returns the node ID this WAL was constructed with — every locally-
     * appended entry carries this {@code sourceNodeId} on disk and in the
     * in-memory index. Hybrid mode uses the real cluster node ID;
     * Phase-1 single-node defaults to {@code "local"}.
     */
    public String localNodeId() {
        return localNodeId;
    }

    /**
     * Returns the sequence number of the oldest entry still retained in the
     * WAL cache. This is the floor for safe WAL reads — entries below this
     * sequence may have been truncated.
     *
     * <p>Used by the WAL truncator to determine safe truncation boundaries.
     * Returns {@code 0L} when the WAL cache is empty.
     *
     * @return the minimum sequence number in the cache, or 0 if cache is empty
     */
    public synchronized long minAvailableSeq() {
        if (entriesCache.isEmpty()) return 0L;
        return entriesCache.get(0).sequenceNumber();
    }

    @Override
    public synchronized void close() throws WALException {
        if (closed) return;
        // Stop the group-commit worker BEFORE we close the file
        // channel. Any in-flight entries get fsynced via the drain step
        // inside GroupCommitWorker.shutdown(); callers that were
        // awaiting those futures still see them complete.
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
            logger.info("WAL closed");
        } catch (IOException e) {
            throw new WALException("Failed to close WAL", e);
        }
    }

    private void checkNotClosed() {
        if (closed) throw new WALException("WAL is closed");
    }

    // =====================================================================
    // GroupCommitWorker — collects concurrent appendAsync calls into a
    // shared batch and runs ONE fsync per batch. Each enqueued entry's
    // returned Future resolves only after THAT batch's fsync completes,
    // so every client still observes "ack-after-fsync".
    //
    // Trigger conditions:
    //   * Time window: rolling deadline of `windowMicros` since the
    //     first entry in the current batch was enqueued.
    //   * Size cap: when `batchSize` entries are pending.
    //   * Explicit drain: shutdown() forces an immediate final fsync.
    //
    // Threading model:
    //   * Single dedicated background thread; serialization is the only
    //     way to keep batches coherent (the WAL itself batches).
    //   * Appenders call enqueue() which adds to a queue + signals the
    //     worker. The worker drains, runs the SAME appendBatch()
    //     path the synchronous code uses (so fsync contract is
    //     identical), then resolves every pending future.
    //   * We hand the original WALEntry to WAL.appendBatch internally so
    //     monotonic-sequence checks, origin tagging, and the bus fire
    //     all run uniformly — no duplicate code paths.
    //
    // Sequence assignment happens inside the persist monitor under
    // WAL's lock; the worker's `PendingTemplate` carries the un-stamped
    // write so the per-thread "alloc a seq, get a unique number" race is
    // impossible.
    // =====================================================================
    private final class GroupCommitWorker {

        /**
         * Un-stamped WAL entry. Holds only the user-provided fields;
         * the sequence number is assigned at persist time so concurrent
         * writers cannot race on seq allocation.
         */
        static final class PendingTemplate {
            final OperationType operation;
            final WALAppendBus.Origin origin;
            final String key;
            final byte[] value;
            final long leaderEpoch;
            final CompletableFuture<Long> future;

            PendingTemplate(OperationType operation,
                            WALAppendBus.Origin origin,
                            String key,
                            byte[] value,
                            long leaderEpoch) {
                this.operation = operation;
                this.origin = origin;
                this.key = key;
                this.value = value;
                this.leaderEpoch = leaderEpoch;
                this.future = new CompletableFuture<>();
            }
        }

        private final long windowMicros;
        private final int batchSize;
        private final ExecutorService executor;
        private final java.util.List<PendingTemplate> pending =
            Collections.synchronizedList(new ArrayList<>());
        private final AtomicBoolean shutdown = new AtomicBoolean(false);
        private final AtomicLong firstEnqueueNanos = new AtomicLong(0L);

        GroupCommitWorker(long windowMicros, int batchSize) {
            this.windowMicros = windowMicros;
            this.batchSize = batchSize;
            this.executor = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "wal-group-commit");
                t.setDaemon(true);
                return t;
            });
        }

        void start() {
            executor.submit(this::runLoop);
        }

        /**
         * Enqueue an entry for group-fsync. Returns a future that
         * completes only after the entire containing batch has been
         * persisted via {@link WAL#appendBatch}. The future carries the
         * assigned seq on success and propagates any WALException thrown
         * by the synchronous path.
         */
        CompletableFuture<Long> enqueue(PendingTemplate template) {
            synchronized (pending) {
                if (firstEnqueueNanos.get() == 0L) {
                    firstEnqueueNanos.set(System.nanoTime());
                }
                pending.add(template);
            }
            // Wake the loop in case the time window hasn't fired yet but
            // a new entry arrived — the loop's `wait` may already be
            // blocked waiting; an explicit drainIfReady on the worker
            // thread is unnecessary because the loop re-checks after
            // wait timeout. We send a notify so a window-limited worker
            // can pre-empt. notifyAll is fine: only the worker thread
            // consumes.
            try {
                synchronized (pending) {
                    pending.notifyAll();
                }
            } catch (RuntimeException ignored) {
                // async runner handles exceptions
            }
            return template.future;
        }

        /**
         * Force-flush the worker: drain whatever is pending, fsync, then
         * close the executor. Pending futures always complete (success
         * or failure). Idempotent.
         */
        void shutdown() {
            if (!shutdown.compareAndSet(false, true)) return;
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
            // Final safety drain — anything still queued (e.g. executor
            // terminated before drain completed) gets completed with a
            // fail-closed exception. We do NOT silently drop because
            // the client is awaiting a future.
            synchronized (pending) {
                for (PendingTemplate p : pending) {
                    p.future.completeExceptionally(
                        new WALException("WAL closed before fsync"));
                }
                pending.clear();
            }
        }

        private void runLoop() {
            while (!shutdown.get()) {
                try {
                    synchronized (pending) {
                        while (!shutdown.get() && pending.isEmpty()) {
                            long waitMs = Math.max(1, windowMicros / 1_000L);
                            pending.wait(waitMs);
                        }
                    }
                    drainIfReady();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    logger.error("GroupCommitWorker loop error", e);
                }
            }
            drainIfReady();
        }

        /**
         * If the pending queue has hit the batch cap, drain immediately.
         */
        private void drainIfReady() {
            List<PendingTemplate> toFlush;
            synchronized (pending) {
                if (pending.isEmpty()) {
                    firstEnqueueNanos.set(0L);
                    return;
                }
                int size = pending.size();
                long elapsedMicros = (System.nanoTime() - firstEnqueueNanos.get()) / 1_000L;
                if (size < batchSize && elapsedMicros < windowMicros) {
                    return;
                }
                toFlush = new ArrayList<>(pending);
                pending.clear();
                firstEnqueueNanos.set(0L);
            }
            persistBatch(toFlush);
        }

        /**
         * Inside the WAL monitor, allocate contiguous sequence numbers
         * for the templates, persist + fsync via the legacy
         * {@link WAL#appendBatch} path, then resolve every pending
         * future.
         */
        private void persistBatch(List<PendingTemplate> templates) {
            if (templates.isEmpty()) return;
            List<WALEntry> stamped = new ArrayList<>(templates.size());
            boolean success = false;
            try {
                synchronized (WAL.this) {
                    // Sequence assignment + persistence MUST happen under
                    // the same monitor; this guarantees monotonicity even
                    // when an external append() caller races the worker.
                    //
                    // We start from the current tip and stamp each
                    // template contiguously. The WAL's appendBatch then
                    // verifies contiguous seqs (it reads the current last
                    // seen per source and trims duplicates), so as long
                    // as our starting point matches the WAL's internal
                    // counter we are safe.
                    long runningSeq = lastSeenPerSource.getOrDefault(localNodeId, 0L);
                    for (PendingTemplate t : templates) {
                        runningSeq++;
                        WALEntry entry = new WALEntry(runningSeq, t.operation,
                            t.key, t.value, System.nanoTime(), localNodeId,
                            t.leaderEpoch);
                        stamped.add(entry);
                    }
                    WAL.this.appendBatch(stamped, WALAppendBus.Origin.LOCAL);
                }
                success = true;
            } catch (WALException e) {
                logger.error("Group-commit fsync failed for {} entries: {}",
                    stamped.size(), e.getMessage());
            } finally {
                for (int i = 0; i < templates.size(); i++) {
                    PendingTemplate p = templates.get(i);
                    if (success && i < stamped.size()) {
                        p.future.complete(stamped.get(i).sequenceNumber());
                    } else {
                        p.future.completeExceptionally(
                            new WALException("Group commit failed"));
                    }
                }
            }
        }
    }
}