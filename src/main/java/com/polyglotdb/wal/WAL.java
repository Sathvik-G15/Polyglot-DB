package com.polyglotdb.wal;

import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Multi-shard Write-Ahead Log coordinator.
 *
 * <p>The WAL is split into N shards (where N is configurable via system
 * property {@code polyglotdb.wal.localShardCount}, default 1 for the
 * single-shard mode). Each shard owns a separate file + fsync worker
 * thread + in-memory cache, so concurrent fsyncs across shards are
 * parallel at the kernel level (independent inodes → independent
 * fsync locks). For the local source, N shards give N× fsync
 * parallelism for write-heavy workloads.
 *
 * <p>External contract: byte-for-byte identical to the legacy
 * single-shard WAL on the API surface (same {@code append}, {@code
 * appendBatch}, {@code readFrom}, {@code readRange}, {@code
 * drainFrom}, {@code markCheckpoint}, {@code readCheckpoint},
 * {@code getCurrentSequence(sourceId)}, {@code minAvailableSeq()}, etc.).
 *
 * <p>On-disk layout: shards live under {@code <walPath parent>/<walPath basename>-shard-<N>.log}.
 * A single-shard WAL keeps the original file path {@code wal.log} for
 * backward compatibility (existing on-disk WALs are loaded as a
 * single shard with no migration).
 *
 * <p>Seq allocation: a single shared {@link AtomicLong} per source-id
 * (lazily created) hands out monotonically-increasing seq numbers to
 * writers. The on-disk bytes within a single shard are NOT necessarily
 * contiguous for the local source (when N>1); the seq numbers RETURNED
 * to callers are still monotonically increasing.
 *
 * <p>Recovery: on construction, each shard opens its file and runs
 * {@code recover()} which loads its entries into its cache. The
 * coordinator's {@code lastSeenPerSource} is the max seq across all
 * shards per source-id, so {@code getCurrentSequence(sourceId)} returns
 * the highest seq ever seen for that source.
 *
 * <p>Durability: ack-after-fsync per write. Each writer's future
 * completes only after the shard it was assigned to fsyncs its bytes.
 * This is identical to the legacy single-shard contract when N=1.
 */
public class WAL implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WAL.class);

    public static final long DEFAULT_GROUP_COMMIT_WINDOW_MICROS =
            Long.getLong("polyglotdb.wal.groupCommitWindowMicros", 100L);
    public static final int DEFAULT_GROUP_COMMIT_BATCH_SIZE =
            Integer.getInteger("polyglotdb.wal.groupCommitBatchSize", 4096);

    /**
     * Phase-5 (QUORUM_REPLICATED): default periodic fsync cadence on the
     * local WAL when running in buffered mode. {@code 0} (default) keeps
     * the ack-after-fsync contract for single-node / inline-fsync mode.
     * Override via {@code -Dpolyglotdb.wal.periodicSyncIntervalMs=N} or
     * by attaching a {@link com.polyglotdb.replication.ReplicationConfig}
     * with a non-zero {@code periodicPeerSyncIntervalMs}.
     */
    public static final long DEFAULT_PERIODIC_SYNC_INTERVAL_MS =
            Long.getLong("polyglotdb.wal.periodicSyncIntervalMs", 0L);

    /**
     * Number of shards for the local source. Default 1 (single-shard,
     * byte-identical to legacy). Override at runtime via
     * {@code -Dpolyglotdb.wal.localShardCount=N}. Each shard gives an
     * independent fsync worker, so N=8 gives ~8× fsync throughput for
     * local writes (capped by the storage backend's fsync latency × N).
     */
    public static final int LOCAL_SHARD_COUNT =
            Integer.getInteger("polyglotdb.wal.localShardCount", 1);

    /** Round-robin counter for local-shard assignment (used only for callers
     * that don't have a stable thread identity, e.g. the synchronous
     * single-write path). Hot async writers are pinned to a shard by
     * thread (see {@link #pickLocalShardByThread}). */
    private final AtomicLong localShardRR = new AtomicLong(0L);

    /** ThreadLocal index into localShards — sticky across calls from
     * the same thread, so a writer's burst lands on one shard's
     * group-commit worker and batches together. */
    private final ThreadLocal<Integer> threadLocalShardIdx = new ThreadLocal<>();

    /** Per-source seq allocator. Lazily created when a new source writes. */
    private final java.util.concurrent.ConcurrentHashMap<String, AtomicLong> nextSeqBySource =
            new java.util.concurrent.ConcurrentHashMap<>();
    /** Per-source "highest seq observed across all shards" (cache mirror). */
    private final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicReference<Long>> lastSeenPerSource =
            new java.util.concurrent.ConcurrentHashMap<>();
    /** Per-source "min seq still in cache across all shards". */
    private final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicReference<Long>> minSeqPerSource =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Local shards. Length = LOCAL_SHARD_COUNT. All have owner="local".
     * Writes from the local source are round-robin distributed across
     * these shards, giving parallel fsyncs.
     */
    private final WALShard[] localShards;
    /** Shards for non-local sources (replicated). Lazily created. */
    private final Map<String, WALShard> remoteShards = new HashMap<>();

    private final Path walPath;
    private final Path checkpointPath;
    private final String localNodeId;
    private volatile boolean closed = false;

    /**
     * Read/write lock for global operations (truncator, marker writes).
     * Appenders acquire per-shard locks for fsync; the global structure
     * lock only serialises truncate-vs-append at the file-rename layer.
     */
    private final java.util.concurrent.locks.ReadWriteLock structureLock =
            new java.util.concurrent.locks.ReentrantReadWriteLock();

    private volatile WALAppendBus appendBus = null;
    private volatile com.polyglotdb.wal.WalModeSelector modeSelector = null;
    private volatile com.polyglotdb.wal.WalMode pinnedMode = null;

    public WAL(Path walPath) throws WALException {
        this(walPath, "local");
    }

    public WAL(Path walPath, String localNodeId) throws WALException {
        this.walPath = walPath;
        this.checkpointPath = walPath.resolveSibling("checkpoint");
        this.localNodeId = localNodeId;
        try {
            Files.createDirectories(walPath.getParent());
            int n = Math.max(1, LOCAL_SHARD_COUNT);
            this.localShards = new WALShard[n];
            for (int i = 0; i < n; i++) {
                Path shardPath = (i == 0 && n == 1)
                        ? walPath
                        : shardPathFor(walPath, i);
                WALShard s = new WALShard(localNodeId, shardPath,
                        DEFAULT_GROUP_COMMIT_WINDOW_MICROS,
                        DEFAULT_GROUP_COMMIT_BATCH_SIZE,
                        DEFAULT_PERIODIC_SYNC_INTERVAL_MS);
                localShards[i] = s;
                // Seed the per-source seq allocator + lastSeenPerSource from
                // the recovered entries so the next allocated seq continues
                // monotonically (NOT restarting from 1).
                for (WALEntry e : s.readFromSnapshot(0L)) {
                    long seq = e.sequenceNumber();
                    String src = e.sourceNodeId();
                    seedLastSeen(src, seq);
                    nextSeqBySource.compute(src, (k, existing) -> {
                        if (existing == null || seq > existing.get()) {
                            return new AtomicLong(seq);
                        }
                        return existing;
                    });
                }
            }
            logger.info("WAL opened at: {} localNodeId={} shards={} entries={}",
                    walPath, localNodeId, n, totalEntryCount());
        } catch (IOException e) {
            throw new WALException("Failed to open WAL at: " + walPath, e);
        }
    }

    /**
     * Backward-compat: if there is a legacy single-shard file
     * {@code <walPath>}, {@code localShards[0]} reuses it. Additional
     * shards (when LOCAL_SHARD_COUNT > 1) live under
     * {@code <walPath parent>/<walPath basename>-shard-<i>.log}.
     */
    private static Path shardPathFor(Path walPath, int index) {
        String name = walPath.getFileName().toString();
        Path parent = walPath.getParent();
        int dot = name.lastIndexOf('.');
        String base = dot > 0 ? name.substring(0, dot) : name;
        String ext = dot > 0 ? name.substring(dot) : "";
        return parent.resolve(base + "-shard-" + index + ext);
    }

    private int totalEntryCount() {
        int n = localShards.length;
        int total = 0;
        for (int i = 0; i < n; i++) total += localShards[i].entryCount();
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) total += s.entryCount();
        }
        return total;
    }

    // =====================================================================
    // Synchronous-write API
    // =====================================================================

    public synchronized long append(OperationType operation,
                                    String key,
                                    byte[] value) throws WALException {
        return append(operation, WALAppendBus.Origin.ALL, key, value, WALEntry.DEFAULT_EPOCH);
    }

    public synchronized long append(OperationType operation,
                                    WALAppendBus.Origin origin,
                                    String key,
                                    byte[] value) throws WALException {
        return append(operation, origin, key, value, WALEntry.DEFAULT_EPOCH);
    }

    public long append(OperationType operation,
                                    WALAppendBus.Origin origin,
                                    String key,
                                    byte[] value,
                                    long leaderEpoch) throws WALException {
        // BUG-22 FIX: collect entry under monitor, publish OUTSIDE to avoid
        // holding the WAL lock while bus listeners execute (deadlock risk if
        // a listener calls back into WAL).
        WALEntry entry;
        long seq;
        WALAppendBus.Origin effectiveOrigin;
        synchronized (this) {
            checkNotClosed();
            effectiveOrigin = (origin == null) ? WALAppendBus.Origin.ALL : origin;
            if (leaderEpoch < 0L) {
                throw new IllegalArgumentException("leaderEpoch cannot be negative");
            }
            String src = (effectiveOrigin == WALAppendBus.Origin.REPLICATED && key != null)
                    ? sourceForReplicatedKey(effectiveOrigin) : localNodeId;
            seq = nextSeq(src);
            entry = new WALEntry(seq, operation, key, value,
                    System.nanoTime(), src, leaderEpoch);
            pickShard(src).appendSyncBatch(List.of(entry));
            bumpLastSeen(src, seq);
        }
        // BUG-22 FIX: publish after releasing the WAL monitor.
        publishAfterSync(effectiveOrigin, List.of(entry));
        return seq;
    }

    private String sourceForReplicatedKey(WALAppendBus.Origin origin) {
        // For replication-pushed entries, the WALEntry's sourceNodeId
        // is the peer that sent the entry. We default to a synthetic
        // "replicated" source — the caller (ReplicationManagerImpl)
        // passes pre-stamped WALEntry via appendBatch, not this overload.
        return "replicated";
    }

    // =====================================================================
    // Async append path
    // =====================================================================
    public CompletableFuture<Long> appendAsync(OperationType operation,
                                               WALAppendBus.Origin origin,
                                               String key,
                                               byte[] value,
                                               long leaderEpoch) {
        checkNotClosed();
        if (origin == null) origin = WALAppendBus.Origin.ALL;
        if (leaderEpoch < 0L) {
            throw new IllegalArgumentException("leaderEpoch cannot be negative");
        }

        com.polyglotdb.wal.WalMode effective = resolveMode();
        if (effective == com.polyglotdb.wal.WalMode.SYNCHRONOUS) {
            CompletableFuture<Long> fut = new CompletableFuture<>();
            try {
                long seq = append(operation, origin, key, value, leaderEpoch);
                fut.complete(seq);
            } catch (WALException e) {
                fut.completeExceptionally(e);
            }
            return fut;
        }
        // Both ASYNC_GROUP_COMMIT and PERIODIC_SYNC use the async enqueue path.
        // The difference is inside WALShard: ASYNC_GROUP_COMMIT calls
        // channel.force() inline before completing the future;
        // PERIODIC_SYNC completes the future after the OS write() and lets
        // the background ScheduledExecutorService handle force().

        String src = localNodeId;
        final WALAppendBus.Origin originFinal = origin;
        final OperationType opFinal = operation;
        final String keyFinal = key;
        final byte[] valueFinal = value;
        final long epochFinal = leaderEpoch;
        // BUG-1 FIX: acquire the WAL monitor around nextSeq so the seq
        // allocator is serialized with the synchronous append() path.
        // Only the allocation is synchronized — the shard enqueue and
        // fsync run outside the monitor for full async throughput.
        long seq;
        synchronized (this) {
            seq = nextSeq(src);
        }
        CompletableFuture<Long> f = pickShard(src).enqueueAsync(operation, origin, key, value, leaderEpoch, seq);
        // After fsync completes, mirror the seq into lastSeenPerSource AND
        // fire the bus (same contract as the legacy synchronous path —
        // bus fires after fsync, never before).
        f.whenComplete((s, ex) -> {
            if (ex == null) {
                bumpLastSeen(src, s);
                WALAppendBus bus = this.appendBus;
                if (bus != null) {
                    WALEntry e = new WALEntry(s, opFinal, keyFinal, valueFinal,
                            System.nanoTime(), src, epochFinal);
                    bus.publish(originFinal, java.util.List.of(e));
                }
            }
        });
        return f;
    }

    private com.polyglotdb.wal.WalMode resolveMode() {
        if (pinnedMode != null && pinnedMode != com.polyglotdb.wal.WalMode.AUTO) {
            return pinnedMode;
        }
        com.polyglotdb.wal.WalModeSelector sel = this.modeSelector;
        if (sel != null) {
            com.polyglotdb.wal.WalMode m = sel.determine();
            if (m == com.polyglotdb.wal.WalMode.AUTO) return com.polyglotdb.wal.WalMode.ASYNC_GROUP_COMMIT;
            return m;
        }
        return com.polyglotdb.wal.WalMode.ASYNC_GROUP_COMMIT;
    }

    // =====================================================================
    // Batch API (replication + legacy)
    // =====================================================================
    public synchronized void appendBatch(List<WALEntry> entries) throws WALException {
        appendBatch(entries, WALAppendBus.Origin.ALL);
    }

    public void appendBatch(List<WALEntry> entries,
                                         WALAppendBus.Origin origin) throws WALException {
        // BUG-22 FIX: collect entries under monitor, publish OUTSIDE.
        WALAppendBus.Origin effectiveOrigin;
        synchronized (this) {
            checkNotClosed();
            if (entries == null || entries.isEmpty()) return;
            effectiveOrigin = (origin == null) ? WALAppendBus.Origin.ALL : origin;

            int payloadSize = WALSerializer.calculatePayloadSize(entries);
            if (payloadSize > WALShard.MAX_BATCH_SIZE) {
                throw new WALException("Batch too large: " + payloadSize + " bytes");
            }

            // Route each entry to the appropriate shard by source-id, then
            // per-shard write. We hold no global lock here — each shard's
            // write is independent and serialised within the shard.
            Map<WALShard, List<WALEntry>> byShard = new HashMap<>();
            for (WALEntry e : entries) {
                String src = e.sourceNodeId();
                WALShard shard;
                if (src.equals(localNodeId)) {
                    shard = pickLocalShardByThread();
                } else {
                    synchronized (remoteShards) {
                        shard = remoteShards.computeIfAbsent(src, sid -> {
                            Path rp = remoteShardPath(sid);
                            try {
                                return new WALShard(sid, rp,
                                        DEFAULT_GROUP_COMMIT_WINDOW_MICROS,
                                        DEFAULT_GROUP_COMMIT_BATCH_SIZE);
                            } catch (WALException e1) {
                                throw new RuntimeException(e1);
                            }
                        });
                    }
                }
                byShard.computeIfAbsent(shard, k -> new ArrayList<>()).add(e);
            }
            for (Map.Entry<WALShard, List<WALEntry>> ent : byShard.entrySet()) {
                ent.getKey().appendSyncBatch(ent.getValue());
                for (WALEntry e : ent.getValue()) {
                    bumpLastSeen(e.sourceNodeId(), e.sequenceNumber());
                }
            }
        }
        // BUG-22 FIX: publish after releasing the WAL monitor.
        publishAfterSync(effectiveOrigin, entries);
    }

    private Path remoteShardPath(String sourceId) {
        String name = walPath.getFileName().toString();
        Path parent = walPath.getParent();
        int dot = name.lastIndexOf('.');
        String base = dot > 0 ? name.substring(0, dot) : name;
        String ext = dot > 0 ? name.substring(dot) : "";
        return parent.resolve(base + "-remote-" + sourceId.replaceAll("[^a-zA-Z0-9_.-]", "_") + ext);
    }

    private void publishAfterSync(WALAppendBus.Origin origin, List<WALEntry> entries) {
        WALAppendBus bus = this.appendBus;
        if (bus != null) bus.publish(origin, entries);
    }

    // =====================================================================
    // Sync / checkpoint
    // =====================================================================
    public synchronized void sync() throws WALException {
        checkNotClosed();
        for (WALShard s : localShards) s.fsync();
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) s.fsync();
        }
    }

    public synchronized void markCheckpoint(long confirmedSequence) throws WALException {
        try {
            Path tmp = checkpointPath.resolveSibling("checkpoint.tmp");
            String seqStr = String.valueOf(confirmedSequence);
            // BUG-17 FIX: compute CRC over the full payload (head + CRC hex)
            // using a two-pass scheme. First pass builds the content with a
            // placeholder CRC, second pass computes the real CRC over that
            // content and replaces the placeholder.
            String prefix = "version=1\u0001seq=" + seqStr + "\u0001len=" + seqStr.length() + "\u0001crc=";
            String placeholder = prefix + "00000000";
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            byte[] fullBytes = placeholder.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            crc.update(fullBytes);
            String crcHex = String.format("%08x", (int) crc.getValue());
            String finalContent = prefix + crcHex;
            byte[] payload = (finalContent + System.lineSeparator())
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);

            Files.write(tmp, payload);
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
            if (!Files.exists(checkpointPath)) return 0L;
            try (RandomAccessFile raf = new RandomAccessFile(checkpointPath.toFile(), "r")) {
                long len = raf.length();
                if (len <= 0 || len > 256) return 0L;
                byte[] data = new byte[(int) len];
                raf.readFully(data);
                String content = new String(data, java.nio.charset.StandardCharsets.UTF_8).trim();
                if (content.startsWith("version=1\u0001seq=")) {
                    Long parsed = tryParseCheckpointStrict(content);
                    if (parsed != null) return parsed;
                    return 0L;
                }
                try { return Long.parseLong(content); }
                catch (NumberFormatException nfe) {
                    logger.warn("Unparseable legacy checkpoint: {}", nfe.getMessage());
                    return 0L;
                }
            }
        } catch (IOException e) {
            logger.warn("Could not read checkpoint: {}", e.getMessage());
        }
        return 0L;
    }

    private static Long tryParseCheckpointStrict(String content) {
        try {
            String headTail = "\u0001crc=";
            int idx = content.indexOf(headTail);
            if (idx < 0) return null;
            String prefix = content.substring(0, idx + headTail.length());
            String tail = content.substring(idx + headTail.length()).trim();
            int tokEnd = tail.length();
            int tokStart = tail.lastIndexOf(' ', tokEnd - 1);
            if (tokStart < 0) tokStart = 0;
            String crcHex = tail.substring(tokStart).trim();
            if (crcHex.length() != 8) return null;
            int expected;
            try { expected = Integer.parseUnsignedInt(crcHex, 16); }
            catch (NumberFormatException nfe) { return null; }
            // BUG-17 FIX: verify CRC over the full payload (prefix + placeholder)
            // matching the two-pass scheme used in markCheckpoint.
            String fullForCrc = prefix + "00000000";
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            crc.update(fullForCrc.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            if (((int) crc.getValue()) != expected) return null;
            int seqStart = prefix.indexOf("seq=");
            if (seqStart < 0) return null;
            String rest = prefix.substring(seqStart + "seq=".length());
            int seqEnd = rest.indexOf('\u0001');
            if (seqEnd < 0) return null;
            return Long.parseLong(rest.substring(0, seqEnd));
        } catch (Exception e) { return null; }
    }

    // =====================================================================
    // Read API — must be synchronized for inter-shard merge correctness
    // =====================================================================
    public synchronized List<WALEntry> readFrom(long fromSequence) {
        List<WALEntry> merged = new ArrayList<>();
        for (WALShard s : localShards) {
            for (WALEntry e : s.readFromSnapshot(fromSequence)) {
                if (e.sequenceNumber() >= fromSequence) merged.add(e);
            }
        }
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) {
                for (WALEntry e : s.readFromSnapshot(fromSequence)) {
                    if (e.sequenceNumber() >= fromSequence) merged.add(e);
                }
            }
        }
        merged.sort((a, b) -> Long.compare(a.sequenceNumber(), b.sequenceNumber()));
        return merged;
    }

    /** Backward-compat alias for {@code readFrom(0L)}. */
    public synchronized List<WALEntry> readAll() {
        return readFrom(0L);
    }

    public List<WALEntry> readFromUnderStructureLock(long fromSequence) {
        assert ((java.util.concurrent.locks.ReentrantReadWriteLock) structureLock)
                .isWriteLockedByCurrentThread()
            : "readFromUnderStructureLock must only be called under structureLock.writeLock()";
        List<WALEntry> merged = new ArrayList<>();
        for (WALShard s : localShards) merged.addAll(s.readFromSnapshot(fromSequence));
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) merged.addAll(s.readFromSnapshot(fromSequence));
        }
        merged.sort((a, b) -> Long.compare(a.sequenceNumber(), b.sequenceNumber()));
        return merged;
    }

    public synchronized long drainFrom(long fromSequence, int chunkSize, Consumer<List<WALEntry>> consumer) {
        if (chunkSize < 1) {
            throw new IllegalArgumentException("chunkSize must be >= 1, got " + chunkSize);
        }
        List<WALEntry> merged = new ArrayList<>();
        for (WALShard s : localShards) merged.addAll(s.readFromSnapshot(fromSequence));
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) merged.addAll(s.readFromSnapshot(fromSequence));
        }
        merged.sort((a, b) -> Long.compare(a.sequenceNumber(), b.sequenceNumber()));
        long delivered = 0;
        List<WALEntry> chunk = new ArrayList<>(chunkSize);
        for (WALEntry e : merged) {
            chunk.add(e);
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

    public synchronized List<WALEntry> readRange(String sourceId, long fromSeq, int limit) {
        List<WALEntry> merged = new ArrayList<>(limit);
        if (sourceId.equals(localNodeId)) {
            for (WALShard s : localShards) merged.addAll(s.readRangeSnapshot(sourceId, fromSeq, limit));
        } else {
            WALShard s;
            synchronized (remoteShards) {
                s = remoteShards.get(sourceId);
            }
            if (s != null) merged.addAll(s.readRangeSnapshot(sourceId, fromSeq, limit));
        }
        merged.sort((a, b) -> Long.compare(a.sequenceNumber(), b.sequenceNumber()));
        if (merged.size() > limit) {
            return new ArrayList<>(merged.subList(0, limit));
        }
        return merged;
    }

    // =====================================================================
    // Sequence queries
    // =====================================================================
    public synchronized long getCurrentSequence() {
        return getCurrentSequence(localNodeId);
    }

    public long getCurrentSequence(String sourceId) {
        return readLastSeen(sourceId);
    }

    /**
     * Advance the recorded last-seen sequence for a source without appending
     * an entry. Used by snapshot install: after replacing the local engine
     * with a peer checkpoint that already contains all data up to
     * {@code seq}, the WAL's per-source high-watermark must be bumped to
     * {@code seq} so the next PUSH from that peer (starting at
     * {@code seq+1}) is not misread as a divergence gap.
     *
     * <p>Idempotent: calling with a sequence not greater than the current
     * high-watermark is a no-op (see {@link #bumpLastSeen}).
     */
    public void advanceLastSeen(String sourceId, long seq) {
        bumpLastSeen(sourceId, seq);
    }

    /**
     * Returns the minimum sequence number still retained across all shards.
     *
     * <p>Reads each shard's {@code cachedFloor}, which is advanced by
     * {@link #truncateShardBelow}. This correctly reflects the oldest
     * entry still available for recovery or replication catch-up.
     *
     * <p>BUG-7 fix: the previous implementation read {@code minSeqPerSource}
     * which was seeded at startup and never advanced (since seq values are
     * monotonically increasing, the {@code seq < prev} guard in bumpLastSeen
     * was never satisfied after the first write — the min was permanently stuck
     * at the first seq ever observed).
     */
    public synchronized long minAvailableSeq() {
        long min = Long.MAX_VALUE;
        for (WALShard s : localShards) {
            long floor = s.cachedFloor();
            if (floor < min) min = floor;
        }
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) {
                long floor = s.cachedFloor();
                if (floor < min) min = floor;
            }
        }
        return min == Long.MAX_VALUE ? 0L : min;
    }

    // =====================================================================
    // Truncation hook
    // =====================================================================
    public <T> T runUnderTruncateLock(java.util.function.Supplier<T> work) {
        final java.util.concurrent.locks.Lock w = structureLock.writeLock();
        w.lock();
        try { return work.get(); }
        finally { w.unlock(); }
    }

    public void runUnderTruncateLock(Runnable work) {
        runUnderTruncateLock(() -> { work.run(); return null; });
    }

    public int truncateShardBelow(String sourceId, long floor) throws WALException {
        // BUG-7 FIX: copy remoteShards values under the lock, then truncate
        // outside — so sync() iterating remoteShards under its own lock
        // cannot see a ConcurrentModificationException.
        if (sourceId.equals(localNodeId)) {
            // Truncate all local shards (each shard's cache may have entries
            // below floor).
            int total = 0;
            for (WALShard ls : localShards) {
                total += ls.truncateBelow(floor);
            }
            return total;
        }
        WALShard s;
        synchronized (remoteShards) {
            s = remoteShards.get(sourceId);
        }
        if (s == null) return 0;
        return s.truncateBelow(floor);
    }

    // =====================================================================
    // Lifecycle + plumbing
    // =====================================================================
    public void setAppendBus(WALAppendBus bus) {
        this.appendBus = bus;
    }

    public void setModeSelector(com.polyglotdb.wal.WalModeSelector selector) {
        this.modeSelector = selector;
        logger.info("WAL mode selector attached");
    }

    public void pinMode(com.polyglotdb.wal.WalMode mode) {
        this.pinnedMode = mode;
        logger.info("WAL mode pinned to {}", mode);
    }

    public boolean isClosed() {
        return closed;
    }

    public Path getWalPath() {
        return walPath;
    }

    public String localNodeId() {
        return localNodeId;
    }

    /** Debug: total fsync count across all local shards. */
    public long localFsyncCount() {
        long n = 0;
        for (WALShard s : localShards) n += s.fsyncCount();
        return n;
    }
    /** Debug: total entries fsynced across all local shards. */
    public long localFsyncEntriesTotal() {
        long n = 0;
        for (WALShard s : localShards) n += s.fsyncEntriesTotal();
        return n;
    }
    /** Debug: fsync-count per local shard. */
    public long[] perShardFsyncCount() {
        long[] r = new long[localShards.length];
        for (int i = 0; i < localShards.length; i++) r[i] = localShards[i].fsyncCount();
        return r;
    }
    /** Debug: entry-count per local shard. */
    public long[] perShardFsyncEntries() {
        long[] r = new long[localShards.length];
        for (int i = 0; i < localShards.length; i++) r[i] = localShards[i].fsyncEntriesTotal();
        return r;
    }
    /** Debug: cumulative fsync nanoseconds per local shard. */
    public long[] perShardFsyncNanos() {
        long[] r = new long[localShards.length];
        for (int i = 0; i < localShards.length; i++) r[i] = localShards[i].fsyncNanosTotal();
        return r;
    }
    /** Debug: worst single fsync per local shard. */
    public long[] perShardWorstFsyncNanos() {
        long[] r = new long[localShards.length];
        for (int i = 0; i < localShards.length; i++) r[i] = localShards[i].worstFsyncNanos();
        return r;
    }

    @Override
    public synchronized void close() throws WALException {
        if (closed) return;
        for (WALShard s : localShards) {
            try { s.close(); } catch (Exception e) {
                logger.warn("Shard close failed: {}", e.getMessage());
            }
        }
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) {
                try { s.close(); } catch (Exception e) {
                    logger.warn("Remote shard close failed: {}", e.getMessage());
                }
            }
        }
        closed = true;
        this.appendBus = null;
        // BUG-23 FIX: clear the thread-local shard index to avoid stale
        // references if the WAL instance is recreated on a pooled thread.
        threadLocalShardIdx.remove();
        logger.info("WAL closed at: {}", walPath);
    }

    private void checkNotClosed() {
        if (closed) throw new WALException("WAL is closed");
    }

    // =====================================================================
    // Internals
    // =====================================================================
    private long nextSeq(String source) {
        AtomicLong al = nextSeqBySource.computeIfAbsent(source, src -> {
            long seed = readLastSeen(src);
            return new AtomicLong(seed);
        });
        return al.incrementAndGet();
    }

    /** Lock-free update of the per-source high-watermark. Uses AtomicReference
     *  CAS-loop so concurrent completions from N shards don't serialize. */
    private void bumpLastSeen(String source, long seq) {
        java.util.concurrent.atomic.AtomicReference<Long> hc = lastSeenPerSource.computeIfAbsent(
                source, k -> new java.util.concurrent.atomic.AtomicReference<>(seq));
        hc.getAndUpdate(prev -> (prev == null || seq > prev) ? seq : prev);
        // Track the min seq seen for this source (used by minAvailableSeq).
        // Note: this is the min seq ever observed, NOT the min still in cache.
        // BUG-7 note: this is intentionally the floor of lastSeen across the
        // whole source — advancing eviction of the WAL index uses
        // commitAndEvictUpTo(seq) which advances per-write; minAvailableSeq is
        // used only for recovery QE bounds, not for cache floor.
        java.util.concurrent.atomic.AtomicReference<Long> lc = minSeqPerSource.computeIfAbsent(
                source, k -> new java.util.concurrent.atomic.AtomicReference<>(seq));
        lc.getAndUpdate(prev -> (prev == null || seq < prev) ? seq : prev);
    }

    private void seedLastSeen(String source, long seq) {
        lastSeenPerSource.computeIfAbsent(source, k ->
                new java.util.concurrent.atomic.AtomicReference<>(seq));
        minSeqPerSource.computeIfAbsent(source, k ->
                new java.util.concurrent.atomic.AtomicReference<>(seq));
        bumpLastSeen(source, seq);
    }

    private long readLastSeen(String source) {
        java.util.concurrent.atomic.AtomicReference<Long> hc = lastSeenPerSource.get(source);
        return hc == null ? 0L : (hc.get() == null ? 0L : hc.get());
    }

    private WALShard pickShard(String source) {
        if (source.equals(localNodeId)) {
            return pickLocalShardByThread();
        }
        synchronized (remoteShards) {
            return remoteShards.computeIfAbsent(source, sid -> {
                Path rp = remoteShardPath(sid);
                try {
                    return new WALShard(sid, rp,
                            DEFAULT_GROUP_COMMIT_WINDOW_MICROS,
                            DEFAULT_GROUP_COMMIT_BATCH_SIZE,
                            DEFAULT_PERIODIC_SYNC_INTERVAL_MS);
                } catch (WALException e) {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    /**
     * Phase-5 (QUORUM_REPLICATED): attach the replication manager so the
     * group-commit workers can wait for the M-of-N peer quorum before
     * completing each {@code appendAsync} future. Single-node deployments
     * leave this un-wired; the workers fall back to inline fsync via
     * {@code awaitQuorum} returning {@code false} on the missing-manager
     * check.
     *
     * <p>PR-2: extended with {@code periodicSyncIntervalMs} so the
     * replication-only constructor can opt into QUORUM_REPLICATED
     * (buffered writes + periodic fsync + M-of-N peer quorum)
     * without a special WAL ctor variant. Zero on the 2-arg overload
     * preserves the pre-PR-2 inline-fsync behavior.
     */
    public void attachReplicationManager(com.polyglotdb.replication.ReplicationManager mgr,
                                        long quorumTimeoutMs) {
        attachReplicationManager(mgr, quorumTimeoutMs, 0L);
    }

    public void attachReplicationManager(com.polyglotdb.replication.ReplicationManager mgr,
                                        long quorumTimeoutMs,
                                        long periodicSyncIntervalMs) {
        if (mgr == null) return;
        for (WALShard s : localShards) {
            s.attachReplicationManager(mgr, quorumTimeoutMs, periodicSyncIntervalMs);
        }
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) {
                s.attachReplicationManager(mgr, quorumTimeoutMs, periodicSyncIntervalMs);
            }
        }
        logger.info("WAL attached to ReplicationManager (quorumTimeoutMs={}, periodicSyncMs={})",
            quorumTimeoutMs, periodicSyncIntervalMs);
    }

    /**
     * PR-2: plumb the operator-configured write-quorum size {@code M}
     * into every shard so {@code awaitQuorumForBatch} uses the
     * operator's value rather than the previously hard-coded
     * {@code Math.min(2, peers-1)} cap.
     */
    public void setWriteQuorumSize(int m) {
        for (WALShard s : localShards) {
            s.setWriteQuorumSize(m);
        }
        synchronized (remoteShards) {
            for (WALShard s : remoteShards.values()) {
                s.setWriteQuorumSize(m);
            }
        }
    }

    /**
     * Pin a writer thread to a local shard for the lifetime of the
     * thread, so all writes from the same thread land on the same
     * group-commit worker and batch together. Multiple writer threads
     * each pinned to a different shard → parallel fsyncs across
     * shards. This avoids the worst case where N writer threads would
     * N-way split their writes across N workers (one entry per fsync
     * per worker) when N=1 the natural choice keeps batching intact.
     */
    private WALShard pickLocalShardByThread() {
        Integer idx = threadLocalShardIdx.get();
        if (idx == null) {
            idx = (int) (localShardRR.getAndIncrement() & 0x7FFFFFFF)
                    % localShards.length;
            threadLocalShardIdx.set(idx);
        }
        return localShards[idx];
    }
}
