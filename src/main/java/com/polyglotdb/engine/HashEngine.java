package com.polyglotdb.engine;

import com.polyglotdb.core.EngineMetrics;
import com.polyglotdb.core.EngineType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

public class HashEngine implements StorageEngine, EnginePersistenceContract {

    private static final Logger logger = LoggerFactory.getLogger(HashEngine.class);

    private static final int  MAGIC   = 0x48415348;
    private static final short VERSION = 1;

    private static final int STRIPE_COUNT = 16;
    private static final int STRIPE_MASK  = STRIPE_COUNT - 1;
    private static final long EVICTION_TARGET = 900_000_000L; // absolute ceiling per stripe

    private static final class LRUSource extends LinkedHashMap<String, byte[]> {
        private final ReentrantLock lock = new ReentrantLock();
        LRUSource() { super(16, 0.75f, true); }
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, byte[]> eldest) {
            return false;
        }
        int strikedSize() {
            lock.lock();
            try {
                return super.size();
            } finally {
                lock.unlock();
            }
        }
    }

    private final ConcurrentHashMap<String, byte[]> map;
    private final LRUSource[] lruSources;
    private final AtomicLong totalTrackedSize = new AtomicLong(0);
    private final Path dataDir;
    private final Path persistenceFile;
    private final Path tempFile;
    private final HashEngineConfig config;
    private final String engineId;
    private final AppliedSeqMeta seqMeta;
    private final AtomicLong appliedSeq = new AtomicLong(0L);

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final LongAdder readCount   = new LongAdder();
    private final LongAdder writeCount  = new LongAdder();
    private final LongAdder deleteCount = new LongAdder();
    private final LongAdder cacheHits   = new LongAdder();
    private final LongAdder cacheMisses = new LongAdder();

    private final AtomicLong totalReadNanos   = new AtomicLong(0);
    private final AtomicLong totalWriteNanos  = new AtomicLong(0);
    private final AtomicLong totalDeleteNanos = new AtomicLong(0);

    private final AtomicLong nearCapacityEvents = new AtomicLong(0);
    private final AtomicLong capacityDropEvents = new AtomicLong(0);

    /**
     * Phase-2 audit Action 6: future tracking the asynchronous disk-load
     * when {@link #prefetchAsync(ExecutorService)} is used. {@code null}
     * when load is synchronous (the default ctor path).
     */
    private volatile java.util.concurrent.CompletableFuture<Void> prefetchFuture;

    public HashEngine(Path dataDir) throws StorageException {
        this(dataDir, HashEngineConfig.defaults());
    }

    public HashEngine(Path dataDir, HashEngineConfig config) throws StorageException {
        this(dataDir, config, true);
    }

    /**
     * Phase-2 audit Action 6: constructor with explicit prefetch control.
     *
     * @param dataDir        data directory
     * @param config         engine config
     * @param prefetchSync   if true, load from disk synchronously in the
     *                       ctor (legacy behaviour); if false, the disk
     *                       load is deferred and must be initiated via
     *                       {@link #prefetchAsync(ExecutorService)} before
     *                       the engine's reads see the on-disk data.
     */
    public HashEngine(Path dataDir, HashEngineConfig config, boolean prefetchSync) throws StorageException {
        this.dataDir         = dataDir;
        this.config          = config;
        this.engineId        = dataDir.getFileName().toString();
        this.persistenceFile = dataDir.resolve("hash-engine.dat");
        this.tempFile        = dataDir.resolve("hash-engine.dat.tmp");
        this.lruSources    = new LRUSource[STRIPE_COUNT];
        for (int i = 0; i < STRIPE_COUNT; i++) {
            this.lruSources[i] = new LRUSource();
        }
        this.map             = new ConcurrentHashMap<>();

        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException(
                "Failed to create data directory: " + dataDir, e);
        }

        if (prefetchSync) {
            loadFromDisk();
        }

        this.seqMeta = new AppliedSeqMeta(dataDir);
        this.appliedSeq.set(this.seqMeta.load());

        logger.info("[HashEngine][{}] opened (maxEntries={}, prefetchSync={}, loaded={} entries, appliedSeq={})",
                engineId, config.maxEntries(), prefetchSync, map.size(), this.appliedSeq.get());
    }

    /**
     * Phase-2 audit Action 6: asynchronously load the on-disk entries
     * into the in-memory map and LRU stripes. The returned future
     * completes when the load finishes (or fails with the underlying
     * {@link StorageException}). Safe to call multiple times — the
     * second-and-later calls return the same future.
     *
     * <p>If the synchronous constructor (or a previous
     * {@code prefetchAsync}) has already loaded the data, the returned
     * future is already completed.
     */
    public java.util.concurrent.CompletableFuture<Void> prefetchAsync(
            java.util.concurrent.ExecutorService executor) {
        java.util.concurrent.CompletableFuture<Void> existing = prefetchFuture;
        if (existing != null) {
            return existing;
        }
        synchronized (this) {
            if (prefetchFuture != null) {
                return prefetchFuture;
            }
            prefetchFuture = java.util.concurrent.CompletableFuture.runAsync(() -> {
                try {
                    loadFromDisk();
                } catch (StorageException e) {
                    throw new java.util.concurrent.CompletionException(e);
                }
            }, executor);
            return prefetchFuture;
        }
    }

    /**
     * Test-only accessor: returns the prefetch future (or {@code null}
     * if no async prefetch was requested). Visible for tests.
     */
    java.util.concurrent.CompletableFuture<Void> prefetchFutureForTest() {
        return prefetchFuture;
    }

    private void evictLRUUnderLock(int stripeIdx, String key, byte[] value) {
        LRUSource lru = lruSources[stripeIdx];
        assert lru.lock.isHeldByCurrentThread();
        long perStripeTarget = Math.min(config.maxEntries() / STRIPE_COUNT, EVICTION_TARGET);
        boolean isOverwrite = lru.containsKey(key);
        if (isOverwrite) {
            lru.put(key, value.clone());
            map.put(key, value.clone());
            return;
        }
        while (lru.size() >= perStripeTarget) {
            Map.Entry<String, byte[]> eldest = lru.entrySet().iterator().next();
            lru.remove(eldest.getKey());
            map.remove(eldest.getKey());
            totalTrackedSize.decrementAndGet();
        }
        lru.put(key, value.clone());
        map.put(key, value.clone());
        totalTrackedSize.incrementAndGet();
    }

    @Override
    public void put(String key, byte[] value) throws StorageException {
        checkNotClosed();

        if (key == null) {
            throw new IllegalArgumentException("Key cannot be null");
        }
        if (value == null) {
            throw new IllegalArgumentException("Value cannot be null");
        }

        checkCapacity();

        long start = System.nanoTime();
        int stripe = key.hashCode() & STRIPE_MASK;
        LRUSource lru = lruSources[stripe];

        lru.lock.lock();
        try {
            long perStripeCap = Math.min(config.maxEntries() / STRIPE_COUNT, EVICTION_TARGET);
            if (lru.size() >= perStripeCap) {
                evictLRUUnderLock(stripe, key, value.clone());
            } else {
                boolean isOverwrite = lru.containsKey(key);
                lru.put(key, value.clone());
                map.put(key, value.clone());
                if (!isOverwrite) {
                    totalTrackedSize.incrementAndGet();
                }
            }
        } finally {
            lru.lock.unlock();
        }
        totalWriteNanos.addAndGet(System.nanoTime() - start);
        writeCount.increment();
    }

    @Override
    public byte[] get(String key) throws StorageException {
        checkNotClosed();

        if (key == null) {
            throw new IllegalArgumentException("Key cannot be null");
        }

        long start = System.nanoTime();
        byte[] value = map.get(key);
        totalReadNanos.addAndGet(System.nanoTime() - start);
        readCount.increment();

        if (value != null) {
            cacheHits.increment();
            return value.clone();
        }

        cacheMisses.increment();
        return null;
    }

    @Override
    public void delete(String key) throws StorageException {
        checkNotClosed();

        if (key == null) {
            throw new IllegalArgumentException("Key cannot be null");
        }

        long start = System.nanoTime();
        int stripe = key.hashCode() & STRIPE_MASK;
        LRUSource lru = lruSources[stripe];
        lru.lock.lock();
        try {
            Object removed = lru.remove(key);
            if (removed != null) {
                map.remove(key);
                totalTrackedSize.decrementAndGet();
            }
        } finally {
            lru.lock.unlock();
        }

        totalDeleteNanos.addAndGet(System.nanoTime() - start);
        deleteCount.increment();
    }

    public void remove(String key) throws StorageException {
        checkNotClosed();

        if (key == null) {
            throw new IllegalArgumentException("Key cannot be null");
        }

        long start = System.nanoTime();
        int stripe = key.hashCode() & STRIPE_MASK;
        LRUSource lru = lruSources[stripe];
        lru.lock.lock();
        try {
            Object removed = lru.remove(key);
            if (removed != null) {
                map.remove(key);
                totalTrackedSize.decrementAndGet();
            }
        } finally {
            lru.lock.unlock();
        }

        totalDeleteNanos.addAndGet(System.nanoTime() - start);
    }

    @Override
    public void applyBatch(List<WALEntry> batch) throws StorageException {
        checkNotClosed();

        if (batch == null || batch.isEmpty()) {
            return;
        }

        checkCapacity();

        long start = System.nanoTime();
        long puts = 0;
        long deletes = 0;

        @SuppressWarnings("unchecked")
        List<WALEntry>[] byStripe = new List[STRIPE_COUNT];
        for (int i = 0; i < STRIPE_COUNT; i++) {
            byStripe[i] = new java.util.ArrayList<>();
        }
        for (WALEntry entry : batch) {
            int stripe = entry.key().hashCode() & STRIPE_MASK;
            byStripe[stripe].add(entry);
        }

        long perStripeCap = Math.min(config.maxEntries() / STRIPE_COUNT, EVICTION_TARGET);
        for (int s = 0; s < STRIPE_COUNT; s++) {
            List<WALEntry> stripeEntries = byStripe[s];
            if (stripeEntries.isEmpty()) {
                continue;
            }
            LRUSource lru = lruSources[s];
            lru.lock.lock();
            try {
                for (WALEntry entry : stripeEntries) {
                    if (entry.isPut()) {
                        boolean isOverwrite = lru.containsKey(entry.key());
                        if (!isOverwrite && lru.size() >= perStripeCap) {
                            evictLRUUnderLock(s, entry.key(), entry.value());
                        } else {
                            lru.put(entry.key(), entry.value().clone());
                            map.put(entry.key(), entry.value().clone());
                            if (!isOverwrite) {
                                totalTrackedSize.incrementAndGet();
                            }
                        }
                        puts++;
                    } else if (entry.isDelete()) {
                        Object removed = lru.remove(entry.key());
                        if (removed != null) {
                            map.remove(entry.key());
                            totalTrackedSize.decrementAndGet();
                        }
                        deletes++;
                    }
                }
            } finally {
                lru.lock.unlock();
            }
        }

        long elapsed = System.nanoTime() - start;
        long totalOps = puts + deletes;
        if (totalOps > 0) {
            long perOpNanos = elapsed / totalOps;
            if (puts > 0) {
                writeCount.add(puts);
                totalWriteNanos.addAndGet(perOpNanos * puts);
            }
            if (deletes > 0) {
                deleteCount.add(deletes);
                totalDeleteNanos.addAndGet(perOpNanos * deletes);
            }
        }
    }

    @Override
    public void flush() throws StorageException {
        checkNotClosed();
        saveToDisk();
    }

    @Override
    public void close() throws StorageException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }

        // Phase-3 audit fix: cancel + await any in-flight prefetch
        // load so it does not race the saveToDisk() below and write
        // into a "closed" engine. Pre-fix, the load could continue
        // populating `map` and `lruSources[]` after `closed=true`,
        // wasting CPU + potentially confusing test assertions.
        java.util.concurrent.CompletableFuture<Void> pf = prefetchFuture;
        if (pf != null && !pf.isDone()) {
            pf.cancel(true);
            try {
                pf.get(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception e) {
                logger.debug("prefetchFuture did not complete within 5s on close: {}",
                        e.toString());
            }
        }

        logger.info("[HashEngine][{}] closing (writes={}, nearCapacity={}, capacityDrops={})",
                engineId, writeCount.sum(),
                nearCapacityEvents.get(), capacityDropEvents.get());

        saveToDisk();

        logger.info("[HashEngine][{}] closed. Final size: {} entries",
                engineId, map.size());
    }

    @Override
    public EngineType getType() {
        return EngineType.HASH_TABLE;
    }

    @Override
    public EngineMetrics getMetrics() {
        long reads   = readCount.sum();
        long writes  = writeCount.sum();
        long deletes = deleteCount.sum();

        double avgReadMs = reads == 0 ? 0.0
                : (totalReadNanos.get() / 1_000_000.0) / reads;
        double avgWriteMs = writes == 0 ? 0.0
                : (totalWriteNanos.get() / 1_000_000.0) / writes;
        double avgDeleteMs = deletes == 0 ? 0.0
                : (totalDeleteNanos.get() / 1_000_000.0) / deletes;

        return new EngineMetrics(
                reads,
                writes,
                deletes,
                avgReadMs,
                avgWriteMs,
                avgDeleteMs,
                cacheHits.sum(),
                cacheMisses.sum()
        );
    }

    @Override
    public boolean isHealthy() {
        return !closed.get();
    }

    @Override
    public long appliedSeq() {
        return appliedSeq.get();
    }

    @Override
    public void setAppliedSeq(long seq) {
        appliedSeq.set(seq);
    }

    @Override
    public void applyBatchAndBumpSeq(List<WALEntry> batch) throws StorageException {
        checkNotClosed();
        if (batch == null || batch.isEmpty()) return;

        applyBatch(batch);
        flush();

        WALEntry last = batch.get(batch.size() - 1);
        appliedSeq.set(last.sequenceNumber());

        try {
            seqMeta.persist(appliedSeq.get());
        } catch (StorageException first) {
            try {
                seqMeta.persist(appliedSeq.get());
            } catch (StorageException retry) {
                throw new StorageException(
                    "appliedSeq=" + appliedSeq.get() + " persist failed after retry", retry);
            }
            logger.warn("appliedSeq={} persist succeeded on retry", appliedSeq.get());
        }
    }

    @Override
    public void commitAndBumpSeq(long seq) throws StorageException {
        checkNotClosed();

        if (seq <= appliedSeq.get()) {
            return;
        }
        flush();
        appliedSeq.set(seq);
        try {
            seqMeta.persist(appliedSeq.get());
        } catch (StorageException first) {
            try {
                seqMeta.persist(appliedSeq.get());
            } catch (StorageException retry) {
                throw new StorageException(
                    "appliedSeq=" + appliedSeq.get() + " persist failed after retry", retry);
            }
            logger.warn("appliedSeq={} persist succeeded on retry", appliedSeq.get());
        }
    }

    /**
     * Async-commit sidecar persistence: write the current
     * {@link #appliedSeq()} to disk without saving the in-memory
     * map to disk. Drives the {@link EngineSidecarCommitter}
     * background loop.
     */
    @Override
    public void persistAppliedSeq() throws StorageException {
        checkNotClosed();
        long current = appliedSeq.get();
        if (current == 0L) {
            return;
        }
        try {
            seqMeta.persist(current);
        } catch (StorageException first) {
            try {
                seqMeta.persist(current);
            } catch (StorageException retry) {
                throw new StorageException(
                    "appliedSeq=" + current + " persist failed after retry", retry);
            }
            logger.warn("appliedSeq={} persist succeeded on retry", current);
        }
    }

    public long size() {
        if (closed.get()) {
            return 0L;
        }
        return totalTrackedSize.get();
    }

    public long nearCapacityEvents() {
        return nearCapacityEvents.get();
    }

    public long capacityDropEvents() {
        return capacityDropEvents.get();
    }

    private synchronized void saveToDisk() throws StorageException {
        var snapshot = map.entrySet().stream().toList();

        try {
            if (tempFile.getParent() != null) {
                Files.createDirectories(tempFile.getParent());
            }
        } catch (IOException e) {
            throw new StorageException("Failed to create directory for HashEngine persistence", e);
        }

        try (var out = new DataOutputStream(
                Files.newOutputStream(tempFile))) {

            CRC32 headerCrc = new CRC32();

            out.writeInt(MAGIC);
            out.writeShort(VERSION);
            out.writeLong(snapshot.size());

            headerCrc.update(intToBytes(MAGIC));
            headerCrc.update(shortToBytes(VERSION));
            headerCrc.update(longToBytes(snapshot.size()));
            out.writeInt((int) headerCrc.getValue());

            for (var entry : snapshot) {
                byte[] keyBytes = entry.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                byte[] valBytes = entry.getValue();

                CRC32 entryCrc = new CRC32();
                entryCrc.update(keyBytes);
                entryCrc.update(valBytes);

                out.writeInt(keyBytes.length);
                out.write(keyBytes);
                out.writeInt(valBytes.length);
                out.write(valBytes);
                out.writeInt((int) entryCrc.getValue());
            }

            out.flush();

        } catch (IOException e) {
            throw new StorageException("Failed to write HashEngine to disk", e);
        }

        try {
            try {
                Files.move(tempFile, persistenceFile,
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                Files.move(tempFile, persistenceFile,
                        StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new StorageException(
                "Failed to rename hash-engine file: " + tempFile + " -> " + persistenceFile, e);
        }

        logger.debug("[HashEngine][{}] saved {} entries to disk",
                engineId, snapshot.size());
    }

    private void loadFromDisk() throws StorageException {
        if (!Files.exists(persistenceFile)) {
            logger.info("[HashEngine][{}] no persistence file found, starting empty", engineId);
            return;
        }

        // Bucket loaded entries by stripe so we can lock each stripe once
        // and populate its LRU atomically. Without this, the per-stripe
        // LRU maps remain empty after a restart and per-stripe eviction
        // silently never triggers — totalTrackedSize tracks the global
        // count correctly but the LRU's per-stripe cap check
        // (`lru.size() >= perStripeCap`) sees 0 even though `map` may
        // hold millions of entries.
        @SuppressWarnings("unchecked")
        List<Map.Entry<String, byte[]>>[] byStripe = new List[STRIPE_COUNT];
        for (int i = 0; i < STRIPE_COUNT; i++) {
            byStripe[i] = new java.util.ArrayList<>();
        }

        int loaded  = 0;
        int skipped = 0;

        try (var in = new DataInputStream(
                Files.newInputStream(persistenceFile))) {

            int   magic   = in.readInt();
            short version = in.readShort();
            long  count   = in.readLong();
            int   crc     = in.readInt();

            if (magic != MAGIC) {
                throw new StorageException(
                    "HashEngine file corrupt: invalid magic 0x" +
                    Integer.toHexString(magic));
            }
            if (version != VERSION) {
                throw new StorageException(
                    "HashEngine file version mismatch: expected " +
                    VERSION + ", got " + version);
            }

            CRC32 headerCrc = new CRC32();
            headerCrc.update(intToBytes(magic));
            headerCrc.update(shortToBytes(version));
            headerCrc.update(longToBytes(count));

            if ((int) headerCrc.getValue() != crc) {
                throw new StorageException(
                    "HashEngine file corrupt: header CRC mismatch");
            }

            for (long i = 0; i < count; i++) {
                try {
                    int keyLen = in.readInt();
                    byte[] keyBytes = in.readNBytes(keyLen);
                    int valLen = in.readInt();
                    byte[] valBytes = in.readNBytes(valLen);
                    int entryCrc = in.readInt();

                    CRC32 ec = new CRC32();
                    ec.update(keyBytes);
                    ec.update(valBytes);

                    if ((int) ec.getValue() != entryCrc) {
                        logger.warn("[HashEngine][{}] entry {} CRC mismatch, skipping", engineId, i);
                        skipped++;
                        continue;
                    }

                    String key = new String(keyBytes,
                            java.nio.charset.StandardCharsets.UTF_8);
                    int stripe = key.hashCode() & STRIPE_MASK;
                    byStripe[stripe].add(new java.util.AbstractMap.SimpleEntry<>(key, valBytes));
                    map.put(key, valBytes);
                    loaded++;

                } catch (IOException e) {
                    logger.warn("[HashEngine][{}] failed to read entry {}, stopping load early", engineId, i);
                    break;
                }
            }

        } catch (IOException e) {
            throw new StorageException(
                "Failed to read HashEngine from disk", e);
        }

        // Populate each stripe's LRU under its lock. We skip the per-
        // stripe cap check here: the on-disk file was a previously
        // valid snapshot, and over-evicting during recovery would
        // produce a smaller working set than the previous shutdown.
        for (int s = 0; s < STRIPE_COUNT; s++) {
            List<Map.Entry<String, byte[]>> stripeEntries = byStripe[s];
            if (stripeEntries.isEmpty()) {
                continue;
            }
            LRUSource lru = lruSources[s];
            lru.lock.lock();
            try {
                for (Map.Entry<String, byte[]> e : stripeEntries) {
                    lru.put(e.getKey(), e.getValue().clone());
                }
            } finally {
                lru.lock.unlock();
            }
        }

        logger.info("[HashEngine][{}] loaded {} entries ({} skipped/corrupt)",
                engineId, loaded, skipped);
        this.totalTrackedSize.set(loaded);
    }

    private void checkCapacity() throws StorageException {
        long current  = totalTrackedSize.get();
        long warning  = config.warningCapacity();
        long drop     = config.dropCapacity();

        if (current >= drop) {
            capacityDropEvents.incrementAndGet();
            logger.warn("[HashEngine][{}] at capacity {}/{}, rejecting write",
                    engineId, current, config.maxEntries());
            throw new StorageException(
                "HashEngine at capacity: " + current +
                "/" + config.maxEntries());
        }

        if (current >= warning) {
            nearCapacityEvents.incrementAndGet();
            logger.warn("[HashEngine][{}] near capacity {}/{} ({}%)",
                    engineId, current, config.maxEntries(),
                    (current * 100) / config.maxEntries());
        }
    }

    private void checkNotClosed() {
        if (closed.get()) {
            throw new StorageException("HashEngine is closed");
        }
    }

    private static byte[] intToBytes(int v) {
        return new byte[]{
            (byte)(v >> 24), (byte)(v >> 16),
            (byte)(v >> 8),  (byte) v
        };
    }

    private static byte[] shortToBytes(short v) {
        return new byte[]{ (byte)(v >> 8), (byte) v };
    }

    private static byte[] longToBytes(long v) {
        return new byte[]{
            (byte)(v >> 56), (byte)(v >> 48),
            (byte)(v >> 40), (byte)(v >> 32),
            (byte)(v >> 24), (byte)(v >> 16),
            (byte)(v >>  8), (byte) v
        };
    }
}