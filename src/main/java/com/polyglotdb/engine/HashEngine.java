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
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.zip.CRC32;

public class HashEngine implements StorageEngine, EnginePersistenceContract {

    private static final Logger logger = LoggerFactory.getLogger(HashEngine.class);

    private static final int  MAGIC   = 0x48415348;
    private static final short VERSION = 1;

    private final ConcurrentHashMap<String, byte[]> map;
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

    public HashEngine(Path dataDir) throws StorageException {
        this(dataDir, HashEngineConfig.defaults());
    }

    public HashEngine(Path dataDir, HashEngineConfig config) throws StorageException {
        this.dataDir         = dataDir;
        this.config          = config;
        this.engineId        = dataDir.getFileName().toString();
        this.persistenceFile = dataDir.resolve("hash-engine.dat");
        this.tempFile        = dataDir.resolve("hash-engine.dat.tmp");
        this.map             = new ConcurrentHashMap<>();

        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException(
                "Failed to create data directory: " + dataDir, e);
        }

        loadFromDisk();

        this.seqMeta = new AppliedSeqMeta(dataDir);
        this.appliedSeq.set(this.seqMeta.load());

        logger.info("[HashEngine][{}] opened (maxEntries={}, loaded={} entries, appliedSeq={})",
                engineId, config.maxEntries(), map.size(), this.appliedSeq.get());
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
        map.put(key, value.clone());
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
        map.remove(key);
        totalDeleteNanos.addAndGet(System.nanoTime() - start);
        deleteCount.increment();
    }

    public void remove(String key) throws StorageException {
        checkNotClosed();

        if (key == null) {
            throw new IllegalArgumentException("Key cannot be null");
        }

        map.remove(key);
    }

    @Override
    public void applyBatch(List<WALEntry> batch) throws StorageException {
        checkNotClosed();

        if (batch == null || batch.isEmpty()) {
            return;
        }

        long start = System.nanoTime();
        int puts    = 0;
        int deletes = 0;

        for (WALEntry entry : batch) {
            if (entry.isPut()) {
                try {
                    checkCapacity();
                    map.put(entry.key(), entry.value().clone());
                    puts++;
                } catch (StorageException e) {
                    logger.warn("[HashEngine][{}] capacity exceeded during batch, skipping remaining puts. processed={} puts so far",
                            engineId, puts);
                    break;
                }
            } else if (entry.isDelete()) {
                map.remove(entry.key());
                deletes++;
            }
        }

        long elapsed = System.nanoTime() - start;
        int totalOps = puts + deletes;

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
        } catch (StorageException e) {
            logger.warn("Failed to persist appliedSeq={} — engine state is valid, recovery will reconcile",
                    appliedSeq.get(), e);
        }
    }

    public long size() {
        if (closed.get()) {
            return 0L;
        }
        return map.size();
    }

    public long nearCapacityEvents() {
        return nearCapacityEvents.get();
    }

    public long capacityDropEvents() {
        return capacityDropEvents.get();
    }

    private void saveToDisk() throws StorageException {
        var snapshot = map.entrySet().stream().toList();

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
            Files.move(tempFile, persistenceFile,
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new StorageException(
                "Failed to atomically rename hash-engine file", e);
        }

        logger.debug("[HashEngine][{}] saved {} entries to disk",
                engineId, snapshot.size());
    }

    private void loadFromDisk() throws StorageException {
        if (!Files.exists(persistenceFile)) {
            logger.info("[HashEngine][{}] no persistence file found, starting empty", engineId);
            return;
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

        logger.info("[HashEngine][{}] loaded {} entries ({} skipped/corrupt)",
                engineId, loaded, skipped);
    }

    private void checkCapacity() throws StorageException {
        long current  = map.size();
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