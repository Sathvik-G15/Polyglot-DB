package com.polyglotdb.engine;

import com.polyglotdb.core.*;
import org.rocksdb.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * LSM-Tree storage engine backed by RocksDB.
 *
 * <p>RocksDB is an LSM-Tree based storage engine optimized for
 * write-heavy workloads and bulk inserts.
 *
 * <p>Thread safety: all public methods are thread-safe.
 */
public class RocksDBEngine implements StorageEngine {

    private static final Logger logger = LoggerFactory.getLogger(RocksDBEngine.class);

    private final RocksDB db;
    private final Options options;
    private final Path dbPath;

    // Metrics
    private final LongAdder readCount = new LongAdder();
    private final LongAdder writeCount = new LongAdder();
    private final LongAdder deleteCount = new LongAdder();
    private final AtomicLong totalReadTimeNanos = new AtomicLong(0);
    private final AtomicLong totalWriteTimeNanos = new AtomicLong(0);
    private final AtomicLong totalDeleteTimeNanos = new AtomicLong(0);

    private volatile boolean closed = false;

    static {
        RocksDB.loadLibrary();
    }

    /**
     * Create and open a RocksDB engine at the given path.
     * Creates the directory if it does not exist.
     *
     * @param dbPath directory for RocksDB files
     * @throws StorageException if the directory cannot be created
     *                          or RocksDB fails to open
     */
    public RocksDBEngine(Path dbPath) throws StorageException {
        this.dbPath = dbPath;

        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new StorageException("Failed to create DB directory: " + dbPath, e);
        }

        this.options = new Options()
            .setCreateIfMissing(true)
            .setWriteBufferSize(64 * 1024 * 1024)
            .setMaxBackgroundJobs(4)
            .setMaxOpenFiles(1000)
            .setCompressionType(CompressionType.LZ4_COMPRESSION);

        try {
            this.db = RocksDB.open(options, dbPath.toString());
            logger.info("RocksDB engine opened at: {}", dbPath);
        } catch (RocksDBException e) {
            options.close(); // prevent native memory leak
            throw new StorageException("Failed to open RocksDB at: " + dbPath, e);
        }
    }

    /**
     * {@inheritDoc}
     * Measures and records write latency for metrics.
     */
    @Override
    public void put(String key, byte[] value) throws StorageException {
        checkNotClosed();
        long startTime = System.nanoTime();
        try {
            db.put(key.getBytes(UTF_8), value);
            totalWriteTimeNanos.addAndGet(System.nanoTime() - startTime);
            writeCount.increment();
        } catch (RocksDBException e) {
            throw new StorageException("Put failed for key: " + key, e);
        }
    }

    /**
     * {@inheritDoc}
     * Measures and records read latency for metrics.
     */
    @Override
    public byte[] get(String key) throws StorageException {
        checkNotClosed();
        long startTime = System.nanoTime();
        try {
            byte[] value = db.get(key.getBytes(UTF_8));
            totalReadTimeNanos.addAndGet(System.nanoTime() - startTime);
            readCount.increment();
            return value;
        } catch (RocksDBException e) {
            throw new StorageException("Get failed for key: " + key, e);
        }
    }

    /**
     * {@inheritDoc}
     * Measures and records delete latency for metrics.
     */
    @Override
    public void delete(String key) throws StorageException {
        checkNotClosed();
        long startTime = System.nanoTime();
        try {
            db.delete(key.getBytes(UTF_8));
            totalDeleteTimeNanos.addAndGet(System.nanoTime() - startTime);
            deleteCount.increment();
        } catch (RocksDBException e) {
            throw new StorageException("Delete failed for key: " + key, e);
        }
    }

    /**
     * {@inheritDoc}
     * Idempotent - safe to call multiple times.
     */
    @Override
    public synchronized void close() throws StorageException {
        if (closed) {
            return;
        }
        logger.info("Closing RocksDB engine at: {}", dbPath);
        db.close();
        options.close();
        closed = true;
    }

    /** {@inheritDoc} */
    @Override
    public EngineType getType() {
        return EngineType.LSM_TREE;
    }

    /** {@inheritDoc} */
    @Override
    public EngineMetrics getMetrics() {
        long reads = readCount.sum();
        long writes = writeCount.sum();

        double avgReadMs = reads == 0 ? 0.0 :
            (totalReadTimeNanos.get() / 1_000_000.0) / reads;
        double avgWriteMs = writes == 0 ? 0.0 :
            (totalWriteTimeNanos.get() / 1_000_000.0) / writes;

        return new EngineMetrics(
            reads,
            writes,
            deleteCount.sum(),
            avgReadMs,
            avgWriteMs,
            0,  // TODO: implement cache metrics
            0
        );
    }

    /** {@inheritDoc} */
    @Override
    public boolean isHealthy() {
        return !closed;
    }

    /**
     * Throws if the engine has been closed.
     */
    private void checkNotClosed() {
        if (closed) {
            throw new StorageException("Engine is closed");
        }
    }
}