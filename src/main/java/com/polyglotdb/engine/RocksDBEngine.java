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

    private final RocksDB db;  // instance of RocksDB
    private final Options options; // options for RocksDB
    private final Path dbPath; // path to RocksDB

    // Metrics
    private final LongAdder readCount = new LongAdder();
    private final LongAdder writeCount = new LongAdder();
    private final LongAdder deleteCount = new LongAdder();
    private final AtomicLong totalReadTimeNanos = new AtomicLong(0);
    private final AtomicLong totalWriteTimeNanos = new AtomicLong(0);
    private final AtomicLong totalDeleteTimeNanos = new AtomicLong(0);

    private volatile boolean closed = false;

    // this static class loads the rocksDB c++ library to memory at runtime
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
    // RocksDB constructor
    public RocksDBEngine(Path dbPath) throws StorageException {
        this.dbPath = dbPath;

        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new StorageException("Failed to create DB directory: " + dbPath, e);
        }

        this.options = new Options()
                .setCreateIfMissing(true) // if the database doesn't exist at this path, create it. If false, RocksDB would throw an error on a new path.
                .setWriteBufferSize(64 * 1024 * 1024) // Size of the in-memory write buffer (memtable). Set to 64MB.
                .setMaxBackgroundJobs(4) // Number of background threads RocksDB can use for compactions. Set to 4.
                .setMaxOpenFiles(1000) // Maximum number of files that can be open at once. Set to 1000.
                .setCompressionType(CompressionType.LZ4_COMPRESSION); // Compression algorithm to use for data stored in RocksDB. Set to LZ4_COMPRESSION.

        try {
            this.db = RocksDB.open(options, dbPath.toString()); // opens or creates the database at the specified path with the given options.
            logger.info("RocksDB engine opened at: {}", dbPath); // log that the RocksDB engine has been opened at the specified path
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
        checkNotClosed(); // checks if the engine is closed
        long startTime = System.nanoTime(); // records the start time of the write operation
        try {
            db.put(key.getBytes(UTF_8), value); // puts the key-value pair in the database
            totalWriteTimeNanos.addAndGet(System.nanoTime() - startTime); // adds the time taken for the write operation to the total write time
            writeCount.increment(); // increments the write count
        } catch (RocksDBException e) {
            throw new StorageException("Put failed for key: " + key, e); // throws an exception if the put operation fails
        }
    }

    /**
     * {@inheritDoc}
     * Measures and records read latency for metrics.
     */
    @Override
    public byte[] get(String key) throws StorageException {
        checkNotClosed(); // checks if the engine is closed
        long startTime = System.nanoTime(); // records the start time of the read operation
        try {
            byte[] value = db.get(key.getBytes(UTF_8)); // gets the value associated with the key
            totalReadTimeNanos.addAndGet(System.nanoTime() - startTime); // adds the time taken for the read operation to the total read time
            readCount.increment(); // increments the read count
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
        checkNotClosed(); // checks if the engine is closed
        long startTime = System.nanoTime(); // records the start time of the delete operation
        try {
            db.delete(key.getBytes(UTF_8)); // deletes the key-value pair from the database
            totalDeleteTimeNanos.addAndGet(System.nanoTime() - startTime); // adds the time taken for the delete operation to the total delete time
            deleteCount.increment(); // increments the delete count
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
        if (closed) { // checks if the engine is already closed
            return; // returns if the engine is already closed
        }
        logger.info("Closing RocksDB engine at: {}", dbPath); // logs that the RocksDB engine is being closed
        db.close(); // closes the RocksDB engine
        options.close(); // closes the options
        closed = true; // sets the closed flag to true
    }

    /** {@inheritDoc} */
    @Override
    public EngineType getType() {
        return EngineType.LSM_TREE; // returns the type of the engine as LSM tree 
    }

    /** {@inheritDoc} */
    @Override
public EngineMetrics getMetrics() {
    long reads = readCount.sum();
    long writes = writeCount.sum();
    long deletes = deleteCount.sum();

    double avgReadMs = reads == 0 ? 0.0 :
        (totalReadTimeNanos.get() / 1_000_000.0) / reads;
    double avgWriteMs = writes == 0 ? 0.0 :
        (totalWriteTimeNanos.get() / 1_000_000.0) / writes;
    double avgDeleteMs = deletes == 0 ? 0.0 :
        (totalDeleteTimeNanos.get() / 1_000_000.0) / deletes;

    return new EngineMetrics(
        reads,
        writes,
        deletes,
        avgReadMs,
        avgWriteMs,
        avgDeleteMs,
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
        if (closed) { // checks if the engine is closed
            throw new StorageException("Engine is closed"); // throws an exception if the engine is closed
        }
    }
}