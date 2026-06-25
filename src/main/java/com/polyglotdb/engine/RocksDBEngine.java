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
 * LSM-Tree storage engine using RocksDB.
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
    
    private volatile boolean closed = false;
    
    static {
        RocksDB.loadLibrary();
    }
    
    /**
     * Create a new RocksDB engine.
     * @param dbPath directory for database files
     * @throws StorageException if initialization fails
     */
    public RocksDBEngine(Path dbPath) throws StorageException {
        this.dbPath = dbPath;
        
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new StorageException("Failed to create DB directory", e);
        }
        
        this.options = new Options()
            .setCreateIfMissing(true)
            .setWriteBufferSize(64 * 1024 * 1024)  // 64MB MemTable
            .setMaxBackgroundJobs(4)
            .setMaxOpenFiles(1000)
            .setCompressionType(CompressionType.LZ4_COMPRESSION);
        
        try {
            this.db = RocksDB.open(options, dbPath.toString());
            logger.info("RocksDB engine opened at: {}", dbPath);
        } catch (RocksDBException e) {
            throw new StorageException("Failed to open RocksDB", e);
        }
    }
    
    @Override
    public void put(String key, byte[] value) throws StorageException {
        checkNotClosed();
        
        long startTime = System.nanoTime();
        try {
            db.put(key.getBytes(UTF_8), value);
            writeCount.increment();
            totalWriteTimeNanos.addAndGet(System.nanoTime() - startTime);
        } catch (RocksDBException e) {
            throw new StorageException("Put failed for key: " + key, e);
        }
    }
    
    @Override
    public byte[] get(String key) throws StorageException {
        checkNotClosed();
        
        long startTime = System.nanoTime();
        try {
            byte[] value = db.get(key.getBytes(UTF_8));
            readCount.increment();
            totalReadTimeNanos.addAndGet(System.nanoTime() - startTime);
            return value;
        } catch (RocksDBException e) {
            throw new StorageException("Get failed for key: " + key, e);
        }
    }
    
    @Override
    public void delete(String key) throws StorageException {
        checkNotClosed();
        
        try {
            db.delete(key.getBytes(UTF_8));
            deleteCount.increment();
        } catch (RocksDBException e) {
            throw new StorageException("Delete failed for key: " + key, e);
        }
    }
    
    @Override
    public void close() throws StorageException {
        if (closed) {
            return;
        }
        
        logger.info("Closing RocksDB engine at: {}", dbPath);
        db.close();
        options.close();
        closed = true;
    }
    
    @Override
    public EngineType getType() {
        return EngineType.LSM_TREE;
    }
    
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
    
    @Override
    public boolean isHealthy() {
        return !closed;
    }
    
    private void checkNotClosed() {
        if (closed) {
            throw new StorageException("Engine is closed");
        }
    }
}