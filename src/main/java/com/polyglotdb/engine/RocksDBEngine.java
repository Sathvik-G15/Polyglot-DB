package com.polyglotdb.engine;

import com.polyglotdb.core.*;
import com.polyglotdb.wal.WALEntry;
import org.rocksdb.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * LSM-Tree storage engine backed by RocksDB.
 *
 * <p>RocksDB is an embedded key-value store based on LSM-Tree (Log-Structured
 * Merge-tree) architecture. It is optimized for write-heavy workloads because
 * all writes go to a memory-resident memtable first, then flush to disk as
 * sorted SST files during compaction.
 *
 * <p><b>Durability Model:</b> This engine does NOT provide its own durability.
 * Instead, durability is provided by the external WAL layer (see {@link WAL}).
 * This design avoids double write amplification where each mutation would
 * otherwise be written twice (once to RocksDB's WAL, once to our WAL).
 *
 * <p>To maintain correctness, the caller must follow this protocol:
 * <ol>
 *   <li>Write to WAL and fsync it (guarantees durability)</li>
 *   <li>Write to this engine (goes to memtable only, not yet durable)</li>
 *   <li>Call {@link #flush()} to force memtable data to SST files (now durable)</li>
 *   <li>Only THEN call {@link com.polyglotdb.wal.WALIndex#evictUpToSequence(long)}
 *       to release WAL index entries</li>
 * </ol>
 *
 * <p>If RocksDB's internal WAL were enabled, every write would hit disk twice:
 * once for our WAL fsync, and once for RocksDB's WAL fsync. Disabling it halves
 * write amplification while still achieving durability through our WAL.
 *
 * <p><b>Thread Safety:</b> All public methods are thread-safe. The {@code closed}
 * flag is volatile to ensure visibility across threads. Native RocksDB operations
 * are thread-safe after the DB is opened.
 */
public class RocksDBEngine implements StorageEngine, EnginePersistenceContract {

    private static final Logger logger = LoggerFactory.getLogger(RocksDBEngine.class);

    // RocksDB database instance - the main handle for all KV operations.
    // Non-final so that snapshot install can reopen against a fresh directory.
    private RocksDB db;

    // Configuration options for RocksDB - controls behavior like compression,
    // memtable size, background threads. Must be closed to release native memory.
    // Non-final so snapshot install (reopenAfterInstall) can recreate them after
    // close() released the native resources.
    private Options options;

    // Write options with WAL disabled - passed to every put/delete call.
    // Disabling WAL avoids double write amplification (see class javadoc above).
    // Must be closed to release native memory. Non-final for the same reason.
    private WriteOptions writeOptions;

    // Path where RocksDB stores its data files (SST files, manifest, etc.)
    private final Path dbPath;

    // Metrics: LongAdder is used instead of AtomicLong because it reduces
    // contention under high concurrent access. Eachadder spreads updates
    // across per-thread counters before merging, making increment() faster.
    private final LongAdder readCount = new LongAdder();
    private final LongAdder writeCount = new LongAdder();
    private final LongAdder deleteCount = new LongAdder();

    // Accumulated latency in nanoseconds for each operation type.
    // AtomicLong is appropriate here because we only update after operation
    // completes (single writer per call), and reads are infrequent.
    private final AtomicLong totalReadTimeNanos = new AtomicLong(0);
    private final AtomicLong totalWriteTimeNanos = new AtomicLong(0);
    private final AtomicLong totalDeleteTimeNanos = new AtomicLong(0);

    private final AppliedSeqMeta seqMeta;
    private final AtomicLong appliedSeq = new AtomicLong(0L);

    // Volatile flag to track close state. Volatile ensures visibility of
    // the closed state to all threads immediately after close() is called.
    // This prevents operations on a closed database.
    private volatile boolean closed = false;

    // Static initializer loads the RocksDB native library (rocksdbjni.dll/.so).
    // This must happen once per JVM lifetime before any RocksDB operations.
    // The library is loaded into memory once and shared across all instances.
    static {
        RocksDB.loadLibrary();
    }

    /**
     * Creates and opens a RocksDB engine at the specified path.
     *
     * <p>If the directory does not exist, it is created. If the database
     * already exists at that path, it is opened and ready for reads/writes.
     *
     * <p>This constructor performs blocking I/O to create directories and
     * open the database. The directory creation uses {@link Files#createDirectories}
     * which is atomic on POSIX systems (creates all missing parents).
     *
     * @param dbPath directory where RocksDB will store its data files
     * @throws StorageException if directory creation fails or RocksDB fails to open
     */
    public RocksDBEngine(Path dbPath) throws StorageException {
        this.dbPath = dbPath;

        // Ensure the parent directory exists before opening RocksDB.
        // RocksDB itself can create the DB dir, but we need the parent
        // (e.g., "./data/rocksdb") to exist first. IOException is wrapped
        // in StorageException since it's a recoverable condition.
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new StorageException("Failed to create DB directory: " + dbPath, e);
        }

        // Configure RocksDB options for optimal performance as an LSM tree.
        //
        // setCreateIfMissing(true): If no database exists at dbPath, create one.
        // If false, RocksDB would throw an exception on first open - useful to
        // catch accidental wrong path configs in production.
        //
        // setWriteBufferSize(256 * 1024 * 1024): 256MB memtable size. Larger
        // memtables batch more writes before flushing, reducing flush I/O.
        // Phase-4 tuning: doubled from the 64MB Phase-1 default.
        //
        // setMaxBackgroundJobs: Number of background flush + compaction threads.
        // Set to (CPU cores - 1, min 4) — Phase-4 tuning. Phase-1 used a static
        // 4; production deployments typically want to match available cores so
        // compaction can keep up with the ingest rate.
        //
        // setMaxOpenFiles(65536): RocksDB keeps up to this many SST file
        // descriptors open. The Phase-1 default (1000) caused repeated file
        // reopens at high key counts. 65536 matches the typical Linux
        // `ulimit -n` ceiling; Phase-4 lifts this.
        //
        // setCompressionType(LZ4_COMPRESSION): Compression algorithm for SST
        // files. LZ4 is fast with good compression ratio (2:1 typical). Using
        // compression reduces disk space and I/O at cost of slight CPU usage.
        // Other options: ZSTD (better compression, slower), no compression
        // (fastest but most disk I/O).
        //
        // setMaxWriteBufferNumber(3): Number of memtable instances before
        // flush stalls. Phase-1 default (2) creates a brief stall between
        // memtable rotations; 3 absorbs the rotation latency.
        //
        // setBlockBasedTableConfig: Bloom filter (10 bits/key) + LRU block
        // cache sized dynamically from maxMemory. Phase-1 had no filter and
        // small/block-cache settings; Phase-4 corrects both.
        this.options = buildOptions();

        // Create WriteOptions with WAL disabled.
        //
        // WHY DISABLE WAL? Our external WAL provides durability (see class javadoc).
        // If RocksDB WAL were enabled, every mutation would be written twice:
        //   1. Our WAL with fsync (durable, crash-safe)
        //   2. RocksDB WAL with fsync (also durable, redundant)
        //
        // This "double WAL" pattern wastes I/O bandwidth and halves throughput.
        // By disabling RocksDB WAL, we trust our WAL for durability. This is safe
        // because we call flush() before evicting WAL entries (see class javadoc).
        //
        // setDisableWAL(true): Disables the RocksDB internal WAL for these writes.
        this.writeOptions = buildWriteOptions();

        try {
            // Open the RocksDB database at the specified path with our options.
            // This is a blocking call that opens or creates the database.
            // On success, db is ready for get/put/delete operations.
            // On failure, we must close options to prevent native memory leak.
            this.db = RocksDB.open(options, dbPath.toString());

            this.seqMeta = new AppliedSeqMeta(dbPath);
            this.appliedSeq.set(this.seqMeta.load());

            logger.info("RocksDB engine opened at: {} (appliedSeq={})",
                    dbPath, this.appliedSeq.get());
        } catch (RocksDBException e) {
            // On open failure, we MUST close both WriteOptions and Options
            // to release native memory. Without this, the JVM process would
            // leak native memory (RocksDB allocates off-heap memory).
            // The close order doesn't matter here since we're about to throw.
            writeOptions.close();
            options.close();
            throw new StorageException("Failed to open RocksDB at: " + dbPath, e);
        }
    }

    /**
     * Stores a key-value pair in the database.
     *
     * <p>The value is written to the memtable (in-memory skiplist) and will
     * eventually be flushed to SST files during compaction. It is NOT durable
     * until {@link #flush()} is called. This is intentional - see class javadoc.
     *
     * <p>If the key already exists, its value is overwritten atomically within
     * the memtable. Old versions are cleaned up during compaction.
     *
     * <p>This method is thread-safe. Multiple threads can call put() concurrently.
     *
     * @param key   the key to store (must not be null or empty)
     * @param value the value bytes (must not be null)
     * @throws StorageException if the write fails or the engine is closed
     */
    @Override
    public void put(String key, byte[] value) throws StorageException {
        checkNotClosed(); // ensure we don't write to a closed database

        long startTime = System.nanoTime(); // record start time for latency metric

        try {
            // Convert key string to bytes using UTF-8 encoding.
            // This allocation is unavoidable since our StorageEngine interface
            // uses String keys. The alternative (accepting byte[] keys) would
            // require changing the interface. This is a known performance trade-off.
            //
            // Use writeOptions which has WAL disabled to avoid double write
            // amplification (see constructor comments).
            db.put(writeOptions, key.getBytes(UTF_8), value);

            // Record write latency. Division by count happens in getMetrics().
            // We use nanoseconds for precision; division to ms happens there.
            totalWriteTimeNanos.addAndGet(System.nanoTime() - startTime);
            writeCount.increment();
        } catch (RocksDBException e) {
            throw new StorageException("Put failed for key: " + key, e);
        }
    }

    /**
     * Retrieves the value associated with a key.
     *
     * <p>Searches the memtable first (most recent), then SST files on disk
     * (via RocksDB's internal bloom filters and index). Returns null if
     * the key does not exist.
     *
     * <p>Read latency is measured from call start to value return (excluding
     * any data copying). Includes time to check memtable, bloom filter,
     * index lookup, and potential SST file I/O.
     *
     * @param key the key to look up (must not be null)
     * @return the value bytes, or null if key does not exist
     * @throws StorageException if the read fails or the engine is closed
     */
    @Override
    public byte[] get(String key) throws StorageException {
        checkNotClosed(); // ensure we don't read from a closed database
        long startTime = System.nanoTime(); // record start time for latency metric

        try {
            // RocksDB's get() searches memtable first, then SST files.
            // It uses bloom filters to skip irrelevant SST files quickly.
            // Returns null if key not found in any layer.
            byte[] value = db.get(key.getBytes(UTF_8));

            totalReadTimeNanos.addAndGet(System.nanoTime() - startTime);
            readCount.increment();
            return value;
        } catch (RocksDBException e) {
            throw new StorageException("Get failed for key: " + key, e);
        }
    }

    /**
     * Deletes a key-value pair from the database.
     *
     * <p>Internally, RocksDB writes a "tombstone" entry rather than immediately
     * removing the key. The tombstone marks the key as deleted in the memtable,
     * and during compaction, keys with tombstones are dropped. This ensures
     * consistency with concurrent readers (no partial states visible).
     *
     * <p>Like put(), the delete is not durable until flush() is called.
     *
     * <p>Thread-safe. Multiple threads can call delete() concurrently.
     *
     * @param key the key to delete (must not be null)
     * @throws StorageException if the delete fails or the engine is closed
     */
    @Override
    public void delete(String key) throws StorageException {
        checkNotClosed(); // ensure we don't delete from a closed database
        long startTime = System.nanoTime(); // record start time for latency metric

        try {
            // Write a tombstone using writeOptions with WAL disabled.
            // See put() comments for why writeOptions has WAL disabled.
            db.delete(writeOptions, key.getBytes(UTF_8));

            totalDeleteTimeNanos.addAndGet(System.nanoTime() - startTime);
            deleteCount.increment();
        } catch (RocksDBException e) {
            throw new StorageException("Delete failed for key: " + key, e);
        }
    }

    /**
     * Applies a batch of operations atomically using RocksDB WriteBatch.
     * This provides significant throughput improvements over individual puts/deletes.
     *
     * @param batch the operations to apply
     * @throws StorageException if the write batch fails
     */
    @Override
    public void applyBatch(java.util.List<com.polyglotdb.wal.WALEntry> batch) throws StorageException {
        checkNotClosed();
        long startTime = System.nanoTime();

        try (WriteBatch writeBatch = new WriteBatch()) {
            int puts = 0;
            int deletes = 0;

            for (com.polyglotdb.wal.WALEntry entry : batch) {
                if (entry.isPut()) {
                    writeBatch.put(entry.key().getBytes(UTF_8), entry.value());
                    puts++;
                } else if (entry.isDelete()) {
                    writeBatch.delete(entry.key().getBytes(UTF_8));
                    deletes++;
                }
            }

            db.write(writeOptions, writeBatch);

            long elapsedNanos = System.nanoTime() - startTime;
            int totalOps = puts + deletes;

            if (totalOps > 0) {
                if (puts > 0) {
                    writeCount.add(puts);
                    totalWriteTimeNanos.addAndGet((elapsedNanos / totalOps) * puts);
                }
                if (deletes > 0) {
                    deleteCount.add(deletes);
                    totalDeleteTimeNanos.addAndGet((elapsedNanos / totalOps) * deletes);
                }
            }

        } catch (RocksDBException e) {
            throw new StorageException("ApplyBatch failed", e);
        }
    }

    /**
     * Flushes all memtables to durable SST files.
     *
     * <p><b>Why is this necessary?</b>
     *
     * <p>Without flush(), all put/delete calls only write to the memtable
     * (memory). If the process crashes, the memtable data is lost even though
     * our WAL would claim those entries were durable (they were fsynced to WAL).
     * This would cause inconsistency on recovery: WAL shows entries that the
     * engine never persisted.
     *
     * <p><b>Correct Usage Pattern:</b>
     *
     * <p>The caller must call flush() AND wait for it to succeed before
     * evicting WAL index entries via {@link WALIndex#evictUpToSequence(long)}:
     * <pre>
     * // 1. Write to WAL and fsync (durable)
     * wal.append(...);
     * wal.sync();
     *
     * // 2. Write to engine (memtable only, not yet durable)
     * engine.put(key, value);
     *
     * // 3. Flush memtable to SST files (now durable in RocksDB)
     * engine.flush();
     *
     * // 4. NOW safe to evict - engine has the data durably
     * walIndex.evictUpToSequence(lastSequence);
     * </pre>
     *
     * <p><b>How flush() works:</b>
     *
     * <p>It iterates over all memtables and writes them as SST files to disk
     * using {@link FlushOptions#setWaitForFlush(boolean)}. The wait=true
     * parameter blocks until all data is written and synced to the file system
     * (not the OS page cache). This is slower but guarantees durability.
     *
     * <p>After flush(), the memtables are emptied and reused. Old SST files
     * remain on disk and are cleaned up during compaction.
     *
     * @throws StorageException if flush fails or the engine is closed
     */
    @Override
    public void flush() throws StorageException {
        checkNotClosed();

        try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            // setWaitForFlush(true) makes this a synchronous flush:
            // - Blocks until all memtables are written to SST files
            // - Ensures data hits the disk platter (not just OS page cache)
            // - Returns only after I/O is complete
            //
            // Without this, flush() would queue the flush and return immediately.
            // That's unsafe because we'd evict WAL entries before they're durable.
            //
            // FlushOptions is AutoCloseable - using try-with-resources ensures
            // native memory is released even if flush() throws.
            db.flush(flushOptions);
        } catch (RocksDBException e) {
            throw new StorageException("Flush failed", e);
        }
    }

    /**
     * Create a hardlink-based checkpoint of the RocksDB directory at {@code targetDir}.
     *
     * <p>Used by the Ratis state machine to implement snapshot installation.
     * The checkpoint is created concurrently with live writes — RocksDB's
     * Copy-on-Write semantics guarantee consistency without blocking mutations.
     *
     * @param targetDir directory where the snapshot SST files will be placed
     * @throws StorageException if checkpoint creation fails or engine is closed
     */
    public synchronized void createCheckpoint(Path targetDir) throws StorageException {
        checkNotClosed();
        if (targetDir == null) {
            throw new StorageException("targetDir cannot be null");
        }
        try {
            // RocksDB refuses to create a checkpoint into an existing directory.
            // Walk and delete all contents, then delete the directory itself,
            // so that RocksDB can re-create it.
            if (Files.exists(targetDir)) {
                try (var walk = Files.walk(targetDir, Integer.MAX_VALUE)) {
                    walk.sorted((a, b) -> b.compareTo(a))
                            .forEach(child -> {
                                try {
                                    Files.deleteIfExists(child);
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                            });
                }
            }
            // createCheckpoint expects the *parent* of the new database
            // directory to already exist. The directory passed becomes the
            // new database directory inside the parent; it must be created
            // by RocksDB itself (so we leave the path absent).
            Files.createDirectories(targetDir.getParent());
            try (Checkpoint checkpoint = Checkpoint.create(db)) {
                checkpoint.createCheckpoint(targetDir.toString());
            }
        } catch (RocksDBException | IOException e) {
            throw new StorageException("Failed to create RocksDB checkpoint at " + targetDir, e);
        }
    }

    private static void deleteRecursive(Path p) throws IOException {
        if (!Files.exists(p)) return;
        try (var stream = Files.walk(p)) {
            stream.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                    .forEach(child -> {
                        try { Files.deleteIfExists(child); }
                        catch (IOException ignored) {}
                    });
        }
    }

    /**
     * Replace this engine's on-disk directory with the contents of
     * {@code newDbPath} and reopen. Used during snapshot installation.
     *
     * <p>Crash-safe pattern:
     * <ol>
     *   <li>Close this engine (release file handles and native resources).</li>
     *   <li>Caller is expected to have moved {@code <dbPath>} → {@code <dbPath>-old} and
     *       {@code <newDbPath>} → {@code <dbPath>} before invoking this method.</li>
     *   <li>Reopen at {@link #dbPath}.</li>
     * </ol>
     *
     * <p>If reopen fails, this engine is left closed and the caller is responsible
     * for cleanup.
     *
     * @throws StorageException if reopen fails
     */
    public synchronized void reopenAfterInstall() throws StorageException {
        if (!closed) {
            // Defensive: only allow this when the engine was closed.
            close();
        }
        // close() released the native resources for options/writeOptions.
        // Recreate them before reopening — otherwise RocksDB.open() would
        // reuse closed native handles.
        this.options = buildOptions();
        this.writeOptions = buildWriteOptions();
        openInternal(dbPath);
        closed = false;
        logger.info("RocksDBEngine reopened at {}", dbPath);
    }

    private Options buildOptions() {
        int maxBackground = Math.max(4, Runtime.getRuntime().availableProcessors() - 1);
        return new Options()
                .setCreateIfMissing(true) // create DB if it doesn't exist
                .setWriteBufferSize(256 * 1024 * 1024) // 256MB memtable size
                .setMaxBackgroundJobs(maxBackground)
                .setMaxOpenFiles(65536) // max open file descriptors
                .setCompressionType(CompressionType.LZ4_COMPRESSION)
                .setMaxWriteBufferNumber(3)
                .setTableFormatConfig(buildBlockBasedTableConfig());
    }

    private WriteOptions buildWriteOptions() {
        return new WriteOptions()
                .setDisableWAL(true);
    }

    private void openInternal(Path path) throws StorageException {
        try {
            this.db = RocksDB.open(options, path.toString());
        } catch (RocksDBException e) {
            throw new StorageException("RocksDB reopen failed at " + path, e);
        }
    }

    /**
     * Returns the database path used by this engine. Used by the snapshot
     * install logic to know which directory to swap.
     */
    public Path getDbPath() {
        return dbPath;
    }

    /**
     * Closes the database and releases all resources.
     *
     * <p>This method is idempotent - calling it multiple times is safe.
     * After close(), all other operations throw StorageException.
     *
     * <p>Close order is important:
     * <ol>
     *   <li>Close the DB handle first (stops all new operations)</li>
     *   <li>Close WriteOptions to release native memory</li>
     *   <li>Close Options to release native memory</li>
     * </ol>
     *
     * <p>If close() throws (e.g., background compaction still running),
     * we log the error but still attempt to close the options to avoid
     * leaking native memory. The closed flag is set to prevent further use.
     *
     * @throws StorageException if the final sync or close fails
     */
    @Override
    public synchronized void close() throws StorageException {
        if (closed) {
            return;
        }

        logger.info("Closing RocksDB engine at: {}", dbPath);

        try {
            db.close();
        } catch (RuntimeException e) {
            logger.warn("RocksDB db.close() threw (background compaction in progress?): {}",
                    e.getMessage());
        }

        try {
            writeOptions.close();
        } catch (RuntimeException e) {
            logger.warn("RocksDB writeOptions.close() threw: {}", e.getMessage());
        }

        try {
            options.close();
        } catch (RuntimeException e) {
            logger.warn("RocksDB options.close() threw: {}", e.getMessage());
        }

        closed = true;
    }

    /**
     * Returns the type of this storage engine.
     *
     * @return {@link EngineType#LSM_TREE} since RocksDB is an LSM-tree based engine
     */
    @Override
    public EngineType getType() {
        return EngineType.LSM_TREE;
    }

    /**
     * Returns a snapshot of current performance metrics.
     *
     * <p>Metrics tracked:
     * <ul>
     *   <li>Total reads, writes, deletes (count)</li>
     *   <li>Average latency per operation (milliseconds)</li>
     *   <li>Cache hit/miss counts (TODO: not yet implemented)</li>
     * </ul>
     *
     * <p>The returned {@link EngineMetrics} is a immutable snapshot.
     * It does not reflect subsequent updates to the counters.
     *
     * <p>Latency calculation: we sum nanoseconds in totalXTimeNanos,
     * divide by count, then convert to milliseconds. Division order
     * (time first, then divide by count) prevents overflow for large
     * accumulated times.
     *
     * @return current metrics, never null
     */
    @Override
    public EngineMetrics getMetrics() {
        long reads = readCount.sum();   // snapshot of read count
        long writes = writeCount.sum(); // snapshot of write count
        long deletes = deleteCount.sum(); // snapshot of delete count

        // Calculate average latency in milliseconds.
        // Using nanoseconds for accuracy, dividing before ms conversion avoids
        // overflow in totalTimeNanos. Division by 1_000_000 converts ns to ms.
        //
        // Guard against division by zero: if no operations yet, avg is 0.0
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
            0,  // cacheHits - TODO: implement cache metrics
            0   // cacheMisses - TODO: implement cache metrics
        );
    }

    /**
     * Checks whether this engine is open and can serve requests.
     *
     * @return true if the engine is healthy (not closed), false otherwise
     */
    @Override
    public boolean isHealthy() {
        return !closed;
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
     * {@link #appliedSeq()} to disk without flushing the memtable.
     * Drives the {@link EngineSidecarCommitter} background loop.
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

    /**
     * Throws StorageException if this engine has been closed.
     *
     * <p>Called at the start of every public method that accesses the DB.
     * This provides fast-fail behavior rather than letting RocksDB throw
     * a native exception which would be harder to debug.
     *
     * @throws StorageException if the engine is closed
     */
    private void checkNotClosed() {
        if (closed) {
            throw new StorageException("Engine is closed");
        }
    }

    /**
     * Build a {@link BlockBasedTableConfig} tuned for read-heavy workloads.
     *
     * <p>Phase-4 wiring:
     * <ul>
     *   <li><b>Block-based table format</b> — RocksDB's default SST layout.
     *       Compatible with point lookups and range scans.</li>
     *   <li><b>Bloom filter (10 bits/key)</b> — RocksDB consults the filter
     *       before any SST probe, skipping irrelevant blocks. With 10 bits
     *       per key, false positives are ~1% which keeps read amplification
     *       near 1 even with millions of keys.</li>
     *   <li><b>Dynamically sized LRU block cache</b> — sized at
     *       {@code maxMemory/4} with a 256MB ceiling. The cache holds
     *       recently-read SST blocks so repeat reads never reach disk.
     *       {@code cacheNumShardBits=8} means 256 shards — eliminates
     *       contention between concurrent reader threads.</li>
     *   <li><b>16KB blocks</b> — best for the typical 100-1000 byte value
     *       range, balancing point-lookup latency vs. scan throughput.</li>
     * </ul>
     *
     * <p>Returns a freshly-allocated {@link BlockBasedTableConfig}; the
     * caller-controls lifetime via {@code setTableFormatConfig} which
     * retains it natively.
     */
    private BlockBasedTableConfig buildBlockBasedTableConfig() {
        Runtime rt = Runtime.getRuntime();
        long maxMem = rt.maxMemory();
        // Cap at 256MB; floors at 8MB for very small heaps.
        long cacheBytes = Math.max(8L * 1024 * 1024, Math.min(256L * 1024 * 1024,
            maxMem / 4));
        return new BlockBasedTableConfig()
            .setFilterPolicy(new BloomFilter(10))
            .setBlockCacheSize(cacheBytes)
            .setCacheNumShardBits(8)
            .setBlockSize(16 * 1024);
    }
}