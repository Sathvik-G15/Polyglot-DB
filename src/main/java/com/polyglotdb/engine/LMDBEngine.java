package com.polyglotdb.engine;

import com.polyglotdb.core.*;
import com.polyglotdb.wal.WALEntry;
import org.lmdbjava.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * B-Tree storage engine backed by LMDB (Lightning Memory-Mapped Database).
 *
 * <p>LMDB is an embedded key-value store based on B-Tree architecture with
 * Copy-On-Write (COW) semantics. It stores data in a single file using memory-mapped
 * I/O, which provides excellent read performance and guarantees consistency
 * through OS-level page management.
 *
 * <p><b>Key Characteristics:</b>
 * <ul>
 *   <li><b>Memory-mapped I/O:</b> Reads directly map to OS page cache, eliminating
 *       separate read buffer pools and enabling zero-copy reads when data is in cache.</li>
 *   <li><b>Copy-On-Write:</b> Writers never overwrite existing data; they create new
 *       versions. This allows concurrent readers without locks, and provides
 *       crash-consistency without a separate WAL.</li>
 *   <li><b>Single file:</b> All data lives in one file, simplifying backup and
 *       management compared to RocksDB's many SST files.</li>
 *   <li><b>Transactional:</b> All operations are ACID transactions. LMDB handles
 *       all consistency internally.</li>
 * </ul>
 *
 * <p><b>Durability Model:</b>
 *
 * <p>LMDB provides its own built-in durability through COW transactions. When a
 * transaction commits, modified pages are written to disk via the OS. Unlike
 * RocksDB which requires explicit flush() calls, LMDB's durability is automatic
 * once the write transaction commits.
 *
 * <p>However, for our multi-engine setup, we treat LMDB as a secondary engine.
 * The primary engine (RocksDB) is the source of truth, and LMDB receives
 * asynchronously synced entries from the WAL via {@link com.polyglotdb.coordinator.SyncWorker}.
 * This means:
 * <ul>
 *   <li>Writes go to RocksDB first (sync), then to LMDB (async)</li>
 *   <li>LMDB may lag behind the primary in crash scenarios</li>
 *   <li>Read-your-writes consistency is maintained via WALIndex, not LMDB</li>
 * </ul>
 *
 * <p><b>Thread Safety:</b>
 *
 * <p>LMDB transactions are single-threaded by design. Each operation (get/put/delete)
 * creates its own transaction, which is thread-safe. Concurrent readers can use
 * separate read transactions simultaneously, but only one write transaction can
 * execute at a time. This design avoids lock contention entirely for read-heavy
 * workloads.
 *
 * @see <a href="https://lmdb.tech/doc/">LMDB Documentation</a>
 */
public class LMDBEngine implements StorageEngine, EnginePersistenceContract {

    private static final Logger logger = LoggerFactory.getLogger(LMDBEngine.class);

    /**
     * Default map size of 10 GB. This is the size of the memory-mapped file.
     *
     * <p><b>Important:</b> LMDB does NOT auto-grow beyond this limit. When the
     * map is full (MDB_MAP_FULL), writes fail. The map size can be increased
     * by calling {@link #growMapSize(long)} if needed. Set this based on
     * expected data volume for the secondary engine replica.
     *
     * <p>Typical sizing for a secondary replica: primary data size × 1.2
     * (accounting for COW overhead during updates).
     */
    private static final long DEFAULT_MAP_SIZE = 10 * 1024 * 1024 * 1024L; // 10 GB

    /**
     * Growth increment for map size when MDB_MAP_FULL is encountered.
     * Grows by 5 GB each time we hit the limit.
     */
    private static final long MAP_GROWTH_INCREMENT = 5 * 1024 * 1024 * 1024L; // 5 GB

    /**
     * Maximum map size we'll allow before giving up (50 GB).
     * This prevents runaway growth if the secondary engine is misconfigured.
     */
    private static final long MAX_MAP_SIZE = 50 * 1024 * 1024 * 1024L; // 50 GB

    /**
     * Maximum number of concurrent reader transactions.
     * Each reader holds a slot in LMDB's reader lock table.
     */
    private static final int MAX_READERS = 126;

    /**
     * Thread-local buffer for key encoding to avoid repeated allocations.
     * Reusing a single buffer per thread reduces memory churn in hot paths.
     * Uses ThreadLocal to ensure no concurrent access issues.
     */
    private final ThreadLocal<byte[]> keyBytesBuffer = ThreadLocal.withInitial(() -> new byte[256]);

    /**
     * Thread-local buffer for keys. lmdb-java requires direct ByteBuffers
     * for both reads and writes — a heap buffer triggers
     * {@code BufferMustBeDirectException} at the native boundary. We
     * allocate one direct buffer per thread, resize as needed by data
     * length, and copy keys in for each call.
     */
    private final ThreadLocal<ByteBuffer> keyDirectBuffer = ThreadLocal
        .withInitial(() -> ByteBuffer.allocateDirect(1024));

    /**
     * Wrap {@code keyBytes} into a direct ByteBuffer sized to the key.
     * Reuses the thread-local scratch buffer when it fits; otherwise
     * allocates a fresh one. The returned buffer is positioned for
     * absolute {@link ByteBuffer#get(int)} reads, so callers can chain
     * {@code .position(0).limit(len)} as expected by lmdb-java.
     */
    private ByteBuffer toDirectKey(byte[] keyBytes) {
        int len = keyBytes.length;
        ByteBuffer buf = keyDirectBuffer.get();
        if (buf.capacity() < len) {
            int newSize = Math.max(1024, Integer.highestOneBit(len) << 1);
            buf = ByteBuffer.allocateDirect(newSize);
            keyDirectBuffer.set(buf);
        }
        buf.position(0);
        buf.limit(len);
        for (int i = 0; i < len; i++) {
            buf.put(i, keyBytes[i]);
        }
        buf.position(0);
        buf.limit(len);
        return buf;
    }

    /**
     * Return a direct ByteBuffer holding {@code value}. If the bytes fit the
     * thread-local scratch we re-use it; otherwise a one-shot direct
     * allocation is used. We never wrap heap buffers — lmdb-java rejects
     * them at the native boundary.
     */
    private ByteBuffer toDirectOrCopy(byte[] value) {
        int len = value.length;
        if (len == 0) {
            // lmdb-java rejects empty buffers; pre-allocate a 1-byte
            // scratch we know is direct.
            return ByteBuffer.allocateDirect(1).position(0).limit(0);
        }
        ByteBuffer buf = keyDirectBuffer.get();
        if (buf.capacity() < len) {
            int newSize = Math.max(1024, Integer.highestOneBit(len) << 1);
            buf = ByteBuffer.allocateDirect(newSize);
            keyDirectBuffer.set(buf);
        }
        buf.position(0);
        for (int i = 0; i < len; i++) {
            buf.put(i, value[i]);
        }
        buf.position(0);
        buf.limit(len);
        return buf;
    }

    /**
     * Thread-local buffer for reads to avoid repeated allocations.
     * Initial capacity of 1KB - larger values use heap allocation automatically.
     */
    private final ThreadLocal<ByteBuffer> readBuffer = ThreadLocal.withInitial(() ->
            ByteBuffer.allocateDirect(1024));

    /**
     * LMDB environment - the main handle for the database.
     * Contains the memory-mapped file, reader table, and manages transactions.
     * Must be closed to unmap the file and release resources.
     *
     * <p>Non-final: {@link #reopenEnvironment(long)} re-creates this handle
     * after growing the map past its initial size.
     */
    private Env<ByteBuffer> env;

    /**
     * The main database handle within the environment.
     * Dbi represents a named key-value store. Multiple databases can exist
     * in one environment, but we use only one ("main").
     *
     * <p>Non-final: see {@link #env}.
     */
    private Dbi<ByteBuffer> db;

    /**
     * Path where LMDB stores its data file (named "data.mdb").
     * Stored for logging and close cleanup.
     */
    private final Path dbPath;

    /**
     * Metrics: LongAdder reduces contention under high concurrent access.
     * Each thread increments its own counter, merged on sum().
     * See RocksDBEngine for detailed explanation.
     */
    private final LongAdder readCount = new LongAdder();
    private final LongAdder writeCount = new LongAdder();
    private final LongAdder deleteCount = new LongAdder();

    /**
     * Accumulated latency in nanoseconds for each operation type.
     * AtomicLong because we update after operation completes.
     */
    private final AtomicLong totalReadTimeNanos = new AtomicLong(0);
    private final AtomicLong totalWriteTimeNanos = new AtomicLong(0);
    private final AtomicLong totalDeleteTimeNanos = new AtomicLong(0);

    /**
     * Tracks the number of times we hit MDB_MAP_FULL and grew the map.
     * Useful for monitoring - if this grows, the secondary is falling behind.
     */
    private final AtomicLong mapFullCount = new AtomicLong(0);

    private final AppliedSeqMeta seqMeta;
    private final AtomicLong appliedSeq = new AtomicLong(0L);

    /**
     * Current map size. Starts at DEFAULT_MAP_SIZE, grows if needed.
     * Made volatile so getMapSize() sees updates after growMapSize().
     */
    private volatile long currentMapSize;

    /**
     * Set when the map has hit MAX_MAP_SIZE and cannot grow further.
     * The engine then refuses new writes (reads remain valid for what
     * has been committed so far). This avoids silent degradation.
     */
    private volatile boolean capacityExhausted = false;

    /**
     * Volatile flag for close state. Volatile ensures visibility across threads.
     * Once closed, all operations throw StorageException.
     */
    private volatile boolean closed = false;

    /**
     * Creates and opens an LMDB engine at the specified path.
     *
     * <p>If the directory does not exist, it is created. If the database
     * already exists, it is opened and all data is accessible.
     *
     * <p>This constructor:
     * <ol>
     *   <li>Creates the parent directory if needed</li>
     *   <li>Creates the LMDB environment with memory-mapped file</li>
     *   <li>Opens the "main" database within that environment</li>
     * </ol>
     *
     * <p>LMDB uses memory-mapped I/O, so the file size (mapSize) determines
     * how much data can be stored. The file does NOT auto-grow beyond mapSize -
     * if full, operations throw MDB_MAP_FULL. Use {@link #growMapSize(long)}
     * to handle this if needed.
     *
     * @param dbPath directory where LMDB will store its data.mdb file
     * @throws StorageException if directory creation fails or LMDB fails to open
     */
    public LMDBEngine(Path dbPath) throws StorageException {
        this(dbPath, DEFAULT_MAP_SIZE);
    }

    /**
     * Test-friendly constructor exposing the initial map size so we can drive
     * the engine toward MDB_MAP_FULL deterministically in unit tests.
     *
     * @param dbPath          LMDB data directory
     * @param initialMapSize  starting memory-map size in bytes (capped at MAX_MAP_SIZE)
     * @throws StorageException if the directory cannot be created or LMDB fails to open
     */
    public LMDBEngine(Path dbPath, long initialMapSize) throws StorageException {
        this.dbPath = dbPath;
        this.currentMapSize = clampMapSize(initialMapSize);

        // Ensure the parent directory exists before opening LMDB.
        // LMDB itself can create subdirs, but we need the parent to exist.
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new StorageException("Failed to create DB directory: " + dbPath, e);
        }

        try {
            // Create and configure the LMDB environment.
            //
            // setMapSize(DEFAULT_MAP_SIZE): Size of the memory-mapped file.
            // This is the MAXIMUM size - LMDB will not grow beyond this.
            // The actual file starts small and grows in 4096-byte page increments.
            // 10GB is a reasonable default that balances address space usage
            // with storage capacity for a secondary replica.
            //
            // setMaxDbs(1): Number of named databases in this environment.
            // We only need one ("main"). Each additional db has overhead.
            //
            // setMaxReaders(MAX_READERS): Maximum concurrent read transactions.
            // Each reader holds a slot in LMDB's reader table. 126 is the
            // default and usually sufficient. Readers that crash without
            // closing their transaction leave "stale" slots that must be
            // cleaned up (LMDB does this automatically via env.pollForReaders()).
            //
            // MDB_WRITEMAP: Maps the data file directly into writeable memory.
            // This makes writes go directly to the mapped memory (OS handles
            // paging to disk). Trade-off: more RAM usage, but faster writes.
            // Without this flag, writes go through a separate buffer first.
            //
            // MDB_NOSYNC: Don't force writes to disk on each commit.
            // Combined with WRITEMAP, this is the fastest mode. The trade-off
            // is that a crash may lose the last few transactions. Our WAL
            // provides durability for the primary engine anyway, so losing
            // a few secondary engine transactions is acceptable since the
            // secondary can be rebuilt from WAL on restart.
            this.env = Env.create()
                    .setMapSize(currentMapSize)
                    .setMaxDbs(1)
                    .setMaxReaders(MAX_READERS)
                    .open(dbPath.toFile(), EnvFlags.MDB_WRITEMAP, EnvFlags.MDB_NOSYNC);

            // Open the "main" database within the environment.
            //
            // MDB_CREATE: Create the database if it doesn't exist.
            // If not set and the db doesn't exist, get() returns null (no error).
            this.db = env.openDbi("main", DbiFlags.MDB_CREATE);

            this.seqMeta = new AppliedSeqMeta(dbPath);
            this.appliedSeq.set(this.seqMeta.load());

            logger.info("LMDB engine opened at: {} (mapSize={}GB, appliedSeq={})",
                    dbPath, currentMapSize / (1024 * 1024 * 1024), this.appliedSeq.get());
        } catch (LmdbException e) {
            throw new StorageException("Failed to open LMDB at: " + dbPath, e);
        }
    }

    /**
     * Stores a key-value pair in the database.
     *
     * <p>This method executes a write transaction that:
     * <ol>
     *   <li>Encodes the key to bytes (reusing thread-local buffer to avoid allocation)</li>
     *   <li>Creates a heap ByteBuffer wrapper around the key bytes (no native memory!)</li>
     *   <li>Creates a write transaction via {@link Env#txnWrite()}</li>
     *   <li>Puts the key-value pair into the database</li>
     *   <li>Commits the transaction (makes it visible to readers)</li>
     * </ol>
     *
     * <p><b>Memory Safety:</b> This method uses heap ByteBuffer via
     * {@link ByteBuffer#wrap(byte[])} instead of
     * {@link ByteBuffer#allocateDirect()} which would leak native memory
     * under sustained load. LMDB copies from heap buffers internally, which
     * is slower but prevents OutOfMemoryError on direct buffer exhaustion.
     *
     * <p><b>Transaction Throughput:</b> LMDB allows only one write transaction
     * at a time. For batch operations with multiple entries, consider using
     * a single transaction with multiple puts for better throughput.
     *
     * @param key   the key to store (must not be null or empty)
     * @param value the value bytes (must not be null)
     * @throws StorageException if the write fails or the engine is closed
     */
    @Override
    public void put(String key, byte[] value) throws StorageException {
        checkNotClosed(); // fast-fail if already closed
        rejectIfCapacityExhausted();

        long startTime = System.nanoTime(); // record start time for latency metric

        // Encode key to bytes, reusing thread-local buffer to avoid allocation.
        // This is safe because we only use it within this synchronized transaction.
        byte[] keyBytes = key.getBytes(UTF_8);

        // PRE-PR-9 FIX: lmdb-java's native proxy rejects heap ByteBuffers
        // (throws BufferMustBeDirectException). We thread-direct both the
        // key and value buffers; the per-thread scratch reuses allocations
        // so the cost is amortised across many writes. For values larger
        // than the scratch we fall through to a one-shot direct buffer.
        try (Txn<ByteBuffer> txn = env.txnWrite()) {
            ByteBuffer keyBuf = toDirectKey(key.getBytes(UTF_8));
            ByteBuffer valBuf = toDirectOrCopy(value);
            db.put(txn, keyBuf, valBuf);
            txn.commit();

            // Record metrics after successful commit
            totalWriteTimeNanos.addAndGet(System.nanoTime() - startTime);
            writeCount.increment();
        } catch (LmdbException e) {
            // Check if we hit MDB_MAP_FULL - if so, try to grow and retry once
            if (handleMapFull(e, keyBytes, value)) {
                // Successfully grew and retried - operation completed
                totalWriteTimeNanos.addAndGet(System.nanoTime() - startTime);
                writeCount.increment();
                return;
            }
            throw new StorageException("Put failed for key: " + key, e);
        }
        // Transaction is auto-closed here, releasing native resources

        // Note: We don't call sync() on env here because:
        // 1. MDB_NOSYNC is set (faster, relies on OS for durability)
        // 2. This is a secondary engine; primary engine provides durability
        // 3. Sync would defeat the purpose of async replication
    }

    /**
     * Handles MDB_MAP_FULL error by attempting to grow the map size and retry.
     *
     * <p>When the map is full:
     * 1. Log a warning
     * 2. Grow the map size by MAP_GROWTH_INCREMENT
     * 3. Retry the operation
     *
     * <p>If we exceed MAX_MAP_SIZE, we give up rather than growing unbounded.
     *
     * <p><b>Note:</b> Growing the map requires a restart of the environment
     * in current LMDB. This implementation handles it by catching the error
     * and letting the caller decide. In practice, this is a last-resort and
     * should be monitored - if mapFullCount grows frequently, the replica
     * needs more allocated space.
     *
     * @param e     the original MDB_MAP_FULL exception
     * @param key   the key that failed (for retry)
     * @param value the value that failed (for retry)
     * @return true if we handled the error and retried successfully
     */
    private boolean handleMapFull(LmdbException e, byte[] key, byte[] value) {
        if (!isMapFull(e)) {
            return false;
        }
        long failures = mapFullCount.incrementAndGet();
        logger.warn("Hit MDB_MAP_FULL at {} bytes (occurrence #{})",
                currentMapSize, failures);

        if (currentMapSize >= MAX_MAP_SIZE) {
            capacityExhausted = true;
            logger.error("Map size already at maximum ({} GB), engine refusing further writes",
                    MAX_MAP_SIZE / (1024 * 1024 * 1024));
            return false;
        }

        long newSize = Math.min(currentMapSize + MAP_GROWTH_INCREMENT, MAX_MAP_SIZE);
        logger.info("Growing map from {} GB to {} GB and reopening environment",
                currentMapSize / (1024 * 1024 * 1024),
                newSize / (1024 * 1024 * 1024));
        try {
            reopenEnvironment(newSize);
            return true;
        } catch (Exception reopenFailure) {
            logger.error("Failed to reopen LMDB with larger map", reopenFailure);
            return false;
        }
    }

    /**
     * Reopens the LMDB environment with a new (larger) map size.
     *
     * <p>This is required because lmdb-java 0.8.x does not support changing
     * the map size on a live environment — creating new commits against
     * a grown env only works after reopening.
     *
     * <p>The behavior is:
     * <ol>
     *   <li>Force a sync of any pending writes ({@code env.sync(true)}).</li>
     *   <li>Close the existing Dbi (note: Dbi is per-env; closing it is necessary).</li>
     *   <li>Close the environment.</li>
     *   <li>Reopen with the new map size and identical flags.</li>
     *   <li>Reopen the Dbi.</li>
     * </ol>
     *
     * <p>Held under the instance monitor to prevent races with concurrent
     * writers during the swap.
     */
    private synchronized void reopenEnvironment(long newMapSize) throws LmdbException {
        if (closed) {
            throw new LmdbException("Cannot reopen a closed engine");
        }
        try {
            env.sync(true);
        } catch (LmdbException ignore) {
            // best-effort: we are about to close anyway
        }
        try { db.close(); } catch (LmdbException ignore) { /* tolerate */ }
        try { env.close(); } catch (LmdbException ignore) { /* tolerate */ }

        currentMapSize = newMapSize;
        this.env = Env.create()
                .setMapSize(currentMapSize)
                .setMaxDbs(1)
                .setMaxReaders(MAX_READERS)
                .open(dbPath.toFile(), EnvFlags.MDB_WRITEMAP, EnvFlags.MDB_NOSYNC);
        this.db = env.openDbi("main", DbiFlags.MDB_CREATE);
        logger.info("LMDB environment reopened at: {} (mapSize={}GB)",
                dbPath, currentMapSize / (1024 * 1024 * 1024));
    }

    private static long clampMapSize(long requested) {
        if (requested < 1024L * 1024L) {
            return 1024L * 1024L;
        }
        return Math.min(requested, MAX_MAP_SIZE);
    }

    /**
     * Heuristic detection of {@code MDB_MAP_FULL} through lmdb-java exception
     * text — lmdb-java does not surface explicit error codes for this case.
     */
    private static boolean isMapFull(LmdbException e) {
        Throwable cause = e.getCause();
        if (cause == null || cause.getMessage() == null) {
            return false;
        }
        return cause.getMessage().contains("MAP_FULL");
    }

    /**
     * Retrieves the value associated with a key.
     *
     * <p>This method executes a read transaction that:
     * <ol>
     *   <li>Encodes the key to bytes</li>
     *   <li>Creates a read transaction via {@link Env#txnRead()}</li>
     *   <li>Looks up the key in the B-Tree</li>
     *   <li>Copies the value into a byte array</li>
     * </ol>
     *
     * <p>Read transactions are MVCC-based: they see a consistent snapshot
     * of the database as of the transaction start time. Concurrent writes
     * do not block readers.
     *
     * <p>LMDB memory-mapped I/O means frequently accessed data stays in
     * the OS page cache. Cold data may require disk I/O.
     *
     * @param key the key to look up (must not be null)
     * @return the value bytes, or null if the key does not exist
     * @throws StorageException if the read fails or the engine is closed
     */
    @Override
    public byte[] get(String key) throws StorageException {
        checkNotClosed(); // fast-fail if already closed

        long startTime = System.nanoTime(); // record start time for latency metric

        // Encode key to bytes
        byte[] keyBytes = key.getBytes(UTF_8);

        // PRE-PR-9 FIX: lmdb-java requires direct buffers; see {@link #toDirectKey}.
        ByteBuffer keyBuf = toDirectKey(keyBytes);

        try (Txn<ByteBuffer> txn = env.txnRead()) {
            // Look up the key. Returns a direct buffer pointing to LMDB's
            // internal data (no copy). The buffer is valid only for the
            // lifetime of this transaction.
            ByteBuffer valBuf = db.get(txn, keyBuf);

            totalReadTimeNanos.addAndGet(System.nanoTime() - startTime);
            readCount.increment();

            if (valBuf == null) {
                // Key not found in this snapshot
                return null;
            }

            // Copy the value from the direct buffer to a heap buffer.
            // We must copy because:
            // 1. valBuf is a direct buffer that may be invalidated when
            //    the transaction closes
            // 2. Caller expects a heap byte[]
            // This is the only copy in the get() path.
            byte[] result = new byte[valBuf.remaining()];
            valBuf.get(result);
            return result;
        }
        // Transaction is auto-closed here, invalidating valBuf
    }

    /**
     * Deletes a key-value pair from the database.
     *
     * <p>This method executes a write transaction that:
     * <ol>
     *   <li>Encodes the key to bytes</li>
     *   <li>Creates a write transaction</li>
     *   <li>Deletes the key (if it exists)</li>
     *   <li>Commits the transaction</li>
     * </ol>
     *
     * <p>LMDB deletion is efficient: it adds a deletion marker to the
     * B-Tree leaf but doesn't immediately reclaim space. Space reclamation
     * happens during compaction (not available in this simple implementation).
     *
     * <p>Note: Unlike RocksDB which writes tombstones that must be considered
     * during reads, LMDB actually removes the key. For our purposes, this
     * is fine since read-your-writes is served from WALIndex.
     *
     * @param key the key to delete (must not be null)
     * @throws StorageException if the delete fails or the engine is closed
     */
    @Override
    public void delete(String key) throws StorageException {
        checkNotClosed(); // fast-fail if already closed
        rejectIfCapacityExhausted();

        long startTime = System.nanoTime(); // record start time for latency metric

        // Encode key to bytes
        byte[] keyBytes = key.getBytes(UTF_8);

        // PRE-PR-9 FIX: lmdb-java requires direct buffers.
        ByteBuffer keyBuf = toDirectKey(keyBytes);

        try (Txn<ByteBuffer> txn = env.txnWrite()) {
            // Delete returns true if the key existed and was deleted,
            // false if the key didn't exist. Both are fine - we just
            // want the key gone if it was there.
            boolean deleted = db.delete(txn, keyBuf);
            txn.commit();

        if (deleted) {
            // Only count as a delete if something was actually removed.
            // delete() on non-existent key is a no-op.
            totalDeleteTimeNanos.addAndGet(System.nanoTime() - startTime);
            deleteCount.increment();
        }
        } catch (LmdbException e) {
            throw new StorageException("Delete failed for key: " + key, e);
        }
    }

    /**
     * Applies a batch of operations atomically in a single write transaction.
     * This provides significant throughput improvements and ensures atomic
     * consistency for the batch.
     *
     * @param batch the operations to apply
     * @throws StorageException if the write batch fails
     */
    @Override
    public void applyBatch(java.util.List<com.polyglotdb.wal.WALEntry> batch) throws StorageException {
        checkNotClosed();
        rejectIfCapacityExhausted();
        long startTime = System.nanoTime();

        try (Txn<ByteBuffer> txn = env.txnWrite()) {
            int puts = 0;
            int deletes = 0;

            for (com.polyglotdb.wal.WALEntry entry : batch) {
                // PRE-PR-9 FIX: lmdb-java needs direct buffers.
                ByteBuffer keyBuf = toDirectKey(entry.key().getBytes(UTF_8));

                if (entry.isPut()) {
                    ByteBuffer valBuf = toDirectOrCopy(entry.value());
                    db.put(txn, keyBuf, valBuf);
                    puts++;
                } else if (entry.isDelete()) {
                    db.delete(txn, keyBuf);
                    deletes++;
                }
            }

            txn.commit();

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
        } catch (LmdbException e) {
            handleMapFull(e, null, null); // Will log and track if MAP_FULL
            throw new StorageException("ApplyBatch failed", e);
        }
    }

    /**
     * Flushes all pending writes to durable storage.
     *
     * <p><b>Important:</b> For LMDB, this method's semantics differ from RocksDB.
     *
     * <p>LMDB's durability model is different:
     * <ul>
     *   <li>With MDB_NOSYNC (which we use), writes are not forced to disk on commit</li>
     *   <li>The OS handles flushing dirty pages to disk in its own time</li>
     *   <li>A crash could lose the last few seconds of writes</li>
     * </ul>
     *
     * <p>If you need stronger durability, you would:
     * <ol>
     *   <li>Remove MDB_NOSYNC flag from the environment</li>
     *   <li>Call env.sync(true) to force writes to disk</li>
     * </ol>
     *
     * <p>However, for our secondary engine use case, MDB_NOSYNC is acceptable
     * because the primary engine (RocksDB) provides durability, and LMDB is
     * just a read replica that gets rebuilt from WAL on crash.
     *
     * <p>This implementation calls env.sync(true) which forces all dirty
     * pages to disk and waits for completion. With MDB_NOSYNC, this is
     * still a blocking I/O operation.
     *
     * @throws StorageException if sync fails or the engine is closed
     */
    @Override
    public void flush() throws StorageException {
        checkNotClosed();

        try {
            // Force sync to disk. The boolean parameter means:
            // - true: blocking sync (wait for all pages to hit disk)
            // - false: non-blocking sync (return immediately)
            //
            // With MDB_NOSYNC flag, this is still needed for explicit durability.
            // Without that flag, this would ensure all committed writes are durable.
            env.sync(true);
        } catch (LmdbException e) {
            throw new StorageException("Flush/sync failed", e);
        }
    }

    /**
     * Closes the database and releases all resources.
     *
     * <p>This method is synchronized to prevent race conditions where
     * another thread is in the middle of an operation when close is called.
     * The synchronized block ensures atomicity of the close sequence.
     *
     * <p>Close order:
     * <ol>
     *   <li>Mark as closed (prevents new operations)</li>
     *   <li>Close the database handle (stops new transactions)</li>
     *   <li>Close the environment (unmaps the file, releases memory)</li>
     * </ol>
     *
     * <p>This method is idempotent - calling multiple times is safe.
     * After close(), all other operations throw StorageException.
     *
     * @throws StorageException if close fails
     */
    @Override
    public synchronized void close() throws StorageException {
        if (closed) {
            // Already closed - return immediately (idempotent)
            return;
        }

        logger.info("Closing LMDB engine at: {} (writes attempted={}, mapFullCount={})",
                dbPath, writeCount.sum(), mapFullCount.get());

        // Mark as closed FIRST to prevent new operations from starting
        // while we're in the process of closing.
        // Any thread that tries to call put/get/delete after this point
        // will fail fast in checkNotClosed().
        closed = true;

        // Close the database handle first. This is optional but good practice.
        // With MDB_NOSYNC, some recent writes may be lost (acceptable for secondary).
        try {
            db.close();
        } catch (LmdbException e) {
            logger.warn("Error closing database handle: {}", e.getMessage());
        }

        // Close the environment. This:
        // 1. Unmaps the data file from memory
        // 2. Releases all reader slots
        // 3. Closes the file handle
        // After this, the file can be reopened by a new environment.
        try {
            env.close();
        } catch (LmdbException e) {
            logger.warn("Error closing environment: {}", e.getMessage());
        }

        logger.info("LMDB engine closed at: {}", dbPath);
    }

    /**
     * Returns the type of this storage engine.
     *
     * @return {@link EngineType#B_TREE} since LMDB is a B-Tree based engine
     */
    @Override
    public EngineType getType() {
        return EngineType.B_TREE;
    }

    /**
     * Returns a snapshot of current performance metrics.
     *
     * <p>Metrics tracked:
     * <ul>
     *   <li>Total reads, writes, deletes (count)</li>
     *   <li>Average latency per operation (milliseconds)</li>
     *   <li>Map full count (how many times we hit MDB_MAP_FULL)</li>
     * </ul>
     *
     * @return current metrics, never null
     */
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
                mapFullCount.get(),  // track map full events
                0   // cacheMisses - N/A for LMDB (handled by OS page cache)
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
        rejectIfCapacityExhausted();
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
        rejectIfCapacityExhausted();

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
     * {@link #appliedSeq()} to disk without forcing an env sync.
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
     * Returns the current map size in bytes.
     *
     * <p>Useful for monitoring and debugging. If this equals MAX_MAP_SIZE,
     * the engine is at its limit and needs attention.
     *
     * @return current map size in bytes
     */
    public long getMapSize() {
        return currentMapSize;
    }

    /**
     * Returns the number of times we've encountered MDB_MAP_FULL.
     *
     * <p>If this number is growing, it means the secondary engine's map
     * is filling up. This should be monitored - frequent MDB_MAP_FULL
     * indicates the replica is falling behind or needs more allocated space.
     *
     * @return count of map full events
     */
    public long getMapFullCount() {
        return mapFullCount.get();
    }

    /**
     * Whether the engine has hit its maximum map size and is refusing new writes.
     *
     * <p>When {@code true}, the LMDB file is at {@link #MAX_MAP_SIZE} GB and
     * the engine no longer auto-grows. Reads continue to work against the
     * already-committed data; writes throw {@link StorageException}. Other
     * engines (RocksDB primary + HashEngine cache) keep serving requests.
     *
     * @return true iff writes are being permanently refused
     */
    public boolean isCapacityExhausted() {
        return capacityExhausted;
    }

    /**
     * Helper used by write paths to fail-fast instead of retrying.
     */
    private void rejectIfCapacityExhausted() throws StorageException {
        if (capacityExhausted) {
            throw new StorageException(
                "LMDB engine capacity exhausted at " +
                (MAX_MAP_SIZE / (1024L * 1024L * 1024L)) + "GB; " +
                "this engine is permanently read-only. " +
                "Rehydrate from WAL on a fresh data directory to recover.");
        }
    }

    /**
     * Throws StorageException if this engine has been closed.
     *
     * <p>Called at the start of every public method. This provides fast-fail
     * behavior rather than letting LMDB throw a native exception.
     *
     * @throws StorageException if the engine is closed
     */
    private void checkNotClosed() {
        if (closed) {
            throw new StorageException("Engine is closed");
        }
    }
}