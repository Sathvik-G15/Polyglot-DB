package com.polyglotdb.coordinator;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.HashEngine;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALException;
import com.polyglotdb.wal.WALIndex;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;

/**
 * Coordinates write operations across WAL, WAL index, and one or more storage engines.
 *
 * <p><b>Single-Engine Mode:</b>
 *
 * <p>When only a primary engine is provided, this coordinator provides
 * strong consistency: writes go to WAL (durable), then to the engine
 * (durable after flush), then WALIndex entries can be evicted.
 *
 * <p><b>Dual-Engine Mode:</b>
 *
 * <p>When a secondary queue is provided, writes follow this order:
 * <ol>
 *   <li>Append to WAL file and fsync (durability guarantee)</li>
 *   <li>Add to WAL index for read-your-writes</li>
 *   <li>Write to primary engine (synchronous - serves reads)</li>
 *   <li>Queue to secondary queue (asynchronous - eventual consistency)</li>
 * </ol>
 *
 * <p>The secondary engine receives writes via a {@link SyncWorker} that
 * runs in a separate thread, polling the queue and applying entries.
 * This provides eventual consistency - the secondary may lag but will
 * eventually have all entries.
 *
 * <p><b>Durability Protocol:</b>
 *
 * <p>The caller must follow this protocol for the primary engine to
 * maintain consistency:
 * <pre>
 * coordinator.put(key, value);    // WAL + sync, index, primary engine, queue to secondary
 * engine.flush();                  // Force primary memtable to SST files
 * walIndex.evictUpToSequence(seq); // NOW safe - primary has durable data
 * </pre>
 *
 * <p><b>Secondary Engine Notes:</b>
 *
 * <p>The secondary engine is intended for read scaling or as a warm
 * standby. It is NOT the source of truth. If the primary crashes and
 * loses data (despite WAL), the secondary may also lose data or
 * diverge. The secondary should be rebuilt from WAL if divergence
 * is detected.
 *
 * <p>Entries queued to the secondary are not durable until the
 * SyncWorker processes them. If the process crashes with entries
 * still in the queue, those entries will be replayed from the WAL
 * on restart (SyncWorker tracks last-synced sequence).
 *
 * <p>Thread safety: depends on the thread safety of injected components.
 * The WAL, WALIndex, and primary engine must be thread-safe. The
 * secondary queue is thread-safe by design (BlockingQueue).
 */
public class WriteCoordinator {

    private static final Logger logger =
            LoggerFactory.getLogger(WriteCoordinator.class);

    private final WAL wal;
    private final WALIndex walIndex;
    private final StorageEngine primaryEngine;
    private final BlockingQueue<WALEntry> secondaryQueue;
    private final ReplicationManager replicationManager;
    private final HashEngine hashCache;
    private final OperationRouter router;
    private final WorkloadTracker tracker;

    public WriteCoordinator(WAL wal, WALIndex walIndex, StorageEngine engine) {
        this(wal, walIndex, engine, null, null, null, null, null);
    }

    public WriteCoordinator(WAL wal, WALIndex walIndex, StorageEngine engine,
                            ReplicationManager replicationManager) {
        this(wal, walIndex, engine, null, replicationManager, null, null, null);
    }

    public WriteCoordinator(WAL wal,
                            WALIndex walIndex,
                            StorageEngine primaryEngine,
                            BlockingQueue<WALEntry> secondaryQueue) {
        this(wal, walIndex, primaryEngine, secondaryQueue, null, null, null, null);
    }

    public WriteCoordinator(WAL wal,
                            WALIndex walIndex,
                            StorageEngine primaryEngine,
                            BlockingQueue<WALEntry> secondaryQueue,
                            ReplicationManager replicationManager) {
        this(wal, walIndex, primaryEngine, secondaryQueue, replicationManager, null, null, null);
    }

    public WriteCoordinator(WAL wal,
                            WALIndex walIndex,
                            StorageEngine primaryEngine,
                            BlockingQueue<WALEntry> secondaryQueue,
                            ReplicationManager replicationManager,
                            HashEngine hashCache) {
        this(wal, walIndex, primaryEngine, secondaryQueue, replicationManager, hashCache, null, null);
    }

    public WriteCoordinator(WAL wal,
                            WALIndex walIndex,
                            StorageEngine primaryEngine,
                            BlockingQueue<WALEntry> secondaryQueue,
                            ReplicationManager replicationManager,
                            HashEngine hashCache,
                            OperationRouter router,
                            WorkloadTracker tracker) {
        this.wal = wal;
        this.walIndex = walIndex;
        this.primaryEngine = primaryEngine;
        this.secondaryQueue = secondaryQueue;
        this.replicationManager = replicationManager;
        this.hashCache = hashCache;
        this.router = router;
        this.tracker = tracker;
    }

    /**
     * Execute a PUT operation in the correct order:
     * <ol>
     *   <li>WAL append</li>
     *   <li>WAL fsync</li>
     *   <li>WAL index</li>
     *   <li>Primary engine</li>
     *   <li>Hash cache invalidation (if configured)</li>
     *   <li>Secondary queue (if configured)</li>
     * </ol>
     *
     * <p>Legacy entry point. Uses {@code leaderEpoch=0} for the WAL entry.
     * New hybrid write paths should use {@link #put(String, byte[], long)} so
     * the stamped lease epoch rides on the entry.
     *
     * @param key   the key to write, must not be null or empty
     * @param value the value to write, must not be null
     * @throws StorageException if any step fails
     */
    public void put(String key, byte[] value) throws StorageException {
        put(key, value, WALEntry.DEFAULT_EPOCH);
    }

    /**
     * Phase-2 (hybrid) PUT path. Same ordering as the legacy
     * {@link #put(String, byte[])} but the {@code leaderEpoch} is stamped on
     * the WAL entry that lands in the index, and is what {@link
     * HybridReplicationCoordinator} propagates to peers via PUSH frames.
     *
     * @param key         the key to write
     * @param value       the value to write
     * @param leaderEpoch the lease epoch under which this write is performed
     * @return the local sequence number assigned by the WAL
     * @throws StorageException if any step fails
     */
    public long put(String key, byte[] value, long leaderEpoch) throws StorageException {
        if (replicationManager != null && replicationManager.isBackpressureNeeded()) {
            throw new StorageException("Replication lag exceeded, backpressure active");
        }
        try {
            long seq = wal.append(OperationType.PUT, key, value);
            wal.sync();

            WALEntry entry = new WALEntry(
                    seq,
                    OperationType.PUT,
                    key,
                    value,
                    System.nanoTime(),
                    "local",
                    leaderEpoch
            );
            walIndex.put(key, entry);

            long writeStart = System.nanoTime();
            StorageEngine writeEngine = (router != null) ? router.selectForWrite() : primaryEngine;
            writeEngine.put(key, value);
            if (tracker != null) {
                tracker.recordWrite(writeEngine.getType(), System.nanoTime() - writeStart);
            }

            if (hashCache != null) {
                try {
                    hashCache.remove(key);
                } catch (Exception e) {
                    logger.warn("Failed to invalidate hash cache for key={}: {}",
                            key, e.getMessage());
                }
            }

            if (secondaryQueue != null) {
                boolean offered = secondaryQueue.offer(entry);
                if (!offered) {
                    logger.warn("Secondary queue full, entry seq={} for key={} may be delayed",
                            seq, key);
                }
            }

            logger.debug("PUT key={} seq={} epoch={}", key, seq, leaderEpoch);
            return seq;

        } catch (WALException e) {
            throw new StorageException("PUT failed for key: " + key, e);
        }
    }

    /**
     * Execute a DELETE operation.
     *
     * <p>A tombstone entry is written to the WAL index so that reads
     * immediately return null, even before the engine has applied the delete.
     * This maintains read-your-writes semantics for deletes.
     *
     * @param key the key to delete, must not be null or empty
     * @throws StorageException if any step fails
     */
    public void delete(String key) throws StorageException {
        delete(key, WALEntry.DEFAULT_EPOCH);
    }

    public long delete(String key, long leaderEpoch) throws StorageException {
        if (replicationManager != null && replicationManager.isBackpressureNeeded()) {
            throw new StorageException("Replication lag exceeded, backpressure active");
        }
        try {
            long seq = wal.append(OperationType.DELETE, key, new byte[0]);
            wal.sync();

            WALEntry tombstone = new WALEntry(
                    seq,
                    OperationType.DELETE,
                    key,
                    new byte[0],
                    System.nanoTime(),
                    "local",
                    leaderEpoch
            );
            walIndex.put(key, tombstone);

            long deleteStart = System.nanoTime();
            StorageEngine deleteEngine = (router != null) ? router.selectForDelete(key) : primaryEngine;
            deleteEngine.delete(key);
            if (tracker != null) {
                tracker.recordDelete(deleteEngine.getType(), System.nanoTime() - deleteStart);
            }

            if (hashCache != null) {
                try {
                    hashCache.delete(key);
                } catch (Exception e) {
                    logger.warn("Failed to delete from hash cache for key={}: {}",
                            key, e.getMessage());
                }
            }

            if (secondaryQueue != null) {
                boolean offered = secondaryQueue.offer(tombstone);
                if (!offered) {
                    logger.warn("Secondary queue full, delete seq={} for key={} may be delayed",
                            seq, key);
                }
            }

            logger.debug("DELETE key={} seq={} epoch={}", key, seq, leaderEpoch);
            return seq;

        } catch (WALException e) {
            throw new StorageException("DELETE failed for key: " + key, e);
        }
    }

    public StorageEngine getPrimaryEngine() {
        return primaryEngine;
    }

    public boolean hasSecondaryEngine() {
        return secondaryQueue != null;
    }
}