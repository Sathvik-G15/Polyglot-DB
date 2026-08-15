package com.polyglotdb.coordinator;

import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Background worker that asynchronously syncs WAL entries to a secondary storage engine.
 *
 * <p>This worker provides eventual consistency between the primary engine
 * (which receives synchronous writes) and secondary engines (which receive
 * async syncs). The secondary may lag behind, but will eventually have
 * all the same data.
 *
 * <p><b>Delivery Semantics: At-Least-Once with Idempotent Retry</b>
 *
 * <p>This worker provides <b>at-least-once delivery</b>. If an entry fails
 * to apply to LMDB, the entry is re-enqueued and will be retried. This
 * ensures no entry is silently lost due to transient failures.
 *
 * <p>Trade-offs:
 * <ul>
 *   <li><b>No data loss:</b> Failed batches are always retried until success</li>
 *   <li><b>FIFO order preserved:</b> Failed batches pause processing until successful</li>
 *   <li><b>Possible duplicates:</b> If LMDB accepts a batch after having already
 *       applied it partially (e.g., crash mid-batch), the batch is applied again.
 *       Both PUT and DELETE are idempotent for LMDB and RocksDB, so this is safe.</li>
 * </ul>
 *
 * <p><b>Recovery Semantics</b>
 *
 * <p>If the process crashes with entries still in the queue, those entries
 * are lost. On restart, recovery is handled by {@link com.polyglotdb.KVStore#recover()}
 * which replays the WAL from the last checkpoint to the secondary engine.
 * This ensures no data is permanently lost even if the queue has entries at crash.
 *
 * <p>The {@link #getLastSyncedSequence()} method is for <b>monitoring only</b>,
 * not for recovery. On a clean restart, the worker's in-memory state is lost
 * and returns to 0. Recovery always uses the durable WAL checkpoint.
 *
 * <p><b>Thread Safety</b>
 *
 * <p>This class is thread-safe. The {@code running} flag is volatile for
 * visibility across threads. All other state is accessed from a single
 * worker thread (except for the monitoring getters, which use atomic types).
 *
 * @see com.polyglotdb.KVStore for how this worker is started and stopped
 */
public class SyncWorker implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(SyncWorker.class);

    /**
     * Number of entries to drain from the queue per iteration.
     *
     * <p>Larger batches reduce queue poll overhead. However, if an entry
     * fails, the entire remaining batch could be retried, causing
     * delays. 100 is a reasonable balance for most workloads.
     */
    private static final int BATCH_SIZE = 100;

    /**
     * Timeout for each queue poll when the queue appears empty.
     * Allows the worker to periodically check the running flag.
     */
    private static final long POLL_TIMEOUT_MS = 100;

    /**
     * Queue containing WAL entries waiting to be synced.
     * Entries are added by WriteCoordinator and consumed here.
     */
    private final BlockingQueue<WALEntry> queue;

    /**
     * The target storage engine to sync entries to.
     * All entries from the queue are applied here.
     */
    private final StorageEngine targetEngine;

    /**
     * Optional hash cache engine (ConcurrentHashMap) for hot key caching.
     * Entries are also synced to this engine if present.
     * Failures here are isolated and do not affect the primary secondary sync.
     */
    private final Optional<StorageEngine> hashCache;

    /**
     * Human-readable name for this worker, used in logging.
     */
    private final String name;

    /**
     * Flag to signal the worker to stop gracefully.
     * Set to false by {@link #stop()} to request shutdown.
     */
    private volatile boolean running = true;
    private volatile com.polyglotdb.wal.WALIndex walIndex;

    public void setWalIndex(com.polyglotdb.wal.WALIndex walIndex) {
        this.walIndex = walIndex;
    }

    /**
     * Sequence number of the last entry successfully synced to the target engine.
     *
     * <p>Updated durably if a {@link SyncCheckpoint} is provided.
     */
    private final AtomicLong lastSyncedSequence = new AtomicLong(0);

    /**
     * Checkpoint for durable recovery of the sync sequence.
     */
    private final SyncCheckpoint syncCheckpoint;

    /**
     * Reference to the source WAL, used to rehydrate the secondary engine
     * on startup from any post-checkpoint entries. Optional: when null,
     * the worker behaves as before and only consumes the live queue.
     */
    private final com.polyglotdb.wal.WAL wal;

    private final SecondaryOverflowJournal overflowJournal;

    /**
     * Total count of entries successfully synced since this worker started.
     * Does not include failed entries that are still being retried.
     */
    private final AtomicLong syncedCount = new AtomicLong(0);

    /**
     * Counter for entries that could not be applied during rehydration
     * and were skipped. Best-effort: a permanent rehydration failure
     * does not block startup. Exposed via {@link #getRehydrationSkippedCount()}
     * for monitoring.
     */
    private final AtomicLong rehydrationSkipped = new AtomicLong(0);

    /**
     * Number of batches processed since this worker started.
     * Useful for understanding throughput patterns.
     */
    private final AtomicLong batchCount = new AtomicLong(0);

    /**
     * Number of entries that failed to sync and were re-enqueued.
     * A high number indicates issues with the target engine.
     */
    private final AtomicLong failedCount = new AtomicLong(0);

    /**
     * Number of consecutive failures to apply a WAL entry.
     * Used to calculate exponential backoff during retries.
     */
    private int consecutiveFailures = 0;

    /**
     * Reusable buffer for draining batches. Avoids repeated allocations.
     */
    private final List<WALEntry> batchBuffer = new ArrayList<>(BATCH_SIZE);

    /**
     * Creates a new SyncWorker without a durable checkpoint.
     *
     * @param name         human-readable name for logging
     * @param queue        queue to consume WAL entries from
     * @param targetEngine engine to sync entries to
     */
    public SyncWorker(String name, BlockingQueue<WALEntry> queue, StorageEngine targetEngine) {
        this(name, queue, targetEngine, null, Optional.empty());
    }

    /**
     * Creates a new SyncWorker with a durable checkpoint.
     *
     * @param name           human-readable name for logging
     * @param queue          queue to consume WAL entries from
     * @param targetEngine   engine to sync entries to
     * @param syncCheckpoint durable checkpoint manager
     */
    public SyncWorker(String name, BlockingQueue<WALEntry> queue, StorageEngine targetEngine, SyncCheckpoint syncCheckpoint) {
        this(name, queue, targetEngine, syncCheckpoint, Optional.empty());
    }

    /**
     * Creates a new SyncWorker with all options.
     *
     * @param name           human-readable name for logging
     * @param queue          queue to consume WAL entries from
     * @param targetEngine   engine to sync entries to (secondary/LMDB)
     * @param syncCheckpoint durable checkpoint manager
     * @param hashCache      optional hash cache engine (ConcurrentHashMap)
     */
    public SyncWorker(String name, BlockingQueue<WALEntry> queue, StorageEngine targetEngine,
                      SyncCheckpoint syncCheckpoint, Optional<StorageEngine> hashCache) {
        this(name, queue, targetEngine, syncCheckpoint, hashCache, null, null);
    }

    /**
     * Creates a new SyncWorker bound to the source WAL so it can rehydrate
     * the secondary engine from any post-checkpoint entries at startup.
     *
     * @param name           human-readable name for logging
     * @param queue          queue to consume WAL entries from
     * @param targetEngine   engine to sync entries to (secondary/LMDB)
     * @param syncCheckpoint durable checkpoint manager
     * @param hashCache      optional hash cache engine (ConcurrentHashMap)
     * @param wal            source WAL for rehydration; may be null
     */
    public SyncWorker(String name, BlockingQueue<WALEntry> queue, StorageEngine targetEngine,
                      SyncCheckpoint syncCheckpoint, Optional<StorageEngine> hashCache,
                      com.polyglotdb.wal.WAL wal) {
        this(name, queue, targetEngine, syncCheckpoint, hashCache, wal, null);
    }

    /**
     * Creates a new SyncWorker with all options including the overflow journal.
     *
     * @param name              human-readable name for logging
     * @param queue             queue to consume WAL entries from
     * @param targetEngine      engine to sync entries to (secondary/LMDB)
     * @param syncCheckpoint    durable checkpoint manager
     * @param hashCache         optional hash cache engine (ConcurrentHashMap)
     * @param wal               source WAL for rehydration; may be null
     * @param overflowJournal   overflow journal for replaying overflowed entries; may be null
     */
    public SyncWorker(String name, BlockingQueue<WALEntry> queue, StorageEngine targetEngine,
                      SyncCheckpoint syncCheckpoint, Optional<StorageEngine> hashCache,
                      com.polyglotdb.wal.WAL wal,
                      SecondaryOverflowJournal overflowJournal) {
        this.name = name;
        this.queue = queue;
        this.targetEngine = targetEngine;
        this.hashCache = hashCache != null ? hashCache : Optional.empty();
        this.syncCheckpoint = syncCheckpoint;
        this.wal = wal;
        this.overflowJournal = overflowJournal;
        if (syncCheckpoint != null) {
            this.lastSyncedSequence.set(syncCheckpoint.readCheckpoint());
        }
    }

    /**
     * The main worker loop.
     *
     * <p>Runs until {@link #stop()} is called and the queue is empty.
     * Drains up to BATCH_SIZE entries per iteration for efficiency.
     *
     * <p>Each batch is processed by {@link #processBatch(List)}.
     * Failed batches are retried entirely (at-least-once delivery).
     */
    @Override
    public void run() {
        logger.info("SyncWorker {} started for engine {} (batchSize={}, pollTimeout={}ms, hashCache={})",
                name, targetEngine.getType(), BATCH_SIZE, POLL_TIMEOUT_MS,
                hashCache.map(StorageEngine::getType).map(Object::toString).orElse("none"));

        // -- Rehydrate secondary from WAL on startup ----------------------------
        // Best-effort: failures on individual chunks are logged and counted,
        // but never block the worker from transitioning into steady-state.
        // Idempotency: targetEngine.applyBatchAndBumpSeq() must be idempotent (true for
        // LMDB and HashEngine); a chunk can be retried freely.
        if (wal != null) {
            rehydrateFromWal();
        }

        // -- Drain overflow journal before queue processing -------------------
        // Entries that overflowed the secondary queue are re-played here so
        // they are not permanently lost. Best-effort: if this fails we log and
        // continue — the queue takes over and steady-state eventually catches up.
        if (overflowJournal != null) {
            try {
                overflowJournal.drainAll(entries -> {
                    for (WALEntry e : entries) {
                        batchBuffer.add(e);
                    }
                });
            } catch (Exception e) {
                logger.warn("SyncWorker {} overflow journal drain failed: {}",
                        name, e.getMessage());
            }
        }

        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                // Drain up to BATCH_SIZE entries only if buffer is empty
                if (batchBuffer.isEmpty()) {
                    int drained = queue.drainTo(batchBuffer, BATCH_SIZE);
                    if (drained == 0) {
                        WALEntry entry = queue.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                        if (entry != null) {
                            batchBuffer.add(entry);
                        }
                    }
                }

                if (batchBuffer.isEmpty()) {
                    // No entries available after timeout, loop back to check running flag
                    continue;
                }

                // Process the batch - if it fails, it will remain in batchBuffer and be retried
                boolean success = processBatch(batchBuffer);

                if (success) {
                    long totalSynced = syncedCount.addAndGet(batchBuffer.size());
                    long batches = batchCount.incrementAndGet();

                    // Update tracking and checkpoint AFTER successful batch
                    long lastSeq = batchBuffer.get(batchBuffer.size() - 1).sequenceNumber();
                    lastSyncedSequence.set(lastSeq);
                    if (syncCheckpoint != null) {
                        syncCheckpoint.writeCheckpoint(lastSeq);
                    }
                    if (walIndex != null) {
                        walIndex.evictUpToSequence(lastSeq);
                    }
                    consecutiveFailures = 0;

                    batchBuffer.clear(); // Clear so next iteration drains new entries

                    if (totalSynced > 0 && totalSynced % 1000 < BATCH_SIZE) {
                        logger.info("SyncWorker {} progress: synced={}, batches={}, failed={}, lastSeq={}",
                                name, totalSynced, batches, failedCount.get(), lastSyncedSequence.get());
                    }
                } else {
                    if (!running || Thread.currentThread().isInterrupted()) {
                        break;
                    }
                    int entriesInBatch = batchBuffer.size();
                    consecutiveFailures++;
                    failedCount.addAndGet(entriesInBatch);
                    long backoff = Math.min(1000, 10L << Math.min(consecutiveFailures, 6));
                    try {
                        Thread.sleep(backoff);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }

            } catch (InterruptedException e) {
                // Restore interrupt flag and exit gracefully
                Thread.currentThread().interrupt();
                logger.info("SyncWorker {} interrupted, stopping gracefully (synced={}, failed={})",
                        name, syncedCount.get(), failedCount.get());
                break;
            } catch (Exception e) {
                // Unexpected error - log but continue to avoid killing the worker
                logger.error("SyncWorker {} unexpected error: {}", name, e.getMessage(), e);
            }
        }

        logger.info("SyncWorker {} stopped (synced={}, batches={}, failed={}, lastSeq={})",
                name, syncedCount.get(), batchCount.get(), failedCount.get(), lastSyncedSequence.get());
    }

    /**
     * Process a batch of entries against the target engine.
     *
     * <p>If the batch apply fails, the entire batch should be retried
     * to preserve ordering and atomicity.
     *
     * <p>When a hash cache is configured, entries are also synced to it
     * after the primary secondary engine succeeds. Hash cache failures
     * are isolated and do not cause batch retry.
     *
     * @param batch the entries to process
     * @return true if successful, false if it failed and should be retried
     */
    private boolean processBatch(List<WALEntry> batch) {
        if (batch.isEmpty()) return true;
        try {
            targetEngine.applyBatchAndBumpSeq(batch);

            hashCache.ifPresent(engine -> {
                try {
                    engine.applyBatchAndBumpSeq(batch);
                } catch (StorageException e) {
                    if (e.getMessage() != null && e.getMessage().contains("at capacity")) {
                        logger.debug("SyncWorker[{}] HashEngine at capacity, cache entries skipped", name);
                    } else {
                        logger.warn("SyncWorker[{}] HashEngine error: {}", name, e.getMessage());
                    }
                } catch (Exception e) {
                    logger.error("SyncWorker[{}] HashEngine unexpected error: {}", name, e.getMessage(), e);
                }
            });

            return true;
        } catch (StorageException e) {
            logger.warn("SyncWorker {} failed to sync batch of {} entries: {}. Will retry whole batch.",
                    name, batch.size(), e.getMessage());
            return false;
        }
    }

    /**
     * Signals the worker to stop gracefully.
     *
     * <p>After calling this method, the worker will finish processing
     * any entries already in its batch, then exit. It will NOT drain
     * the entire queue - remaining entries should be recovered via
     * WAL replay on restart.
     */
    public void stop() {
        logger.info("SyncWorker {} stop requested", name);
        running = false;
    }

    /**
     * Returns the sequence number of the last entry successfully synced.
     *
     * <p><b>Warning:</b> This value is for monitoring only. It is stored
     * in memory and lost on process crash. For recovery, use the WAL
     * checkpoint instead.
     *
     * @return last successfully synced sequence number, or 0 if nothing synced yet
     */
    public long getLastSyncedSequence() {
        return lastSyncedSequence.get();
    }

    /**
     * Returns the total number of entries successfully synced.
     *
     * @return sync count (does not include failed/retry entries)
     */
    public long getSyncedCount() {
        return syncedCount.get();
    }

    /**
     * Returns the number of batches processed.
     *
     * @return batch count since worker started
     */
    public long getBatchCount() {
        return batchCount.get();
    }

    /**
     * Returns the total number of entries that failed to sync.
     *
     * <p>This includes entries that:
     * <ul>
     *   <li>Were successfully re-enqueued (will be retried)</li>
     *   <li>Could not be re-enqueued (queue full, permanently lost)</li>
     * </ul>
     *
     * <p>If this number keeps growing, it indicates a problem with the
     * target engine (e.g., disk full, corruption, network issues).
     *
     * @return total failed entry count
     */
    public long getFailedCount() {
        return failedCount.get();
    }

    /**
     * Returns the current queue depth.
     *
     * @return approximate number of entries waiting to be synced
     */
    public int getQueueDepth() {
        return queue.size();
    }

    /**
     * Calculates the replication lag.
     *
     * <p>Lag is the difference between the primary's latest sequence
     * and the secondary's last synced sequence. It indicates how far
     * behind the secondary is.
     *
     * <p>A lag of 0 means the secondary is fully caught up.
     * A large lag indicates the secondary cannot keep up with the primary.
     *
     * @param primarySequence the latest sequence number on the primary
     * @return estimated lag (primarySequence - lastSyncedSequence)
     */
    public long getLag(long primarySequence) {
        return primarySequence - lastSyncedSequence.get();
    }

    /**
     * Returns the name of this worker.
     */
    public String getName() {
        return name;
    }

    /**
     * Returns whether this worker is still running.
     *
     * @return true if the worker loop is active
     */
    public boolean isRunning() {
        return running;
    }

    /**
     * Returns the number of entries skipped during rehydration because the
     * secondary or hash cache refused to apply them (e.g. capacity-exhausted
     * LMDB or full HashEngine).
     *
     * <p>A persistently growing value indicates the secondary is not keeping
     * up with the primary's history. Combined with the {@link #getFailedCount()}
     * operator can detect divergence.
     *
     * @return entries that rehydration gave up on
     */
    public long getRehydrationSkippedCount() {
        return rehydrationSkipped.get();
    }

    /**
     * Replay the post-checkpoint WAL backlog into the secondary engine (and
     * the hash cache) so that the secondary reaches the same durable state
     * as the primary. Runs before {@link #run()} enters its normal drain
     * loop. Best-effort: failures on chunks are logged and counted but never
     * block startup — the live queue takes over and steady-state semantics
     * eventually catch the secondary up.
     *
     * <p>Memory-safety: uses {@code wal.drainFrom(...)} to chunk the backlog
     * so we never materialise the entire post-checkpoint WAL into a single
     * list. The chunk size is {@link #BATCH_SIZE}.
     *
     * <p>Idempotency: targetEngine.applyBatchAndBumpSeq() and HashEngine.applyBatchAndBumpSeq()
     * are required to be idempotent for LMDB and ConcurrentHashMap; a chunk
     * can be re-attempted safely.
     */
    private void rehydrateFromWal() {
        long fromSeq = lastSyncedSequence.get() + 1;
        if (fromSeq <= 0) {
            fromSeq = 1;
        }
        try {
            long delivered = wal.drainFrom(fromSeq, BATCH_SIZE, chunk -> {
                // Try the secondary first; if it fails, skip the chunk as a unit
                // and log. The chunk will not be retried inside rehydration.
                try {
                    targetEngine.applyBatchAndBumpSeq(chunk);
                } catch (com.polyglotdb.core.StorageException se) {
                    logger.warn("Rehydration skipped {} entries on {}: {}",
                            chunk.size(), targetEngine.getType(), se.getMessage());
                    rehydrationSkipped.addAndGet(chunk.size());
                    return;
                }

                // Best-effort: cache failures during rehydration are isolated
                // and do not affect the secondary's durability.
                final long[] skipped = {0};
                hashCache.ifPresent(engine -> {
                    try {
                        engine.applyBatchAndBumpSeq(chunk);
                    } catch (com.polyglotdb.core.StorageException ce) {
                        logger.debug("Rehydration hash cache skipped {} entries on {}: {}",
                                chunk.size(), engine.getType(), ce.getMessage());
                        skipped[0] = chunk.size();
                    } catch (Exception e) {
                        logger.warn("Rehydration hash cache unexpected error: {}", e.getMessage());
                        skipped[0] = chunk.size();
                    }
                });
                rehydrationSkipped.addAndGet(skipped[0]);

                if (syncCheckpoint != null) {
                    long lastSeq = chunk.get(chunk.size() - 1).sequenceNumber();
                    lastSyncedSequence.set(lastSeq);
                    syncCheckpoint.writeCheckpoint(lastSeq);
                }
                syncedCount.addAndGet(chunk.size());
                batchCount.incrementAndGet();
            });

            if (delivered == 0) {
                logger.info("SyncWorker {} rehydration: nothing to replay (from seq={})",
                        name, fromSeq);
            } else {
                logger.info("SyncWorker {} rehydration complete: replayed {} entries",
                        name, delivered);
            }
        } catch (Exception e) {
            // Drain itself failed (e.g. WAL closed concurrently). Log and
            // continue; the live queue will eventually catch up.
            logger.warn("SyncWorker {} rehydration aborted: {}", name, e.getMessage());
        }
    }
}