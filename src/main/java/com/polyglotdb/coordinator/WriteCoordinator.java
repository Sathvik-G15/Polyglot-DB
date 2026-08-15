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
import com.polyglotdb.wal.WalMode;
import com.polyglotdb.wal.WalModeSelector;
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

    /**
     * Source-node id stamped on every entry the local {@code WriteCoordinator}
     * writes into its {@code walIndex} AND on disk in the WAL. Mirrors
     * {@link WAL#localNodeId()} so the in-memory index and durable log
     * carry the same identity — a hybrid-mode cluster node no longer hardcodes
     * {@code "local"} in the index, which previously broke source-aware
     * fence enforcement after a restart.
     */
    private final String localNodeId;

    private volatile WalModeSelector modeSelector;

    private SecondaryOverflowJournal secondaryOverflowJournal;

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
        this.localNodeId = (wal != null) ? wal.localNodeId() : "local";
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
        long seq = putInternal(key, value, leaderEpoch);
        commitAndEvictUpToPublic(seq);
        return seq;
    }

    /**
     * Architectural helper added for the Bug-HRC-2 fix: PUT up to
     * (and *not including*) the eviction step. HRC interposes between
     * {@code putInternal(...)} and {@link #commitAndEvictUpToPublic} so
     * it can recover the {@code WALEntry} from {@code WALIndex} before
     * the index evicts it.
     */
    public long putInternal(String key, byte[] value, long leaderEpoch) throws StorageException {
        return doPut(key, value, leaderEpoch, null, false);
    }

    /**
     * Architectural helper added for the Bug-HRC-2 fix: PUT up to
     * (and *not including*) the eviction step, returning the entry in an
     * out-parameter — used by HybridReplicationCoordinator to forward
     * the SAME WALEntry to the replication layer.
     */
    public long putInternalReturningEntry(String key, byte[] value, long leaderEpoch,
                                          java.util.concurrent.atomic.AtomicReference<com.polyglotdb.wal.WALEntry> outEntry)
            throws StorageException {
        return doPut(key, value, leaderEpoch, outEntry, false);
    }

    public long delete(String key, long leaderEpoch) throws StorageException {
        long seq = deleteInternal(key, leaderEpoch);
        commitAndEvictUpToPublic(seq);
        return seq;
    }

    public void delete(String key) throws StorageException {
        delete(key, WALEntry.DEFAULT_EPOCH);
    }

    /**
     * Architectural helper added for the Bug-HRC-2 fix: DELETE up to
     * the eviction step.
     */
    public long deleteInternal(String key, long leaderEpoch) throws StorageException {
        return doDelete(key, leaderEpoch, null, false);
    }

    /**
     * Architectural helper added for the Bug-HRC-2 fix: DELETE up to
     * the eviction step, returning the entry.
     */
    public long deleteInternalReturningEntry(String key, long leaderEpoch,
                                             java.util.concurrent.atomic.AtomicReference<com.polyglotdb.wal.WALEntry> outEntry)
            throws StorageException {
        return doDelete(key, leaderEpoch, outEntry, false);
    }

    /** Visible-for-tests / HRC helper: commit engine durability + evict WALIndex. */
    public void commitAndEvictUpToPublic(long seq) throws StorageException {
        commitAndEvictUpTo(seq);
    }

    private long doPut(String key, byte[] value, long leaderEpoch,
                       java.util.concurrent.atomic.AtomicReference<com.polyglotdb.wal.WALEntry> outEntry,
                       boolean commitAfter)
            throws StorageException {
        // BUG-21 FIX: throttle PUTs under replication lag matching doDelete().
        if (replicationManager != null && replicationManager.isBackpressureNeeded()) {
            throw new StorageException("Replication lag exceeded, backpressure active");
        }
        try {
            long seq;
            if (effectiveMode() != WalMode.SYNCHRONOUS) {
                try {
                    seq = wal.appendAsync(OperationType.PUT,
                            com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.LOCAL,
                            key, value, leaderEpoch).get();
                } catch (java.util.concurrent.ExecutionException | java.lang.InterruptedException e) {
                    if (e instanceof java.lang.InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    throw new StorageException("WAL append failed",
                            e instanceof java.util.concurrent.ExecutionException ? e.getCause() : e);
                }
            } else {
                seq = wal.append(OperationType.PUT,
                        com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.LOCAL,
                        key, value, leaderEpoch);
                wal.sync();
            }

            WALEntry entry = new WALEntry(
                    seq,
                    OperationType.PUT,
                    key,
                    value,
                    System.nanoTime(),
                    localNodeId,
                    leaderEpoch
            );
            walIndex.put(key, entry);
            if (outEntry != null) {
                outEntry.set(entry);
            }

            // PR-2: replication-only path now mirrors the hybrid path's
            // markLocalAndPush behavior. The entry is durable in the
            // local WAL (appendAsync().get() above returned), so it is
            // safe to offer it to peers. If this call fails, the entry
            // is still on disk and the scheduler-driven push loop will
            // catch up on its next tick — durability is preserved.
            //
            // The contract is: callers that pass a non-null
            // {@code outEntry} (the hybrid path via
            // {@code putInternalReturningEntry}) are responsible for
            // invoking {@code markLocalAndPush} themselves, so we skip
            // here to avoid a double-push. The replication-only path
            // passes {@code outEntry == null} so this branch fires.
            if (replicationManager != null && outEntry == null) {
                try {
                    replicationManager.markLocalAndPush(entry);
                } catch (RuntimeException pushErr) {
                    logger.warn("PUSH_AFTER_COMMIT_FAILED for key={} seq={}: {}; "
                        + "WAL entry is durable, push re-driven by scheduler later.",
                        key, seq, pushErr.getMessage());
                    // Do NOT propagate — entry is durable.
                }
            }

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
                if (!offered && secondaryOverflowJournal != null) {
                    try {
                        secondaryOverflowJournal.append(entry);
                        logger.warn("Secondary queue full, entry seq={} for key={} overflowed to journal",
                                seq, key);
                    } catch (Exception e) {
                        logger.error("SecondaryOverflowJournal append failed for seq={}: {}",
                                seq, e.getMessage());
                        throw new StorageException(
                            "Secondary queue full and SecondaryOverflowJournal append failed for seq=" + seq, e);
                    }
                } else if (!offered) {
                    throw new StorageException(
                        "Secondary queue full and no SecondaryOverflowJournal wired; "
                            + "refusing to drop seq=" + seq + " key=" + key);
                }
            }

            if (commitAfter) {
                commitAndEvictUpTo(seq);
            }

            logger.debug("PUT key={} seq={} epoch={}", key, seq, leaderEpoch);
            return seq;

        } catch (WALException e) {
            throw new StorageException("PUT failed for key: " + key, e);
        }
    }

    private long doDelete(String key, long leaderEpoch,
                          java.util.concurrent.atomic.AtomicReference<com.polyglotdb.wal.WALEntry> outEntry,
                          boolean commitAfter)
            throws StorageException {
        if (replicationManager != null && replicationManager.isBackpressureNeeded()) {
            throw new StorageException("Replication lag exceeded, backpressure active");
        }
        try {
            long seq;
            if (effectiveMode() != WalMode.SYNCHRONOUS) {
                try {
                    seq = wal.appendAsync(OperationType.DELETE,
                            com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.LOCAL,
                            key, new byte[0], leaderEpoch).get();
                } catch (java.util.concurrent.ExecutionException | java.lang.InterruptedException e) {
                    if (e instanceof java.lang.InterruptedException) {
                        Thread.currentThread().interrupt();
                    }
                    throw new StorageException("WAL append failed",
                            e instanceof java.util.concurrent.ExecutionException ? e.getCause() : e);
                }
            } else {
                seq = wal.append(OperationType.DELETE,
                        com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.LOCAL,
                        key, new byte[0], leaderEpoch);
                wal.sync();
            }

            WALEntry tombstone = new WALEntry(
                    seq,
                    OperationType.DELETE,
                    key,
                    new byte[0],
                    System.nanoTime(),
                    localNodeId,
                    leaderEpoch
            );
            walIndex.put(key, tombstone);
            if (outEntry != null) {
                outEntry.set(tombstone);
            }

            // PR-2: replication-only DELETE path — see the symmetric
            // branch in {@link #doPut}. Hybrid mode (outEntry != null)
            // is responsible for its own markLocalAndPush via
            // HybridReplicationCoordinator.executeWrite; we skip here
            // to avoid a double-push.
            if (replicationManager != null && outEntry == null) {
                try {
                    replicationManager.markLocalAndPush(tombstone);
                } catch (RuntimeException pushErr) {
                    logger.warn("PUSH_AFTER_COMMIT_FAILED (delete) for key={} seq={}: {}; "
                        + "WAL tombstone is durable, push re-driven by scheduler later.",
                        key, seq, pushErr.getMessage());
                }
            }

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
                if (!offered && secondaryOverflowJournal != null) {
                    try {
                        secondaryOverflowJournal.append(tombstone);
                        logger.warn("Secondary queue full, delete seq={} for key={} overflowed to journal",
                                seq, key);
                    } catch (Exception e) {
                        logger.error("SecondaryOverflowJournal append failed for seq={}: {}",
                                seq, e.getMessage());
                        throw new StorageException(
                            "Secondary queue full and SecondaryOverflowJournal append failed for delete seq=" + seq, e);
                    }
                } else if (!offered) {
                    throw new StorageException(
                        "Secondary queue full and no SecondaryOverflowJournal wired; "
                            + "refusing to drop delete seq=" + seq + " key=" + key);
                }
            }

            if (commitAfter) {
                commitAndEvictUpTo(seq);
            }

            logger.debug("DELETE key={} seq={} epoch={}", key, seq, leaderEpoch);
            return seq;

        } catch (WALException e) {
            throw new StorageException("DELETE failed for key: " + key, e);
        }
    }

    /**
     * Advance the engine's in-memory applied-seq floor to {@code seq}
     * and evict any WALIndex entries whose sequence is at or below
     * {@code seq}. Idempotent.
     *
     * <p>This is the async-engine-commit fast path: no {@code flush()},
     * no {@code applied_seq.meta} sidecar persist. The engine's
     * applied-seq floor is advanced in-memory only (AtomicLong bump),
     * so the WALIndex eviction can proceed immediately without waiting
     * on a per-write {@code fsync}. The durable sidecar is persisted
     * off-thread by {@link com.polyglotdb.engine.EngineSidecarCommitter}
     * on a 100ms cadence.
     *
     * <p>Safety: WALIndex eviction is safe because the WAL is the
     * durable source of truth — recovery replays from
     * {@code wal.readCheckpoint() + 1}, not from the sidecar. A lagging
     * sidecar only widens the WAL replay window on a future restart;
     * it never causes data loss.
     *
     * <p>Engines that do not implement {@link
     * com.polyglotdb.engine.EnginePersistenceContract} (legacy single-engine
     * shims) skip the advance step — the index is still evicted because
     * the engine write happened in-line before the index was populated.
     */
    private void commitAndEvictUpTo(long seq) {
        if (primaryEngine instanceof com.polyglotdb.engine.EnginePersistenceContract epc) {
            epc.advanceAppliedSeq(seq);
        }
        if (secondaryQueue == null) {
            walIndex.evictUpToSequence(seq);
        }
    }

    public StorageEngine getPrimaryEngine() {
        return primaryEngine;
    }

    /**
     * Architectural access point added for the Bug-HRC-2 fix.
     * HybridReplicationCoordinator reads the exact WALEntry that
     * {@link #put} / {@link #delete} just stored here, instead of
     * reconstructing one (which previously caused a two-sources-of-truth
     * divergence on System.nanoTime() / localNodeId / value bytes).
     *
     * <p><b>Subtlety:</b> callers MUST invoke this BEFORE
     * {@link #commitAndEvictUpTo(long)} evicts the entry from the
     * index. HRC implements this by:
     * <ol>
     *   <li>calling {@link #put} / {@link #delete} (which stores into
     *       walIndex),</li>
     *   <li>reading the entry via {@link #getWalIndex}{@code .get(key)},</li>
     *   <li>committing the durability via {@link #commitAndEvictUpTo},</li>
     *   <li>then handing the saved {@code WALEntry} to
     *       {@code replicationManager.markLocalAndPush}.</li>
     * </ol>
     */
    public com.polyglotdb.wal.WALIndex getWalIndex() {
        return walIndex;
    }

    public boolean hasSecondaryEngine() {
        return secondaryQueue != null;
    }

    public void setModeSelector(WalModeSelector selector) {
        this.modeSelector = selector;
    }

    public void setSecondaryOverflowJournal(SecondaryOverflowJournal journal) {
        // Construct-time guard: a non-null secondaryQueue requires a
        // non-null journal BEFORE the first write can land. Silent
        // invocation with `null` would pierce a runtime blind spot
        // (the put/delete fail-fast would fire on queue-saturation
        // only, leaving the small-batch case silently dropping).
        if (journal == null && secondaryQueue != null) {
            throw new IllegalStateException(
                "Cannot clear SecondaryOverflowJournal while secondaryQueue is wired. "
                    + "Wire a non-null journal when enabling a secondary engine.");
        }
        this.secondaryOverflowJournal = journal;
    }

    private WalMode effectiveMode() {
        if (modeSelector != null) {
            return modeSelector.determine();
        }
        return WalMode.ASYNC_GROUP_COMMIT;
    }
}