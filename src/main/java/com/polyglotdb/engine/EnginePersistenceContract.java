package com.polyglotdb.engine;

import com.polyglotdb.core.StorageException;
import com.polyglotdb.wal.WALEntry;

import java.util.List;

/**
 * Contract for storage engines that participate in WAL-replicated consensus.
 *
 * <p>All three engines (RocksDB, LMDB, HashEngine) must implement this
 * interface so that:
 * <ul>
 *   <li>The coordinator can query each engine's confirmed sequence number.</li>
 *   <li>Applied sequences are persisted durably and survive restarts.</li>
 *   <li>WAL garbage collection knows the floor below which entries
 *       are guaranteed recoverable from all engines.</li>
 * </ul>
 *
 * <p>The applied sequence number ({@link #appliedSeq()}) is the sequence
 * number of the highest WAL entry that this engine has confirmed applied.
 * It is persisted to a sidecar file {@code <engineDir>/applied_seq.meta}
 * using atomic tmp-rename-fsync so a crash never loses it.
 */
public interface EnginePersistenceContract {

    /**
     * Returns the sequence number of the highest WAL entry that has been
     * durably applied to this engine.
     *
     * <p>Invariant: if {@code appliedSeq() == N}, then the engine's on-disk
     * state reflects all WAL entries with sequence number {@code <= N}.
     * This is the foundation for WAL GC safety.
     *
     * @return the highest confirmed applied sequence, or {@code 0L} if no
     *         entries have been applied yet
     */
    long appliedSeq();

    /**
     * Forcibly set the applied sequence number.
     *
     * <p>Used by WAL recovery to establish the correct floor before replay
     * begins. Does NOT persist to sidecar — caller is responsible for ensuring
     * the engine state is durable before calling this.
     *
     * @param seq the sequence number to set as the highest confirmed applied
     */
    void setAppliedSeq(long seq);

    /**
     * Monotonically advance the in-memory applied-sequence floor to
     * {@code max(appliedSeq(), seq)}. No I/O, no flush, no sidecar persist —
     * just an in-memory bump so the WALIndex eviction protocol can rely
     * on a coherent {@code appliedSeq()} reading.
     *
     * <p>This is the per-write barrier in the async-engine-commit model:
     * the {@link com.polyglotdb.coordinator.WriteCoordinator} calls this on
     * every put/delete to keep {@link #appliedSeq()} in lockstep with the
     * WAL frontier, while a separate background committer periodically
     * durably persists the sidecar via {@link #persistAppliedSeq()}.
     *
     * <p>Idempotent: calling with {@code seq <= appliedSeq()} is a no-op.
     *
     * @param seq the WAL sequence number of the just-applied write
     */
    default void advanceAppliedSeq(long seq) {
        if (seq > appliedSeq()) {
            setAppliedSeq(seq);
        }
    }

    /**
     * Durably persist the current in-memory {@link #appliedSeq()} to the
     * engine's sidecar file. Called from the background
     * {@link com.polyglotdb.engine.EngineSidecarCommitter} on a fixed
     * cadence (so per-write WAL eviction does NOT have to wait on an
     * {@code raf.getFD().sync()}) and from {@code KVStore.close()} for
     * the final flush on shutdown.
     *
     * <p>Default implementation is a no-op for engines that do not
     * carry a sidecar. Engines that do (RocksDB, LMDB, HashEngine)
     * <b>must</b> override this.
     *
     * @throws StorageException if the sidecar write/fsync fails
     */
    default void persistAppliedSeq() throws StorageException {
        // no-op default; engines with a sidecar override this.
    }

    /**
     * Engine-side commit for a single WAL seq whose entries have already
     * been written via {@link com.polyglotdb.core.StorageEngine#put(String, byte[])}
     * (or {@link com.polyglotdb.core.StorageEngine#delete(String)}). Flushes the
     * engine (RocksDB memtable → SST, LMDB env.sync, HashEngine saveToDisk),
     * then atomically advances {@link #appliedSeq()} to {@code seq} and
     * writes the sidecar.
     *
     * <p>Implemented for the engines that have a flush-required durability
     * model. Safe to be called from the write path after every synchronous
     * put/delete — the {@link com.polyglotdb.wal.WALIndex#evictUpToSequence(long)}
     * call that follows relies on this method, so the index cannot outrun
     * the engine's actual durability.
     *
     * <p>Default {@link com.polyglotdb.core.StorageEngine#applyBatchAndBumpSeq}
     * already does {@code applyBatch + flush + bump}; this is the per-entry
     * parallel that the write coordinator drives.
     *
     * @param seq the WAL sequence number this put/delete has reached
     * @throws StorageException if the flush or persist fails; the seq has
     *         NOT been advanced and the index MUST NOT be evicted on the
     *         caller's behalf
     */
    default void commitAndBumpSeq(long seq) throws StorageException {
        setAppliedSeq(seq);
    }

    /**
     * Apply a batch of WAL entries and, only after all entries in the batch
     * are durably written to the engine, atomically advance {@link #appliedSeq()}
     * to {@code lastEntry.sequenceNumber()}.
     *
     * <p>The sidecar file {@code <engineDir>/applied_seq.meta} is updated
     * <em>after</em> the engine batch write is durable on disk. The caller
     * is responsible for calling {@link #flush()} before invoking this method
     * if the engine requires an explicit flush step (e.g. RocksDB).
     *
     * <p>Implementation requirements:
     * <ul>
     *   <li>All entries in {@code batch} must be applied to the engine first.</li>
     *   <li>Only after all are durable, {@code applied_seq.meta} must be
     *       rewritten via atomic tmp+rename+fsync.</li>
     *   <li>If the sidecar update fails, the engine state must remain valid
     *       (the batch has already been applied; recovery will re-sync).</li>
     * </ul>
     *
     * @param batch the WAL entries to apply, in sequence order; non-empty
     * @throws StorageException if the batch cannot be applied
     * @throws IllegalArgumentException if batch is null or empty
     */
    void applyBatchAndBumpSeq(List<WALEntry> batch) throws StorageException;
}