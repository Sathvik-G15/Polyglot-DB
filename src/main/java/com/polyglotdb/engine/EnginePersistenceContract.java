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