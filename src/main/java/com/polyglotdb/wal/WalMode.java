package com.polyglotdb.wal;

/**
 * WAL durability mode.
 *
 * <p>PolyglotDB supports three modes that trade throughput against per-write
 * durability semantics. Mode selection happens at runtime via
 * {@link WalModeSelector}; the WAL itself runs the appropriate path for each
 * call.
 *
 * <h2>Mode semantics</h2>
 *
 * <ul>
 *   <li>{@link #SYNCHRONOUS} — every {@code appendAsync} call awaits a
 *       per-write fsync before the returned future completes. Highest
 *       per-write durability; cap is the disk's fsync rate (~1k-10k writes/sec
 *       on commodity SSD). This is the safe-mode fallback chosen when the
 *       leader's lease confidence is low.</li>
 *
 *   <li>{@link #ASYNC_GROUP_COMMIT} — multiple concurrent appends share a
 *       single fsync. The window is either {@link WAL#DEFAULT_GROUP_COMMIT_WINDOW_MICROS}
 *       microseconds OR {@link WAL#DEFAULT_GROUP_COMMIT_BATCH_SIZE} entries —
 *       whichever fires first. Each client's {@code appendAsync} future
 *       resolves only AFTER its entry's containing batch has fsynced; this
 *       preserves the "ack after fsync" contract from the synchronous path.
 *       Throughput scales by the ratio of fetches-per-fsync; in practice this
 *       is the high-throughput single-node mode and the steady-state hybrid
 *       leader mode used when lease confidence is high.</li>
 *
 *   <li>{@link #AUTO} — selects one of the above at call time. The runtime
 *       selector decides based on leadership confidence (see
 *       {@link WalModeSelector}). Default mode for {@link WAL} construction.</li>
 * </ul>
 */
public enum WalMode {
    /**
     * Per-write fsync — slowest, most durable per entry. Safety net for
     * low-confidence leader paths.
     */
    SYNCHRONOUS,

    /**
     * Group fsync — fastest. Clients still see ack-after-fsync but the
     * fsync batch is shared across concurrent writers.
     */
    ASYNC_GROUP_COMMIT,

    /**
     * Delegate mode selection to {@link WalModeSelector} at each call site.
     * Recommended default for production deployments.
     */
    AUTO
}
