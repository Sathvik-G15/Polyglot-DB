package com.polyglotdb.wal;

/**
 * WAL durability mode.
 *
 * <p>PolyglotDB supports four modes that trade throughput against per-write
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
 *       Throughput scales by the ratio of entries-per-fsync; in practice this
 *       is the high-throughput single-node mode and the steady-state hybrid
 *       leader mode used when lease confidence is high.</li>
 *
 *   <li>{@link #QUORUM_REPLICATED} — ack-after-buffer with replicated
 *       quorum. The local {@code channel.write()} returns to the caller
 *       (no fsync on the hot path). Durability comes from waiting for
 *       {@code M} of {@code N} peers to confirm they received and buffered
 *       the entry via PUSH/ACK frames. Each peer fsyncs its own buffered
 *       writes on its own cadence (see
 *       {@link com.polyglotdb.replication.ReplicationConfig#writeQuorumTimeoutMs}).
 *       A write is durable iff at least one of those {@code M} peers
 *       survives long enough to fsync, OR the local node falls back to
 *       inline fsync when the quorum timeout fires. Highest throughput
 *       mode; requires {@code cluster.nodes >= 3} for full benefit.
 *       Single-node deployments degrade to local-fsync fallback.</li>
 *
 *   <li>{@link #AUTO} — selects one of the above at call time. The runtime
 *       selector decides based on leadership confidence and cluster size
 *       (see {@link WalModeSelector}). Default mode for {@link WAL} construction.</li>
 * </ul>
 */
public enum WalMode {
    /**
     * Per-write fsync — slowest, most durable per entry. Safety net for
     * low-confidence leader paths.
     */
    SYNCHRONOUS,

    /**
     * Group fsync — fast. Clients still see ack-after-fsync but the
     * fsync batch is shared across concurrent writers.
     */
    ASYNC_GROUP_COMMIT,

    /**
     * Ack-after-buffer with replicated M-of-N quorum. Fastest, durable as
     * long as the cluster has at least {@code writeQuorumSize} surviving
     * nodes. Requires a multi-node deployment to give any throughput win
     * over {@link #ASYNC_GROUP_COMMIT}; single-node deployments fall back
     * to local fsync.
     */
    QUORUM_REPLICATED,

    /**
     * Delegate mode selection to {@link WalModeSelector} at each call site.
     * Recommended default for production deployments.
     */
    AUTO
}
