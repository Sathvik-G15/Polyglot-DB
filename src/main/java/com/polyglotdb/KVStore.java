package com.polyglotdb;

import com.polyglotdb.coordinator.OperationRouter;
import com.polyglotdb.coordinator.ReadCoordinator;
import com.polyglotdb.coordinator.RouteDecision;
import com.polyglotdb.coordinator.SyncWorker;
import com.polyglotdb.coordinator.WorkloadTracker;
import com.polyglotdb.coordinator.WriteCoordinator;
import com.polyglotdb.coordinator.SyncCheckpoint;
import com.polyglotdb.coordinator.SecondaryOverflowJournal;
import com.polyglotdb.coordinator.subscribe.WALAppendBus;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.engine.EnginePersistenceContract;
import com.polyglotdb.engine.HashEngine;
import com.polyglotdb.engine.LMDBEngine;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.hybrid.HybridConfig;
import com.polyglotdb.hybrid.HybridReplicationCoordinator;
import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.ClusterIdentity;
import com.polyglotdb.network.PeerConnectionManager;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.replication.ReplicationManagerImpl;
import com.polyglotdb.replication.log.WALTruncator;
import com.polyglotdb.replication.log.WALWatermark;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
import com.polyglotdb.wal.WalModeSelector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.StampedLock;

/**
 * Single-node key-value store with multi-engine support.
 *
 * <p>This store supports two storage engines working together:
 * <ul>
 *   <li><b>Primary (RocksDB):</b> Receives synchronous writes, serves all reads.
 *       Provides read-your-writes consistency via WALIndex.</li>
 *   <li><b>Secondary (LMDB):</b> Receives asynchronous syncs via a background
 *       worker. Provides eventual consistency and read scaling.</li>
 * </ul>
 *
 * <p>Component layout:
 * <pre>
 * KVStore
 *   ├── WriteCoordinator ───────────────────────┐
 *   │   ├── WAL (durable)                       │
 *   │   ├── WALIndex (read-your-writes)         │
 *   │   └── PrimaryQueue ───────────────────────▼──→ SyncWorker → Secondary Engine
 *   │
 *   └── ReadCoordinator → WALIndex → Primary Engine (RocksDB)
 * </pre>
 *
 * <p>Durability: A write is durable when it returns from put()/delete().
 * This is because the WAL is fsync'd before the engine is updated.
 *
 * <p>Read-your-writes: After put() returns, subsequent get() calls
 * are guaranteed to see the written value. This is maintained by
 * checking the WALIndex before the engine.
 *
 * <p>Thread safety: KVStore itself is thread-safe (synchronized methods).
 * However, for high-throughput scenarios, consider running multiple
 * KVStore instances behind a load balancer rather than sharing one
 * instance across threads.
 *
 * @see WriteCoordinator for write flow details
 * @see ReadCoordinator for read flow details
 * @see SyncWorker for secondary engine sync details
 */
public class KVStore implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(KVStore.class);

    /**
     * Lock used to guard reads and writes against structural changes
     * (close, recovery). StampedLock gives readers an optimistic fast
     * path: tryOptimisticRead returns immediately, and the value
     * observed under that stamp must be validated before being acted on.
     * The downside of optimistic reads is that they may fail under
     * concurrent writes — we fall back to a read lock in that case.
     *
     * <p>The class-level {@code synchronized} that used to serialize ALL
     * reads and writes to this instance has been removed in favor of
     * this StampedLock. Each component (WAL, ReadCoordinator,
     * WriteCoordinator, engines) is itself thread-safe, so the lock here
     * is only needed for memory visibility / ordering across ops and to
     * keep {@code close()} exclusive with ongoing ops.
     */
    private final StampedLock gate = new StampedLock();

    /**
     * Default capacity for the secondary engine sync queue.
     * 10,000 entries should handle bursts of ~10 seconds at 1000 writes/sec.
     * If the queue fills up, the system may lag behind but won't lose data.
     */
    private static final int DEFAULT_SECONDARY_QUEUE_CAPACITY = 10_000;

    /**
     * Counter for naming replication worker threads uniquely across thread pools.
     * BUG-4 FIX: static counter outside thread factory lambdas so threads are named
     * replication-1, replication-2, etc. instead of all being named replication-1.
     */
    private static final java.util.concurrent.atomic.AtomicInteger REPLICATION_THREAD_COUNTER =
            new java.util.concurrent.atomic.AtomicInteger(1);

    /**
     * Root directory for all data files.
     * Stored for logging and to construct subdirectory paths.
     */
    private final Path dataDir;

    /**
     * Write-Ahead Log providing durability.
     * Every write is appended here and fsynced before returning to caller.
     */
    private final WAL wal;

    /**
     * In-memory index of recent WAL entries.
     * Provides read-your-writes consistency by serving recent writes
     * before checking the storage engine.
     */
    private final WALIndex walIndex;

    /**
     * Primary storage engine (RocksDB).
     * All reads go to this engine. All writes go here synchronously.
     */
    private final RocksDBEngine primaryEngine;

    /**
     * Secondary storage engine (LMDB), may be null if not configured.
     * Receives asynchronous syncs from SyncWorker.
     */
    private final StorageEngine secondaryEngine;

    /**
     * Queue for secondary engine sync.
     * WriteCoordinator puts entries here; SyncWorker consumes them.
     */
    private final BlockingQueue<WALEntry> secondaryQueue;

    /**
     * Hash cache engine (ConcurrentHashMap-based), may be null if not configured.
     * Provides hot-key caching for read acceleration.
     */
    private final HashEngine hashEngine;

    /**
     * Background worker that syncs entries to secondary engine.
     * Runs in a separate thread, polling the secondaryQueue.
     */
    private final SyncWorker syncWorker;

    private SecondaryOverflowJournal secondaryOverflowJournal;

    /**
     * Thread on which SyncWorker runs.
     * Stored so we can join it during close().
     */
    private final Thread syncThread;

    /**
     * Replication manager for distributed replication (may be null).
     * When non-null, handles push replication and backpressure.
     */
    private final ReplicationManagerImpl replicationManager;

    /**
     * Peer connection manager for distributed replication (may be null).
     * Manages Netty client/server connections to other nodes.
     */
    private final PeerConnectionManager peerConnectionManager;

    /**
     * Cached thread pool for replication I/O threads. Stored as a field
     * so it can be shut down in {@link #doClose()}. When non-null the
     * single-node constructor path leaves this null.
     */
    private java.util.concurrent.ExecutorService replicationExecutor;

    /**
     * Tracks workload statistics for routing decisions and observability.
     */
    private final WorkloadTracker workloadTracker;

    /**
     * Selects which engine to use for read and write operations.
     */
    private final OperationRouter operationRouter;

    /**
     * Coordinates the write path: WAL → WALIndex → PrimaryEngine → SecondaryQueue.
     */
    private final WriteCoordinator writeCoordinator;

    /**
     * Coordinates the read path: WALIndex → PrimaryEngine.
     * Always reads from primary (not secondary) to maintain consistency.
     */
    private final ReadCoordinator readCoordinator;

    /**
     * Leader-election service for the control plane (may be null in non-hybrid
     * mode). Started BEFORE {@link #replicationManager} in hybrid mode so that
     * the first outbound PUSH carries a valid {@code leaderEpoch}.
     *
     * <p>Wrapped via {@link LeaderElectionService#LeaderElectionService} factory
     * pattern: the implementation is constructed eagerly and reused.
     */
    private final LeaderElectionService leaderElectionService;

    /**
     * Phase-2 (hybrid) write coordinator. Wraps {@link #writeCoordinator} with
     * a lease-gating admission check and a {@code markLocalAndPush} call after
     * each successful apply. Null in non-hybrid mode.
     */
    private final HybridReplicationCoordinator hybridReplicationCoordinator;

    /**
     * Publication bus for WAL appends. Wired into the {@link WAL} during
     * construction so listeners (e.g. {@code SubscriptionServiceImpl} for the
     * Phase-3 server-streaming {@code Subscribe} RPC) are notified after each
     * batch fsync. Single instance per KVStore.
     */
    private final WALAppendBus walAppendBus = new WALAppendBus();

    /**
     * Cluster watermark tracker. The watermark = min(this node's applied seq,
     * every peer's applied seq). Set on construction from the primary engine's
     * loaded {@code applied_seq.meta}; updated as engine batches apply and as
     * peer ACKs land. Required by {@link WALTruncator} to compute the
     * truncation floor.
     */
    private final WALWatermark walWatermark = new WALWatermark();

    /**
     * Background truncator. Started by every {@link KVStore} mode (legacy,
     * replication-aware, and hybrid) so the WAL file is bounded over the
     * runtime. Uses {@link WAL#runUnderTruncateLock} to serialise against
     * concurrent appenders so a window between snapshot and rename cannot
     * leak entries.
     */
    private final WALTruncator walTruncator;

    /**
     * Background committer that periodically persists the primary engine's
     * in-memory {@code appliedSeq} to its sidecar file. Off-loads the
     * per-write fsync that {@link WriteCoordinator#commitAndEvictUpToPublic}
     * used to perform synchronously, so the per-write path no longer
     * blocks on {@code raf.getFD().sync() + atomic move}. The durable
     * WAL remains the source of truth for crash recovery; the sidecar is
     * a secondary floor ({@link com.polyglotdb.engine.EnginePersistenceContract}).
     */
    private com.polyglotdb.engine.EngineSidecarCommitter engineSidecarCommitter;

    /**
     * Optional metrics server to expose Prometheus metrics.
     */
    private MetricsServer metricsServer;

    /**
     * Open or create a single-engine KVStore at the given directory.
     *
     * @param dataDir root directory for all data files
     * @throws StorageException if any component fails to initialize
     * @deprecated Use {@link Builder} instead.
     */
    @Deprecated(forRemoval = true, since = "0.2.0")
    public KVStore(Path dataDir) throws StorageException {
        this(dataDir, false);
    }

    /**
     * Open or create a KVStore at the given directory.
     *
     * @param dataDir         root directory for all data files
     * @param enableSecondary if true, also creates LMDB as secondary engine
     * @throws StorageException if any component fails to initialize
     * @deprecated Use {@link Builder} instead.
     */
    @Deprecated(forRemoval = true, since = "0.2.0")
    public KVStore(Path dataDir, boolean enableSecondary) throws StorageException {
        this(dataDir, enableSecondary, false, 0);
    }

    /**
     * Open or create a KVStore at the given directory.
     *
     * @param dataDir         root directory for all data files
     * @param enableSecondary if true, also creates LMDB as secondary engine
     * @param enableHashCache if true, also creates HashEngine as hot-key cache
     * @throws StorageException if any component fails to initialize
     * @deprecated Use {@link Builder} instead.
     */
    @Deprecated(forRemoval = true, since = "0.2.0")
    public KVStore(Path dataDir, boolean enableSecondary, boolean enableHashCache) throws StorageException {
        this(dataDir, enableSecondary, enableHashCache, 0);
    }

    /**
     * Open or create a KVStore at the given directory with metrics.
     *
     * @param dataDir         root directory for all data files
     * @param enableSecondary if true, also creates LMDB as secondary engine
     * @param metricsPort     port for the Prometheus metrics server (0 to disable)
     * @throws StorageException if any component fails to initialize
     * @deprecated Use {@link Builder} instead.
     */
    @Deprecated(forRemoval = true, since = "0.2.0")
    public KVStore(Path dataDir, boolean enableSecondary, int metricsPort) throws StorageException {
        this(dataDir, enableSecondary, false, metricsPort);
    }

    /**
     * Open or create a KVStore at the given directory with engines and metrics.
     *
     * @param dataDir         root directory for all data files
     * @param enableSecondary if true, also creates LMDB as secondary engine
     * @param enableHashCache if true, also creates HashEngine as hot-key cache
     * @param metricsPort     port for the Prometheus metrics server (0 to disable)
     * @throws StorageException if any component fails to initialize
     * @deprecated Use {@link Builder} instead.
     */
    @Deprecated(forRemoval = true, since = "0.2.0")
    public KVStore(Path dataDir, boolean enableSecondary, boolean enableHashCache, int metricsPort) throws StorageException {
        this(dataDir, enableSecondary, enableHashCache, metricsPort, true);
    }

    /**
     * Canonical constructor: initializes all fields and starts all components.
     * Called by {@link Builder#build()}.
     */
    private KVStore(Path dataDir, boolean enableSecondary, boolean enableHashCache, int metricsPort, boolean dummy) {
        this.dataDir = dataDir;
        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException("Failed to create data directory: " + dataDir, e);
        }

        logger.info("Opening KVStore at: {} (secondary={}, hashCache={})", dataDir, enableSecondary, enableHashCache);

        this.wal = new WAL(dataDir.resolve("wal.log"));
        this.wal.setAppendBus(walAppendBus);
        // Wire the WAL mode selector so the group-commit worker is engaged
        // by default. Single-node stores default to ASYNC_GROUP_COMMIT
        // (the safe-default fast path) via the selector's determine(); the
        // hybrid constructor overrides hybridMode + leaseConfidence once the
        // leader service is up.
        com.polyglotdb.wal.WalModeSelector walModeSelector =
            new com.polyglotdb.wal.WalModeSelector();
        this.wal.setModeSelector(walModeSelector);
        this.walIndex = new WALIndex(100_000);

        this.primaryEngine = new RocksDBEngine(dataDir.resolve("rocksdb"));

        if (enableHashCache) {
            this.hashEngine = new HashEngine(dataDir.resolve("hash-engine"));
        } else {
            this.hashEngine = null;
        }

        SecondaryOverflowJournal overflowJournal = null;
        if (enableSecondary) {
            this.secondaryEngine = new LMDBEngine(dataDir.resolve("lmdb"));
            this.secondaryQueue = new LinkedBlockingQueue<>(DEFAULT_SECONDARY_QUEUE_CAPACITY);
            try {
                overflowJournal = new SecondaryOverflowJournal(dataDir);
                this.secondaryOverflowJournal = overflowJournal;
            } catch (java.io.IOException e) {
                throw new StorageException("Failed to create secondary overflow journal", e);
            }
            this.syncWorker = new SyncWorker("lmdb-sync", secondaryQueue, secondaryEngine,
                    new SyncCheckpoint(dataDir),
                    java.util.Optional.ofNullable(hashEngine),
                    wal,
                    overflowJournal);
            this.syncWorker.setWalIndex(this.walIndex);
            this.syncThread = new Thread(syncWorker, "sync-worker-lmdb");
            this.syncThread.start();
            logger.info("Secondary engine (LMDB) started with WAL rehydration enabled");
        } else {
            this.secondaryEngine = null;
            this.secondaryQueue = null;
            this.syncWorker = null;
            this.syncThread = null;
        }

        this.replicationManager = null;
        this.peerConnectionManager = null;
        this.leaderElectionService = null;
        this.hybridReplicationCoordinator = null;

        this.workloadTracker = new WorkloadTracker();
        this.operationRouter = new OperationRouter(workloadTracker, hashEngine, secondaryEngine, primaryEngine);

        this.writeCoordinator = new WriteCoordinator(wal, walIndex, primaryEngine, secondaryQueue, null, hashEngine, operationRouter, workloadTracker);
        this.writeCoordinator.setModeSelector(walModeSelector);
        this.writeCoordinator.setSecondaryOverflowJournal(overflowJournal);
        this.readCoordinator = new ReadCoordinator(walIndex, primaryEngine, operationRouter, workloadTracker);

        // Seed the cluster watermark from whatever the primary engine has
        // already durably applied (loaded from its sidecar in the engine's
        // constructor). The truncator uses this as the floor for safe
        // truncation.
        if (primaryEngine instanceof EnginePersistenceContract epc) {
            walWatermark.setMyAppliedSeq(epc.appliedSeq());
        }

        // Truncator: prune the WAL above HEAD_ROOM below the watermark. In
        // legacy mode the watermark is overwhelmingly the local applied seq
        // because there are no peers; truncator is mostly idle here but
        // correctness still holds because HEAD_ROOM absorbs any transient
        // lag.
        this.walTruncator = new WALTruncator(wal, walWatermark,
                WALTruncator.DEFAULT_HEAD_ROOM,
                WALTruncator.DEFAULT_TRUNCATE_INTERVAL_MS);

        recover();

        startEngineSidecarCommitter();

        if (metricsPort > 0) {
            try {
                this.metricsServer = new MetricsServer(metricsPort, this, this.syncWorker);
                this.metricsServer.start();
            } catch (IOException e) {
                throw new StorageException("Failed to start MetricsServer on port " + metricsPort, e);
            }
        } else {
            this.metricsServer = null;
        }

        walTruncator.start();

        logger.info("KVStore ready at: {} (secondary={})", dataDir, enableSecondary);
    }

    /**
     * Canonical constructor for replication mode: initializes all fields and starts replication.
     * Called by {@link Builder#build()} when replicationConfig is set.
     */
    private KVStore(Path dataDir, ReplicationConfig replConfig) {
        this.dataDir = dataDir;

        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException("Failed to create data directory: " + dataDir, e);
        }

        this.primaryEngine = new RocksDBEngine(dataDir.resolve("rocksdb"));
        this.wal = new WAL(dataDir.resolve("wal.log"), replConfig.localNodeId());
        this.wal.setAppendBus(walAppendBus);
        // Wire the WAL mode selector. Replication-mode single-node stores
        // default to ASYNC_GROUP_COMMIT — the selector's determine()
        // returns ASYNC unless hybridMode is explicitly set. Hybrid mode
        // overrides this once the leader service starts.
        com.polyglotdb.wal.WalModeSelector walModeSelector =
            new com.polyglotdb.wal.WalModeSelector();
        // Phase-5 (QUORUM_REPLICATED): wire the cluster size so the
        // selector can auto-pick QUORUM_REPLICATED when N>=3. The supplier
        // reads from the immutable replConfig so it never changes after
        // startup (replacing the supplier is a separate config knob).
        final int clusterSize = replConfig.clusterNodes().size();
        walModeSelector.setClusterSizeSupplier(() -> clusterSize);
        // PR-2: opt the replication-only constructor into QUORUM_REPLICATED
        // when the cluster is large enough. The flag is independent of
        // {@code hybridMode} so single-node deployments (N<3) keep the
        // async-group-commit default and don't accidentally trigger the
        // quorum path with no peers to ack.
        if (clusterSize >= 3) {
            walModeSelector.setQuorumModeEnabled(true);
        }
        this.wal.setModeSelector(walModeSelector);
        this.walIndex = new WALIndex(100_000);

        this.secondaryEngine = null;
        this.secondaryQueue = null;
        this.syncWorker = null;
        this.syncThread = null;
        this.hashEngine = null;

        this.replicationExecutor =
            java.util.concurrent.Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r, "replication-" + REPLICATION_THREAD_COUNTER.getAndIncrement());
                return t;
            });

        this.replicationManager = new ReplicationManagerImpl(
            replConfig, wal, primaryEngine, replConfig.localNodeId(), this.replicationExecutor,
            this.walWatermark
        );
        this.peerConnectionManager = new PeerConnectionManager(
            replConfig, replicationManager, replConfig.localNodeId(), this.replicationExecutor
        );
        this.leaderElectionService = null;
        this.hybridReplicationCoordinator = null;

        try {
            this.replicationManager.start();
            this.peerConnectionManager.start();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StorageException("Interrupted while starting replication", e);
        }

        this.replicationManager.setPeerConnectionManager(this.peerConnectionManager);

        // PR-2 (QUORUM_REPLICATED): give the WAL a handle on the
        // replication manager so its group-commit workers can await the
        // M-of-N peer quorum before completing each appendAsync future.
        // Without this attachment, QUORUM_REPLICATED mode silently falls
        // back to inline fsync (see WALShard.awaitQuorumForBatch).
        //
        // The 3-arg overload also wires
        // {@code replConfig.periodicPeerSyncIntervalMs()} so
        // {@link WALShard#isBufferedMode()} returns true once a
        // replication manager is attached. Without this,
        // {@code isBufferedMode()} would still be false because the
        // field defaults to 0L and the periodic fsync thread never
        // starts.
        this.wal.attachReplicationManager(this.replicationManager,
            replConfig.writeQuorumTimeoutMs(),
            replConfig.periodicPeerSyncIntervalMs());

        // PR-2: plumb the configured write-quorum size M into every
        // local shard so awaitQuorumForBatch honors the operator's
        // intent rather than the previously hard-coded
        // {@code Math.min(2, clusterSize-1)} which silently capped
        // M-of-N at 2.
        this.wal.setWriteQuorumSize(replConfig.writeQuorumSize());

        this.workloadTracker = new WorkloadTracker();
        this.operationRouter = new OperationRouter(workloadTracker, null, null, primaryEngine);
        this.writeCoordinator = new WriteCoordinator(wal, walIndex, primaryEngine, secondaryQueue, replicationManager, null, operationRouter, workloadTracker);
        this.writeCoordinator.setModeSelector(walModeSelector);
        this.readCoordinator = new ReadCoordinator(walIndex, primaryEngine, operationRouter, workloadTracker);

        // Seed the cluster watermark from the engine's durably-applied seq.
        // Peer ACKs reported via {@link ReplicationManagerImpl#onAck} push
        // observed(seq) into the same watermark, so the truncator has a
        // working minimum across local + peer applied seqs.
        if (primaryEngine instanceof EnginePersistenceContract epc) {
            walWatermark.setMyAppliedSeq(epc.appliedSeq());
        }
        this.walTruncator = new WALTruncator(wal, walWatermark,
                WALTruncator.DEFAULT_HEAD_ROOM,
                WALTruncator.DEFAULT_TRUNCATE_INTERVAL_MS);

        recover();

        startEngineSidecarCommitter();

        this.metricsServer = null;

        walTruncator.start();

        logger.info("KVStore ready at: {} (nodeId={})", dataDir, replConfig.localNodeId());
    }

    private static void closeQuietly(com.polyglotdb.core.StorageEngine c, String name) {
        if (c == null) return;
        try {
            c.close();
        } catch (Exception e) {
            logger.warn("Quiet close failed for {}: {}", name, e.toString());
        }
    }

    private static void closeQuietly(WAL c, String name) {
        if (c == null) return;
        try {
            c.close();
        } catch (Exception e) {
            logger.warn("Quiet close failed for {}: {}", name, e.toString());
        }
    }

    private static void closeQuietly(LeaderElectionService c, String name) {
        if (c == null) return;
        try {
            c.close();
        } catch (Exception e) {
            logger.warn("Quiet close failed for {}: {}", name, e.toString());
        }
    }

    private static void shutdownExecutorQuietly(java.util.concurrent.ExecutorService exec) {
        if (exec == null) return;
        exec.shutdownNow();
        try {
            if (!exec.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS)) {
                logger.warn("Executor did not terminate within 2s");
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static void rollbackHybridStartup(
            WAL wal,
            com.polyglotdb.core.StorageEngine primaryEngine,
            LeaderElectionService leaderElectionService,
            com.polyglotdb.replication.ReplicationManager replicationManager,
            com.polyglotdb.network.PeerConnectionManager peerConnectionManager,
            java.util.concurrent.ExecutorService replicationExecutor) {
        if (replicationManager != null) {
            try { replicationManager.stop(); } catch (Exception e) { logger.warn("replicationManager.stop: {}", e.toString()); }
        }
        if (peerConnectionManager != null) {
            try { peerConnectionManager.stop(); } catch (Exception e) { logger.warn("peerConnectionManager.stop: {}", e.toString()); }
        }
        shutdownExecutorQuietly(replicationExecutor);
        closeQuietly(leaderElectionService, "leaderElectionService");
        closeQuietly(wal, "wal");
        closeQuietly(primaryEngine, "primaryEngine");
    }

    /**
     * Phase-2 (hybrid) constructor for {@link KVStore}.
     *
     * <p>Strict construction order (per M2 Step 5 plan):
     * <ol>
     *   <li>Instantiate {@link LeaderElectionService} from the control-plane config.</li>
     *   <li><b>START</b> the leader service <i>before</i> anything else — a
     *       valid {@code currentEpoch()} must be observable when the first
     *       push is scheduled.</li>
     *   <li>Instantiate {@link ReplicationManagerImpl} and {@link PeerConnectionManager}.</li>
     *   <li><b>START</b> the replication subsystem.</li>
     *   <li>Build {@link WorkloadTracker}, {@link OperationRouter},
     *       {@link WriteCoordinator}, {@link ReadCoordinator}.</li>
     *   <li>Build the {@link HybridReplicationCoordinator} wrapping the
     *       {@code writeCoordinator} — this is the entry point for hybrid writes.</li>
     *   <li>{@code recover()} WAL — only AFTER the leader service is up, so
     *       recovery writes cannot bypass fencing.</li>
     * </ol>
     *
     * <p>Synthetic single-node mode is intentionally not given any
     * auto-tick scheduler — the lease is always valid and epochs increment
     * only on explicit transitions.
     *
     * @throws StorageException on any wiring failure
     */
    private KVStore(Path dataDir, HybridConfig hybridConfig) throws StorageException {
        this.dataDir = dataDir;
        ControlPlaneConfig ctrlCfg = hybridConfig.controlPlaneConfig();
        ReplicationConfig replCfg = hybridConfig.replicationConfig();

        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new StorageException("Failed to create data directory: " + dataDir, e);
        }

        this.primaryEngine = new RocksDBEngine(dataDir.resolve("rocksdb"));
        this.wal = new WAL(dataDir.resolve("wal.log"), replCfg.localNodeId());
        this.wal.setAppendBus(walAppendBus);
        // Hybrid mode: the selector is wired AFTER the leader service
        // starts so the lease-confidence callback can consult live state.
        // Initial hybridMode=true and a defensive leaseConfidence
        // supplier — overridden in Step 4 once the leader service is up.
        // Phase-3 audit fix: leaseConfidence is set to a defensive
        // () -> false BEFORE setHybridMode(true) so any concurrent
        // wal.appendAsync during startup falls back to SYNCHRONOUS
        // (safe default) rather than ASYNC_GROUP_COMMIT (which would
        // trust an uninitialised lease state). The real callback is
        // installed in Step 4 after LeaderElectionService.start().
        WalModeSelector walModeSelector = new WalModeSelector();
        walModeSelector.setLeaseConfidence(() -> false);
        walModeSelector.setHybridMode(true);
        // Phase-5 (QUORUM_REPLICATED): wire cluster size so AUTO mode
        // picks QUORUM_REPLICATED when N>=3.
        final int clusterSize = replCfg.clusterNodes().size();
        walModeSelector.setClusterSizeSupplier(() -> clusterSize);
        this.wal.setModeSelector(walModeSelector);
        this.walIndex = new WALIndex(100_000);

        this.secondaryEngine = null;
        this.secondaryQueue = null;
        this.syncWorker = null;
        this.syncThread = null;
        this.hashEngine = null;

        // ----------------------------------------------------------------
        // Step 1 — Instantiate LeaderElectionService from the control plane.
        // Persists cluster identity (.ratis-group-id) on construction.
        // ----------------------------------------------------------------
        try {
            ctrlCfg.assertAndPersistIdentity();
        } catch (Exception e) {
            throw new StorageException("Failed to persist control-plane cluster identity", e);
        }
        try {
            this.leaderElectionService = LeaderElectionService.start(ctrlCfg);
        } catch (IOException e) {
            closeQuietly(wal, "wal");
            closeQuietly(primaryEngine, "primaryEngine");
            throw new StorageException("Failed to start LeaderElectionService", e);
        }

        // ----------------------------------------------------------------
        // Step 2 — Instantiate the replication subsystem.
        // ----------------------------------------------------------------
        this.replicationExecutor =
            java.util.concurrent.Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r,
                    "replication-" + REPLICATION_THREAD_COUNTER.getAndIncrement());
                return t;
            });

        this.replicationManager = new ReplicationManagerImpl(
            replCfg, wal, primaryEngine, replCfg.localNodeId(), this.replicationExecutor,
            this.walWatermark
        );
        this.peerConnectionManager = new PeerConnectionManager(
            replCfg, replicationManager, replCfg.localNodeId(), this.replicationExecutor
        );

        // ----------------------------------------------------------------
        // Step 3 — START replication. The leader service is already up and
        // observable, so the very first outbound PUSH will carry the
        // current Raft term as its leaderEpoch.
        //
        // Phase-3 audit fix: any failure during the post-LeaderElection
        // startup must roll back LeaderElectionService + wal + primaryEngine
        // so a transient startup failure (e.g. Netty port bind failure)
        // does not leak native handles. Pre-fix the constructor returned
        // without closing anything on failure.
        // ----------------------------------------------------------------
        boolean replicationStarted = false;
        try {
            this.replicationManager.start();
            this.peerConnectionManager.start();
            replicationStarted = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            rollbackHybridStartup(wal, primaryEngine, leaderElectionService,
                replicationManager, peerConnectionManager, replicationExecutor);
            throw new StorageException("Interrupted while starting replication", e);
        } catch (RuntimeException e) {
            rollbackHybridStartup(wal, primaryEngine, leaderElectionService,
                replicationManager, peerConnectionManager, replicationExecutor);
            throw new StorageException("Failed to start replication", e);
        }
        if (!replicationStarted) {
            // Defensive: should be unreachable given the two branches above.
            rollbackHybridStartup(wal, primaryEngine, leaderElectionService,
                replicationManager, peerConnectionManager, replicationExecutor);
            throw new StorageException("Replication failed to start (unknown error)");
        }

        this.replicationManager.setPeerConnectionManager(this.peerConnectionManager);

        // Phase-5 (QUORUM_REPLICATED): wire WAL <-> replication manager so
        // the group-commit workers can await the M-of-N peer quorum.
        this.wal.attachReplicationManager(this.replicationManager,
            replCfg.writeQuorumTimeoutMs());

        // ----------------------------------------------------------------
        // Step 4 — Common monkey-pieces.
        //
        // Wire the lease-confidence callback so the WalModeSelector picks
        // ASYNC_GROUP_COMMIT while the leader holds its lease (the steady-
        // state fast path) and falls back to SYNCHRONOUS when lease
        // confidence drops (safety net during leadership transitions).
        // ----------------------------------------------------------------
        walModeSelector.setLeaseConfidence(() -> {
            try {
                return this.leaderElectionService != null
                    && this.leaderElectionService.ownsLease();
            } catch (RuntimeException e) {
                return false;
            }
        });

        this.workloadTracker = new WorkloadTracker();
        this.operationRouter = new OperationRouter(workloadTracker, null, null, primaryEngine);
        this.writeCoordinator = new WriteCoordinator(
            wal, walIndex, primaryEngine, secondaryQueue,
            replicationManager, null, operationRouter, workloadTracker);
        this.writeCoordinator.setModeSelector(walModeSelector);
        this.readCoordinator = new ReadCoordinator(
            walIndex, primaryEngine, operationRouter, workloadTracker);

        // ----------------------------------------------------------------
        // Step 5 — Hybrid wrapper around WriteCoordinator.
        // ----------------------------------------------------------------
        this.hybridReplicationCoordinator = new HybridReplicationCoordinator(
            this.leaderElectionService,
            this.writeCoordinator,
            this.replicationManager,
            replCfg.localNodeId());

        // ----------------------------------------------------------------
        // Step 6 — Recover WAL after control plane is up so a replayed
        // write cannot bypass fencing (epoch=0 writes will be rejected on
        // receive by any non-cold-boot peer).
        // ----------------------------------------------------------------
        // Phase-3 audit fix: seed the watermark BEFORE recover() so a
        // pre-fix ordering where truncator.start() raced recover()
        // cannot truncate an entry that recovery was about to replay.
        // The single-node and replication constructors already follow
        // this order; the hybrid constructor did not.
        // ----------------------------------------------------------------
        if (primaryEngine instanceof EnginePersistenceContract epc) {
            walWatermark.setMyAppliedSeq(epc.appliedSeq());
        }

        recover();

        startEngineSidecarCommitter();

        this.walTruncator = new WALTruncator(wal, walWatermark,
                WALTruncator.DEFAULT_HEAD_ROOM,
                WALTruncator.DEFAULT_TRUNCATE_INTERVAL_MS);

        this.metricsServer = null;

        walTruncator.start();

        logger.info("KVStore ready (hybrid) at: {} (nodeId={}, controlPort={})",
            dataDir, replCfg.localNodeId(), ctrlCfg.controlPort());
    }

    /**
     * Builder for constructing {@link KVStore} instances with a fluent API.
     *
     * <p>Example usage:
     * <pre>{@code
     * KVStore store = new KVStore.Builder()
     *     .dataDir(Path.of("/data/mystore"))
     *     .enableSecondary(true)
     *     .enableHashCache(true)
     *     .metricsPort(9090)
     *     .build();
     * }</pre>
     */
    public static class Builder {
        private Path dataDir;
        private boolean enableSecondary = false;
        private boolean enableHashCache = false;
        private int metricsPort = 0;
        private ReplicationConfig replicationConfig = null;
        private HybridConfig hybridConfig = null;

        public Builder dataDir(Path dataDir) {
            this.dataDir = dataDir;
            return this;
        }

        public Builder enableSecondary(boolean enableSecondary) {
            this.enableSecondary = enableSecondary;
            return this;
        }

        public Builder enableHashCache(boolean enableHashCache) {
            this.enableHashCache = enableHashCache;
            return this;
        }

        public Builder metricsPort(int metricsPort) {
            this.metricsPort = metricsPort;
            return this;
        }

        public Builder replicationConfig(ReplicationConfig replicationConfig) {
            this.replicationConfig = replicationConfig;
            return this;
        }

        public Builder hybridReplication(HybridConfig hybridConfig) {
            this.hybridConfig = Objects.requireNonNull(hybridConfig);
            return this;
        }

        public KVStore build() {
            if (dataDir == null) {
                throw new IllegalStateException(
                    "dataDir is required. Call dataDir(path) before build()");
            }
            if (enableSecondary && replicationConfig != null) {
                throw new IllegalStateException(
                    "Cannot use legacy replication with secondary engine: "
                  + "legacy replication owns its own apply path.");
            }
            if (enableHashCache && replicationConfig != null) {
                throw new IllegalStateException(
                    "Cannot use legacy replication with HashEngine cache: "
                  + "legacy replication owns its own apply path.");
            }
            if (hybridConfig != null && replicationConfig != null) {
                throw new IllegalStateException(
                    "Cannot enable both legacy replication and hybrid mode");
            }
            if (hybridConfig != null && enableSecondary) {
                throw new IllegalStateException(
                    "Cannot combine hybridReplication with enableSecondary: "
                  + "hybrid mode owns its own apply path and the secondary engine "
                  + "would be silently discarded.");
            }
            if (hybridConfig != null && enableHashCache) {
                throw new IllegalStateException(
                    "Cannot combine hybridReplication with enableHashCache: "
                  + "hybrid mode owns its own apply path and the hash cache "
                  + "would be silently discarded.");
            }
            if (hybridConfig != null) {
                hybridConfig.validate();
            }
            if (metricsPort < 0 || metricsPort > 65535) {
                throw new IllegalArgumentException("Invalid metricsPort: " + metricsPort);
            }
            if (hybridConfig != null) {
                return new KVStore(dataDir, hybridConfig);
            }
            if (replicationConfig != null) {
                return new KVStore(dataDir, replicationConfig);
            }
            return new KVStore(dataDir, enableSecondary, enableHashCache, metricsPort, true);
        }
    }

    /**
     * Store a key-value pair.
     *
     * <p>The write is durable as soon as this method returns.
     * The entry is fsynced to the WAL before the engine is updated.
     *
     * <p>If dual-engine is configured, the entry is also queued
     * for async sync to the secondary engine.
     *
     * @param key   the key, must not be null or empty
     * @param value the value, must not be null
     * @throws IllegalArgumentException if key is null/empty or value is null
     * @throws StorageException        if the write fails
     */
    public void put(String key, byte[] value) throws StorageException {
        validateKey(key);
        if (value == null) {
            throw new IllegalArgumentException("Value cannot be null");
        }
        // Acquire READ lock so concurrent writers can fan-in and the
        // group-commit worker can amortize them across a single fsync
        // (the class-level StampedLock is only needed for memory
        // visibility / ordering across ops and to keep close()
        // exclusive with ongoing ops — see class Javadoc).
        // Pre-fix held writeLock across the WAL appendAsync().get(),
        // serializing all writers end-to-end and defeating group-commit
        // batching (avgEntriesPerFsync collapsed to 1.00).
        long stamp = gate.readLock();
        try {
            if (hybridReplicationCoordinator != null) {
                // Phase-2 (hybrid): lease-gated write via HybridReplicationCoordinator.
                // The WriteCoordinator inside it is what produces the durable WAL
                // append; we do NOT call writeCoordinator.put directly here.
                try {
                    hybridReplicationCoordinator.put(key, value);
                } catch (com.polyglotdb.hybrid.NotLeaderException nle) {
                    // Re-thrown as a StorageException so the public surface of KVStore
                    // remains exception-stable.
                    throw new StorageException(nle.getMessage(), nle);
                }
                return;
            }
            writeCoordinator.put(key, value);
        } finally {
            gate.unlockRead(stamp);
        }
    }

    /**
     * Retrieve the value for a key.
     *
     * <p>Checks the WAL index before the engine to guarantee
     * read-your-writes consistency. Always reads from primary engine
     * (not secondary) for strong consistency.
     *
     * @param key the key to look up, must not be null or empty
     * @return the value bytes, or {@code null} if the key does not exist
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException        if the read fails
     */
    public byte[] get(String key) throws StorageException {
        validateKey(key);
        // Optimistic read — fast path: no contention. After the read,
        // we validate the stamp; if a writer raced, retry under read
        // lock. Either way no global serialisation.
        long stamp = gate.tryOptimisticRead();
        if (stamp != 0L) {
            try {
                byte[] v = readCoordinator.get(key);
                if (gate.validate(stamp)) {
                    return v;
                }
            } catch (RuntimeException re) {
                // fall through to locked read
            }
        }
        stamp = gate.readLock();
        try {
            return readCoordinator.get(key);
        } finally {
            gate.unlockRead(stamp);
        }
    }

    /**
     * Delete a key-value pair.
     *
     * <p>No-op if the key does not exist.
     * Writes a tombstone to the WAL index immediately so subsequent
     * reads return null before the engine applies the delete.
     *
     * @param key the key to delete, must not be null or empty
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException        if the delete fails
     */
    public void delete(String key) throws StorageException {
        validateKey(key);
        // READ lock for the same reason as put() — concurrent deleters
        // can fan into the group-commit worker; close() still
        // excluses via gate.writeLock() (line ~1380).
        long stamp = gate.readLock();
        try {
            if (hybridReplicationCoordinator != null) {
                try {
                    hybridReplicationCoordinator.delete(key);
                } catch (com.polyglotdb.hybrid.NotLeaderException nle) {
                    throw new StorageException(nle.getMessage(), nle);
                }
                return;
            }
            writeCoordinator.delete(key);
        } finally {
            gate.unlockRead(stamp);
        }
    }

    /**
     * Range-scan over {@code [startKey, endKey]} inclusive. Backed by
     * {@link com.polyglotdb.engine.scan.EngineScanIterator}, which walks
     * the WAL and is engine-agnostic.
     *
     * <p>Reads are <b>consistent with the WAL's truncated frontier</b>;
     * rows that have been physically truncated by the
     * {@link com.polyglotdb.replication.log.WALTruncator} are not visible.
     * For benchmarking purposes (YCSB scan workload) this matches the
     * expected behaviour: scans see exactly what {@code get()} would see,
     * no more.
     *
     * <p>Closing the iterator releases any internal buffers and is
     * mandatory if the caller wants to free resources eagerly.
     *
     * @param startKey inclusive lower bound, or {@code null} for unbounded
     * @param endKey   inclusive upper bound, or {@code null} for unbounded
     * @return iterator over matching live rows (tombstones filtered out)
     * @throws StorageException if the scan cannot be started
     */
    public com.polyglotdb.engine.scan.EngineScanIterator scan(
            String startKey, String endKey) throws StorageException {
        if (wal == null) {
            throw new StorageException("WAL is not initialised");
        }
        return com.polyglotdb.engine.scan.EngineScanIterator.overRange(
            wal, startKey, endKey, workloadTracker);
    }

    /**
     * Check whether a key exists and has not been deleted.
     *
     * @param key the key to check, must not be null or empty
     * @return {@code true} if the key exists and is not deleted
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException        if the check fails
     */
    public boolean exists(String key) throws StorageException {
        validateKey(key);
        long stamp = gate.tryOptimisticRead();
        if (stamp != 0L) {
            try {
                boolean v = readCoordinator.exists(key);
                if (gate.validate(stamp)) {
                    return v;
                }
            } catch (RuntimeException re) {
                // fall through to locked read
            }
        }
        stamp = gate.readLock();
        try {
            return readCoordinator.exists(key);
        } finally {
            gate.unlockRead(stamp);
        }
    }

    /**
     * Flush the primary engine to ensure all pending writes are durable.
     *
     * <p>After this call, all previously acknowledged writes are durable
     * in the primary storage engine's SST files.
     *
     * <p><b>When to call flush:</b>
     *
     * <p>Before evicting WALIndex entries (to ensure engine has the data):
     * <pre>
     * store.put("key", "value".getBytes());
     * store.flush();
     * </pre>
     *
     * <p>The WAL itself provides durability, so flush() is optional
     * for crash recovery. It's needed when you want to ensure the
     * primary engine has all entries before evicting from WALIndex.
     *
     * @throws StorageException if flush fails
     */
    public void flush() throws StorageException {
        long stamp = gate.writeLock();
        try {
            primaryEngine.flush();
        } finally {
            gate.unlockWrite(stamp);
        }
    }

    /**
     * Get the current metrics from the primary storage engine.
     *
     * @return engine metrics
     */
    public com.polyglotdb.core.EngineMetrics getMetrics() {
        // Metrics are atomic counters (LongAdder) — safe to read unstable.
        return primaryEngine.getMetrics();
    }

    /**
     * Get the current workload profile for observability.
     *
     * @return workload profile snapshot
     */
    public WorkloadTracker.WorkloadProfile getWorkloadProfile() {
        // WorkloadTracker snapshot is internally consistent, no gate needed.
        return workloadTracker.getProfile();
    }

    /**
     * Explain which engine would be selected for a given key.
     *
     * @param key the key to route
     * @return the routing decision with engine type and reason
     */
    public RouteDecision getRouteDecision(String key) {
        return operationRouter.explainReadRouting(key);
    }

    public ReplicationManager getReplicationManager() {
        return replicationManager;
    }

    /**
     * Returns the cluster watermark used by the WAL truncator. Test-only
     * accessor for invariants coverage.
     */
    public com.polyglotdb.replication.log.WALWatermark getWalWatermark() {
        return walWatermark;
    }

    /**
     * Phase-6 sticky-read helper. Returns the current leader's node id
     * for use in the {@code x-polyglotdb-leader} trailer on a
     * {@code FAILED_PRECONDITION} redirect response. Returns null if
     * no leader can be determined (e.g. single-node synthetic mode).
     */
    public String currentLeaderId() {
        if (leaderElectionService != null) {
            return leaderElectionService.currentLeaderId();
        }
        // Non-hybrid mode: this node IS the only node.
        return localNodeId();
    }

    /** Local node id from the WAL; used for default leader-id and tests. */
    private String localNodeId() {
        return wal != null ? wal.localNodeId() : null;
    }

    /**
     * Returns the truncator so test harnesses can drive manual truncation
     * passes without waiting for the periodic scheduler.
     */
    public com.polyglotdb.replication.log.WALTruncator getWalTruncator() {
        return walTruncator;
    }

    public long getSyncWorkerSyncedCount() {
        return syncWorker != null ? syncWorker.getSyncedCount() : 0L;
    }

    public long getSyncWorkerQueueDepth() {
        return syncWorker != null ? syncWorker.getQueueDepth() : 0;
    }

    public boolean isSyncWorkerRunning() {
        return syncWorker != null && syncWorker.isRunning();
    }

    /**
     * Returns the publication bus for in-process subscribers to WAL appends.
     *
     * <p>Phase-3 server-streaming {@code Subscribe} uses this to register a
     * listener that pushes {@link com.polyglotdb.grpc.SubscribeEvent}s back
     * to the gRPC client. Each {@link KVStore} returns the same instance
     * it wired into its {@link WAL}.
     */
    public WALAppendBus getWalAppendBus() {
        return walAppendBus;
    }

    /**
     * Direct accessor for the warranty-log. Reserved for tests and Phase-3
     * RPC implementations that need {@code readFrom(seq)} / sequence
     * queries. Most callers should use {@link #getClusterStatus()} for
     * high-level visibility.
     */
    public WAL getWal() {
        return wal;
    }

    /**
     * Direct accessor for the leader-election service. {@code null} when
     * the {@code KVStore} was opened in non-hybrid (single-node without a
     * Ratis cluster) mode. Used by the Phase-3 {@code ClusterStatus} RPC.
     */
    public LeaderElectionService getLeaderElectionService() {
        return leaderElectionService;
    }

    /**
     * Snapshot of cluster state. Designed for the Phase-3 {@code ClusterStatus}
     * RPC. In non-hybrid single-node mode the {@code leaderId} defaults to
     * {@code "local"}, {@code term} is the WAL local-monotonic sequence, and
     * the {@code replicationState} reads {@code "single_node"}.
     */
    public com.polyglotdb.grpc.ClusterStatusResponse clusterStatus() {
        var builder = com.polyglotdb.grpc.ClusterStatusResponse.newBuilder();
        long localSeq = wal != null ? wal.getCurrentSequence() : 0L;
        leaderElectionServiceLoop: {
            if (leaderElectionService != null) {
                String leader = leaderElectionService.currentLeaderId();
                if (leader != null) builder.setLeaderId(leader);
                else builder.setLeaderId("");
                builder.setEpoch(leaderElectionService.currentEpoch());
                builder.setReplicationState(
                    leaderElectionService.ownsLease() ? "leader" : "follower");
            } else {
                builder.setLeaderId("local");
                builder.setEpoch(localSeq);
                builder.setReplicationState("single_node");
            }
        }
        builder.setTerm(0);  // term is control-plane specific; single-node has no Raft term
        builder.setLocalAppliedSeq(localSeq);
        long meshLag = 0;
        if (replicationManager instanceof com.polyglotdb.replication.ReplicationManagerImpl rm) {
            try {
                long latestLocal = rm.getLatestLocalSeq();
                if (latestLocal > localSeq) {
                    meshLag = latestLocal - localSeq;
                }
            } catch (Exception ignored) {
                // RepMgm may be in transient state during start-up
            }
        }
        builder.setMeshLag(meshLag);
        return builder.build();
    }

    /**
     * Replay unconfirmed WAL entries to the primary engine on startup.
     *
     * <p>This brings the primary engine to the same state as the WAL,
     * compensating for any entries that were written but not yet durable
     * in the engine when the previous instance crashed.
     *
     * <p>For the secondary engine, missed entries are synced by the
     * SyncWorker when it starts processing the queue.
     *
     * @throws StorageException if any entry fails to replay
     */
    private void recover() throws StorageException {
        long checkpointSeq = wal.readCheckpoint();
        logger.info("Starting recovery from seq: {}", checkpointSeq);

        List<WALEntry> entries = wal.readFrom(checkpointSeq + 1);
        logger.info("Found {} entries to replay to primary", entries.size());

        int replayed = 0;
        for (WALEntry entry : entries) {
            try {
                if (entry.isPut()) {
                    primaryEngine.put(entry.key(), entry.value());
                } else if (entry.isDelete()) {
                    primaryEngine.delete(entry.key());
                }
                replayed++;
            } catch (Exception e) {
                logger.error("Failed to replay entry seq={} key={}",
                        entry.sequenceNumber(), entry.key(), e);
                throw new StorageException(
                        "Recovery failed at seq=" + entry.sequenceNumber(), e);
            }
        }

        if (!entries.isEmpty()) {
            primaryEngine.flush();

            long lastSeq = entries.get(entries.size() - 1).sequenceNumber();
            wal.markCheckpoint(lastSeq);
            if (primaryEngine instanceof EnginePersistenceContract epc) {
                // PRE-PR-9: persist the sidecar so future reopens see the
                // up-to-date applied floor (rather than stale). The EPC
                // contract documents setAppliedSeq as not-persisting so
                // the writer takes responsibility here -- we use
                // commitAndBumpSeq which has built-in guard against
                // regression.
                epc.commitAndBumpSeq(lastSeq);
            }
            // PR-3: refresh the cluster watermark with the freshly-durable seq.
            walWatermark.setMyAppliedSeq(lastSeq);
            logger.info("Recovery complete: replayed={} checkpoint={}",
                    replayed, lastSeq);
        } else {
            logger.info("Recovery complete: nothing to replay");
        }
    }

    /**
     * Start the background sidecar committer that off-loads the per-write
     * applied-seq persistence from the synchronous
     * {@link WriteCoordinator#commitAndEvictUpToPublic} path.
     */
    private void startEngineSidecarCommitter() {
        if (primaryEngine instanceof EnginePersistenceContract epc) {
            this.engineSidecarCommitter = new com.polyglotdb.engine.EngineSidecarCommitter(epc);
            this.engineSidecarCommitter.start();
        }
    }

    /**
     * Validate that a key is not null or empty.
     *
     * @param key the key to validate
     * @throws IllegalArgumentException if the key is null or empty
     */
    private void validateKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Key cannot be null or empty");
        }
    }

    /**
     * Close all components and flush pending writes to disk.
     *
     * <p>Close order:
     * <ol>
     *   <li>Stop the sync worker (if running)</li>
     *   <li>Wait for sync worker thread to finish</li>
     *   <li>Close secondary engine (if configured)</li>
     *   <li>Flush and close primary engine</li>
     *   <li>Close WAL</li>
     * </ol>
     *
     * <p>After close(), all operations throw StorageException.
     * Safe to call multiple times.
     */
    @Override
    public void close() {
        // Bag the write lock so any in-flight read/write completes
        // before teardown begins. Without this gate, a concurrent
        // read could observe a half-closed state.
        long stamp = gate.writeLock();
        try {
            doClose();
        } finally {
            gate.unlockWrite(stamp);
        }
    }

    private void doClose() {
        logger.info("Closing KVStore at: {}", dataDir);

        // Phase-3 audit fix: stop the data-plane peer connections FIRST
        // so no NEW outbound PUSHes are scheduled. Then stop the
        // replication manager (drains per-peer queues + scheduler).
        // Then stop the WAL truncator (it can no longer observe new
        // acks since the data plane is down, so the watermark is
        // quiescent). Then close the control plane. Then engines +
        // WAL.
        //
        // Pre-fix ordering was: truncator → peerConnManager → control
        // plane → replicationManager. The truncator's last tick
        // could observe a watermark that had been updated by a
        // replication ack arriving AFTER peerConnectionManager.stop()
        // (race), and would compute a truncate floor that lost entries
        // a peer still needed. Post-fix: peerConnections stop first,
        // so no more acks; truncator stops next, with a quiescent
        // watermark; the rest follows.
        if (peerConnectionManager != null) {
            try {
                peerConnectionManager.stop();
            } catch (Exception e) {
                logger.warn("Error stopping PeerConnectionManager", e);
            }
        }
        if (replicationManager != null) {
            try {
                replicationManager.stop();
            } catch (Exception e) {
                logger.warn("Error stopping ReplicationManager", e);
            }
        }
        // Stop the truncator AFTER the replication manager so the
        // watermark is quiescent.
        if (walTruncator != null) {
            try {
                walTruncator.close();
            } catch (Exception e) {
                logger.warn("Error closing WALTruncator", e);
            }
        }

        if (metricsServer != null) {
            metricsServer.stop();
        }

        if (syncWorker != null) {
            syncWorker.stop();
        }
        if (syncThread != null) {
            // BUG-9 FIX: interrupt the worker thread so it doesn't block for up to
            // 100ms in queue.poll(100, TimeUnit.MILLISECONDS) or hang on shutdown.
            syncThread.interrupt();
        }

        // Phase-2 (hybrid) close ordering: stop the control plane
        // AFTER the data plane so no epoch transitions race against
        // the replication manager shutdown.
        if (leaderElectionService != null) {
            try {
                leaderElectionService.close();
            } catch (Exception e) {
                logger.warn("Error closing LeaderElectionService", e);
            }
        }

        if (replicationExecutor != null) {
            // BUG-16 FIX: await termination of replication executor with a quiet shutdown
            shutdownExecutorQuietly(replicationExecutor);
        }

        if (syncThread != null) {
            try {
                syncThread.join(2000);
                if (syncThread.isAlive()) {
                    logger.warn("SyncWorker thread did not terminate within 2s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Interrupted while waiting for sync worker");
            }
        }

        if (secondaryOverflowJournal != null) {
            try {
                secondaryOverflowJournal.close();
            } catch (Exception e) {
                logger.warn("Error closing secondary overflow journal", e);
            }
        }

        if (secondaryEngine != null) {
            try {
                secondaryEngine.close();
                logger.info("Secondary engine closed");
            } catch (Exception e) {
                logger.error("Error closing secondary engine", e);
            }
        }

        if (hashEngine != null) {
            try {
                hashEngine.close();
                logger.info("Hash cache engine closed");
            } catch (Exception e) {
                logger.error("Error closing hash cache engine", e);
            }
        }

        // Stop the sidecar committer BEFORE the primary engine so its
        // final persistAppliedSeq() on close lands against a still-open
        // engine (RocksDB closed-before-persist would NPE on the seqMeta
        // parent dir, etc.).
        if (engineSidecarCommitter != null) {
            try {
                engineSidecarCommitter.close();
            } catch (Exception e) {
                logger.warn("Error closing EngineSidecarCommitter", e);
            }
        }

        try {
            if (primaryEngine.isHealthy()) {
                primaryEngine.flush();
                primaryEngine.close();
            }
        } catch (Exception e) {
            logger.error("Error closing primary engine", e);
        }

        try {
            wal.close();
        } catch (Exception e) {
            logger.error("Error closing WAL", e);
        }

        logger.info("KVStore closed at: {}", dataDir);
    }
}
