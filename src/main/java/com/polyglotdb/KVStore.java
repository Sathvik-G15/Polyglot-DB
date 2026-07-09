package com.polyglotdb;

import com.polyglotdb.coordinator.OperationRouter;
import com.polyglotdb.coordinator.ReadCoordinator;
import com.polyglotdb.coordinator.RouteDecision;
import com.polyglotdb.coordinator.SyncWorker;
import com.polyglotdb.coordinator.WorkloadTracker;
import com.polyglotdb.coordinator.WriteCoordinator;
import com.polyglotdb.coordinator.SyncCheckpoint;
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
import com.polyglotdb.network.PeerConnectionManager;
import com.polyglotdb.replication.ReplicationConfig;
import com.polyglotdb.replication.ReplicationManager;
import com.polyglotdb.replication.ReplicationManagerImpl;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALIndex;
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
     * Default capacity for the secondary engine sync queue.
     * 10,000 entries should handle bursts of ~10 seconds at 1000 writes/sec.
     * If the queue fills up, the system may lag behind but won't lose data.
     */
    private static final int DEFAULT_SECONDARY_QUEUE_CAPACITY = 10_000;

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
        this.walIndex = new WALIndex(100_000);

        this.primaryEngine = new RocksDBEngine(dataDir.resolve("rocksdb"));

        if (enableHashCache) {
            this.hashEngine = new HashEngine(dataDir.resolve("hash-engine"));
        } else {
            this.hashEngine = null;
        }

        if (enableSecondary) {
            this.secondaryEngine = new LMDBEngine(dataDir.resolve("lmdb"));
            this.secondaryQueue = new LinkedBlockingQueue<>(DEFAULT_SECONDARY_QUEUE_CAPACITY);
            this.syncWorker = new SyncWorker("lmdb-sync", secondaryQueue, secondaryEngine,
                    new SyncCheckpoint(dataDir),
                    java.util.Optional.ofNullable(hashEngine),
                    wal);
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
        this.readCoordinator = new ReadCoordinator(walIndex, primaryEngine, operationRouter, workloadTracker);

        recover();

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
        this.walIndex = new WALIndex(100_000);

        this.secondaryEngine = null;
        this.secondaryQueue = null;
        this.syncWorker = null;
        this.syncThread = null;
        this.hashEngine = null;

        java.util.concurrent.ExecutorService replExecutor =
            java.util.concurrent.Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r, "replication-" + new java.util.concurrent.atomic.AtomicInteger(1).getAndIncrement());
                return t;
            });

        this.replicationManager = new ReplicationManagerImpl(
            replConfig, wal, primaryEngine, replConfig.localNodeId(), replExecutor
        );
        this.peerConnectionManager = new PeerConnectionManager(
            replConfig, replicationManager, replConfig.localNodeId(), replExecutor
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

        this.workloadTracker = new WorkloadTracker();
        this.operationRouter = new OperationRouter(workloadTracker, null, null, primaryEngine);
        this.writeCoordinator = new WriteCoordinator(wal, walIndex, primaryEngine, secondaryQueue, replicationManager, null, operationRouter, workloadTracker);
        this.readCoordinator = new ReadCoordinator(walIndex, primaryEngine, operationRouter, workloadTracker);

        recover();

        this.metricsServer = null;

        logger.info("KVStore ready at: {} (nodeId={})", dataDir, replConfig.localNodeId());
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
            throw new StorageException("Failed to start LeaderElectionService", e);
        }

        // ----------------------------------------------------------------
        // Step 2 — Instantiate the replication subsystem.
        // ----------------------------------------------------------------
        java.util.concurrent.ExecutorService replExecutor =
            java.util.concurrent.Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r,
                    "replication-" + new java.util.concurrent.atomic.AtomicInteger(1).getAndIncrement());
                return t;
            });

        this.replicationManager = new ReplicationManagerImpl(
            replCfg, wal, primaryEngine, replCfg.localNodeId(), replExecutor
        );
        this.peerConnectionManager = new PeerConnectionManager(
            replCfg, replicationManager, replCfg.localNodeId(), replExecutor
        );

        // ----------------------------------------------------------------
        // Step 3 — START replication. The leader service is already up and
        // observable, so the very first outbound PUSH will carry the
        // current Raft term as its leaderEpoch.
        // ----------------------------------------------------------------
        try {
            this.replicationManager.start();
            this.peerConnectionManager.start();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StorageException("Interrupted while starting replication", e);
        }

        this.replicationManager.setPeerConnectionManager(this.peerConnectionManager);

        // ----------------------------------------------------------------
        // Step 4 — Common monkey-pieces.
        // ----------------------------------------------------------------
        this.workloadTracker = new WorkloadTracker();
        this.operationRouter = new OperationRouter(workloadTracker, null, null, primaryEngine);
        this.writeCoordinator = new WriteCoordinator(
            wal, walIndex, primaryEngine, secondaryQueue,
            replicationManager, null, operationRouter, workloadTracker);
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
        recover();

        this.metricsServer = null;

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
    public synchronized void put(String key, byte[] value) throws StorageException {
        validateKey(key);
        if (value == null) {
            throw new IllegalArgumentException("Value cannot be null");
        }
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
    public synchronized byte[] get(String key) throws StorageException {
        validateKey(key);
        return readCoordinator.get(key);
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
    public synchronized void delete(String key) throws StorageException {
        validateKey(key);
        if (hybridReplicationCoordinator != null) {
            try {
                hybridReplicationCoordinator.delete(key);
            } catch (com.polyglotdb.hybrid.NotLeaderException nle) {
                throw new StorageException(nle.getMessage(), nle);
            }
            return;
        }
        writeCoordinator.delete(key);
    }

    /**
     * Check whether a key exists and has not been deleted.
     *
     * @param key the key to check, must not be null or empty
     * @return {@code true} if the key exists and is not deleted
     * @throws IllegalArgumentException if key is null or empty
     * @throws StorageException        if the check fails
     */
    public synchronized boolean exists(String key) throws StorageException {
        validateKey(key);
        return readCoordinator.exists(key);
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
    public synchronized void flush() throws StorageException {
        primaryEngine.flush();
    }

    /**
     * Get the current metrics from the primary storage engine.
     *
     * @return engine metrics
     */
    public synchronized com.polyglotdb.core.EngineMetrics getMetrics() {
        return primaryEngine.getMetrics();
    }

    /**
     * Get the current workload profile for observability.
     *
     * @return workload profile snapshot
     */
    public synchronized WorkloadTracker.WorkloadProfile getWorkloadProfile() {
        return workloadTracker.getProfile();
    }

    /**
     * Explain which engine would be selected for a given key.
     *
     * @param key the key to route
     * @return the routing decision with engine type and reason
     */
    public synchronized RouteDecision getRouteDecision(String key) {
        return operationRouter.explainReadRouting(key);
    }

    public ReplicationManager getReplicationManager() {
        return replicationManager;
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
                epc.setAppliedSeq(lastSeq);
            }
            logger.info("Recovery complete: replayed={} checkpoint={}",
                    replayed, lastSeq);
        } else {
            logger.info("Recovery complete: nothing to replay");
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
    public synchronized void close() {
        logger.info("Closing KVStore at: {}", dataDir);

        if (metricsServer != null) {
            metricsServer.stop();
        }

        if (syncWorker != null) {
            syncWorker.stop();
        }

        if (peerConnectionManager != null) {
            peerConnectionManager.stop();
        }
        // Phase-2 (hybrid) close ordering: stop the control plane BEFORE the
        // data plane so any in-flight PUSHes have already landed, and no new
        // epoch transitions race against the replication manager shutdown.
        if (leaderElectionService != null) {
            try {
                leaderElectionService.close();
            } catch (Exception e) {
                logger.warn("Error closing LeaderElectionService", e);
            }
        }
        if (replicationManager != null) {
            replicationManager.stop();
        }

        if (syncThread != null) {
            try {
                syncThread.join(5000);
                if (syncThread.isAlive()) {
                    logger.warn("SyncWorker thread did not terminate within 5s");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Interrupted while waiting for sync worker");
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