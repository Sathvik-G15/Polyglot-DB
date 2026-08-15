package com.polyglotdb.replication;

import com.polyglotdb.core.StorageEngine;
import com.polyglotdb.core.StorageException;
import com.polyglotdb.network.BinaryMessage;
import com.polyglotdb.network.ConnectionState;
import com.polyglotdb.network.ErrorCode;
import com.polyglotdb.network.PeerConnectionManager;
import com.polyglotdb.engine.EnginePersistenceContract;
import com.polyglotdb.replication.exception.ReplicationException;
import com.polyglotdb.replication.log.StalePeerManager;
import com.polyglotdb.replication.log.WALWatermark;
import com.polyglotdb.replication.control.EpochGuard;
import com.polyglotdb.replication.control.BootstrapRule;
import com.polyglotdb.control.StaleLeaderEvent;
import com.polyglotdb.control.StaleLeaderObserver;
import com.polyglotdb.replication.control.NoOpBootstrap;
import com.polyglotdb.replication.control.EpochStore;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;
import com.polyglotdb.wal.WALSerializer;
import io.netty.channel.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ReplicationManagerImpl implements ReplicationManager {

    private static final Logger logger = LoggerFactory.getLogger(ReplicationManagerImpl.class);

    private final ReplicationConfig config;
    private final WAL wal;
    private final StorageEngine engine;
    private final String localNodeId;
    private final Executor replicationExecutor;

    private volatile PeerConnectionManager connectionManager;
    private final Map<String, ReplicationPeerState> peerStates = new ConcurrentHashMap<>();
    private final Map<Channel, String> channelToPeerId = new ConcurrentHashMap<>();
    private final Map<io.netty.channel.ChannelId, ConnectionState> channelStates = new ConcurrentHashMap<>();

    /**
     * Phase-4 invariant I12: snapshot transfer between peers for
     * STALE_RESYNC recovery. Default is {@link NoOpSnapshotTransfer}
     * which logs and reports {@code NOT_SUPPORTED}. When the primary
     * engine is a {@link RocksDBEngine}, this is replaced with a real
     * {@link RocksDBSnapshotTransfer} that streams a checkpoint over the
     * Netty mesh and installs it on the stale peer. Wired into
     * {@link #markPeerForStaleResync(String, long)} so the gap becomes
     * recoverable (Phase-4 I12).
     */
    private final com.polyglotdb.replication.snapshot.SnapshotTransferService snapshotTransferService;

    /**
     * Phase-2 audit Action 5: per-peer bounded queues for the push loop.
     * Keys are peer ids; values are the queues. Populated by
     * {@link #start()}; drained by {@code pushWorkerPool}.
     */
    private final java.util.concurrent.ConcurrentHashMap<String, BoundedPushQueue<Runnable>> pushQueuesByPeerId =
        new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Phase-2 audit Action 5: worker pool that drains per-peer push
     * queues. Default size = 2 (preserves existing tests' timing
     * characteristics while giving bounded parallelism).
     */
    private java.util.concurrent.ExecutorService pushWorkerPool;

    /**
     * Default queue capacity per peer. Configurable via
     * {@link ReplicationConfig#pushQueueCapacityPerPeer()} if added
     * later; for now hardcoded as a constant.
     */
    private static final int DEFAULT_PUSH_QUEUE_CAPACITY = 256;

    /**
     * Default worker pool size for the push loop.
     */
    private static final int DEFAULT_PUSH_WORKER_COUNT = 2;

    /**
     * Phase-3 audit fix: process-wide counter of push-queue drops.
     * Pre-fix, {@link #markLocalAndPush} dispatched directly to the
     * scheduler so back-pressure drops were invisible.
     */
    private final java.util.concurrent.atomic.AtomicLong totalPushDrops =
        new java.util.concurrent.atomic.AtomicLong(0L);

    private ScheduledExecutorService scheduler;

    private WALWatermark walWatermark;
    private StalePeerManager stalePeerManager;
    private final EpochGuard epochGuard = new EpochGuard();
    private BootstrapRule bootstrapRule;
    private EpochStore epochStore;

    /** Highest locally-originated sequence that has been marked for outbound push. */
    private final java.util.concurrent.atomic.AtomicLong latestLocalSeq =
        new java.util.concurrent.atomic.AtomicLong(0L);
    /** Current leaderEpoch stamped on locally-originated outbound entries. */
    private final java.util.concurrent.atomic.AtomicLong latestEpoch =
        new java.util.concurrent.atomic.AtomicLong(0L);
    /**
     * Highest leaderEpoch this node has admitted per source node.
     * Used by the receive-side fencing gate (M2 Step 4) so we can
     * reject any incoming PUSH whose epoch regresses.
     */
    private final ConcurrentHashMap<String, Long> highestSeenEpochBySource =
        new ConcurrentHashMap<>();

    /**
     * Observers of {@link StaleLeaderEvent}s suppressed-and-dropped on the
     * data plane. Observers are invoked synchronously from the receive
     * thread (the {@code replicationExecutor}); they MUST NOT block.
     */
    private final List<StaleLeaderObserver> staleLeaderObservers =
        new CopyOnWriteArrayList<>();

    /**
     * Phase-5 (QUORUM_REPLICATED) — per-seq awaiter registry. Each entry
     * maps a WAL sequence number to a {@link QuorumWaiter} that the local
     * writer is blocked on via {@link #awaitQuorum}. {@code onAck} fires
     * the waiter when {@code M} peers have ack'd the seq.
     *
     * <p>Backed by a {@link ConcurrentHashMap}; entries are removed by the
     * waiter itself after wake-up or timeout to keep the map bounded.
     */
    private final java.util.concurrent.ConcurrentHashMap<Long, QuorumWaiter> quorumWaiters =
        new java.util.concurrent.ConcurrentHashMap<>();

    @Override
    public void addStaleLeaderObserver(StaleLeaderObserver observer) {
        if (observer != null) staleLeaderObservers.add(observer);
    }

    @Override
    public void removeStaleLeaderObserver(StaleLeaderObserver observer) {
        if (observer != null) staleLeaderObservers.remove(observer);
    }

    public ReplicationManagerImpl(
            ReplicationConfig config,
            WAL wal,
            StorageEngine engine,
            String localNodeId,
            Executor replicationExecutor) {
        this(config, wal, engine, localNodeId, replicationExecutor, null);
    }

    /**
     * Architectural fix Bug-7: allow the caller to share an existing
     * {@link WALWatermark} instance so that {@link #onAck(String, long)}
     * (which calls {@code observed()}) feeds the SAME watermark that the
     * higher level (KVStore, gRPC sticky-read) queries via
     * {@link com.polyglotdb.KVStore#getWalWatermark()}. Previously
     * {@code ReplicationManagerImpl} allocated its own watermark and
     * peer ACKs went to a dead-instance, while the live KVStore
     * watermark stayed empty for the same field — Phase-6 sticky-read
     * clusterHas() never observed peer progress in multi-node
     * deployments.
     *
     * <p>When {@code sharedWatermark == null} the legacy behavior is
     * preserved (allocate internally). Production KVStore paths pass the
     * shared instance.
     */
    public ReplicationManagerImpl(
            ReplicationConfig config,
            WAL wal,
            StorageEngine engine,
            String localNodeId,
            Executor replicationExecutor,
            WALWatermark sharedWatermark) {
        this.config = config;
        this.wal = wal;
        this.engine = engine;
        this.localNodeId = localNodeId;
        this.replicationExecutor = replicationExecutor;
        this.epochStore = (config.dataDir() != null)
            ? new EpochStore(config.dataDir())
            : null;
        this.walWatermark = sharedWatermark;
        // Phase-4 I12: wire a real snapshot-transfer service when the
        // primary engine supports RocksDB checkpoints; otherwise keep the
        // NoOp fallback (logs the gap, reports NOT_SUPPORTED).
        if (engine instanceof com.polyglotdb.engine.RocksDBEngine rdb) {
            this.snapshotTransferService = new com.polyglotdb.replication.snapshot.RocksDBSnapshotTransfer(
                rdb, localNodeId, config.dataDir(),
                (peerId, appliedSeq) -> onSnapshotInstalled(peerId, appliedSeq));
        } else {
            this.snapshotTransferService =
                new com.polyglotdb.replication.snapshot.NoOpSnapshotTransfer();
        }
    }

    public void setPeerConnectionManager(PeerConnectionManager pcm) {
        this.connectionManager = pcm;
        // Phase-4 I12: give the snapshot service the outbound frame sender.
        if (snapshotTransferService
                instanceof com.polyglotdb.replication.snapshot.RocksDBSnapshotTransfer rst) {
            rst.setConnectionManager(pcm);
        }
    }

    public PeerConnectionManager getConnectionManager() {
        return connectionManager;
    }

    public void start() {
        for (String peerId : config.peers().keySet()) {
            peerStates.put(peerId, new ReplicationPeerState(peerId));
            pushQueuesByPeerId.put(peerId, new BoundedPushQueue<>(peerId, DEFAULT_PUSH_QUEUE_CAPACITY));
        }

        // Phase-2 audit Action 5: bounded worker pool that drains
        // per-peer push queues. Two threads by default — enough to
        // unstick a single slow peer while preserving test timing.
        int workerCount = Math.max(1, Math.min(DEFAULT_PUSH_WORKER_COUNT, Math.max(1, peerStates.size())));
        String poolName = "replication-push-worker";
        this.pushWorkerPool = java.util.concurrent.Executors.newFixedThreadPool(
                workerCount,
                r -> {
                    Thread t = new Thread(r, poolName);
                    t.setDaemon(true);
                    return t;
                });
        for (int i = 0; i < workerCount; i++) {
            final int workerIdx = i;
            this.pushWorkerPool.submit(() -> pushWorkerLoop(workerIdx));
        }

        this.scheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(
                r -> new Thread(r, "replication-scheduler"));

        stalePeerManager = new StalePeerManager((peerId, floorSeq) -> markPeerForStaleResync(peerId, floorSeq));

        if (epochStore != null) {
            bootstrapRule = new NoOpBootstrap(
                    () -> engine.getMetrics().readCount()
                           + engine.getMetrics().writeCount()
                           + engine.getMetrics().deleteCount(),
                    epochStore);
        }

        walWatermark = (walWatermark != null) ? walWatermark : new WALWatermark();
        if (engine instanceof EnginePersistenceContract epc) {
            walWatermark.setMyAppliedSeq(epc.appliedSeq());
        }

        // Architectural fix Bug-7: register every configured peer AND
        // the local node id on the watermark so clusterHas() correctly
        // honours cluster-convergence. Previously neither
        // addConfiguredPeer() nor setThisNodeId() was called in
        // production, leaving configuredPeers empty and clusterHas()
        // returning true as soon as the local node had the data — the
        // Phase-6 sticky-read guarantee was non-functional.
        for (String peerId : config.peers().keySet()) {
            walWatermark.addConfiguredPeer(peerId);
        }
        walWatermark.setThisNodeId(localNodeId);

        if (epochStore != null) {
            try {
                epochStore.load();
            } catch (Exception e) {
                logger.warn("EpochStore load failed (continuing anyway): {}", e.getMessage());
            }
            // Architectural fix Bug-6: seed the per-source fence map from
            // the persisted global lastSeenEpoch. Without this seed, a
            // freshly restarted node treats its local high-water mark as
            // 0L and will wrongly accept stale pushes from any peer,
            // defeating the Raft fence.
            //
            // EpochStore tracks one global lastSeenEpoch (worst-case
            // maximum across all sources that have ever bumped through
            // this node). Seed every known peer (excluding localNodeId)
            // to that value so the fence is at-least-as-conservative as
            // the previous session's worst-case. May over-reject a few
            // early-restart pushes from sources whose true per-source
            // lastSeen is below the global — those self-correct on the
            // next accept+persist round-trip.
            long persistedEpoch;
            try {
                persistedEpoch = epochStore.cachedLastSeenEpoch();
            } catch (Exception e) {
                persistedEpoch = 0L;
            }
            if (persistedEpoch > 0L) {
                for (String peerId : config.peers().keySet()) {
                    if (peerId.equals(localNodeId)) {
                        continue;
                    }
                    highestSeenEpochBySource.put(peerId, persistedEpoch);
                }
                logger.info("FENCE_SEED restored highestSeenEpochBySource={} for {} peers from EpochStore",
                        persistedEpoch, config.peers().size());
            }
        }

        // FIX: enforce a minimum interval of 50 ms to prevent busy-looping
        // when sendIntervalMs is configured as 0.
        long intervalMs = Math.max(config.sendIntervalMs(), 50L);

        // Phase-2 audit fix (P2-Bug3): scheduleAtFixedRate can throw
        // RejectedExecutionException if the executor is already shut down,
        // or any RuntimeException from the periodic task itself (via the
        // task's get() at submit time, before scheduling). Pre-fix a
        // throw here leaked the executor: the scheduler would be assigned
        // to {@code this.scheduler} and yet the schedule call would
        // leave the executor in a non-running state. Wrap the schedule in
        // try/catch and shut down on failure so the caller can retry.
        //
        // Phase-2 audit Action 5: the feeder does NOT call pushLoop
        // synchronously. It offers the push-loop body as a Runnable to
        // the per-peer bounded queue; the worker pool (pushWorkerPool)
        // drains the queues concurrently. A slow peer therefore cannot
        // stall other peers (was: single-thread scheduler serialized
        // everything). On queue overflow the offer is a no-op + rate-
        // limited WARN, never a block.
        try {
            scheduler.scheduleAtFixedRate(() -> {
                for (ReplicationPeerState state : peerStates.values()) {
                    if (state.state() == ReplicationState.FAILED ||
                        state.state() == ReplicationState.PULL_REPAIR) {
                        continue;
                    }
                    BoundedPushQueue<Runnable> q =
                        pushQueuesByPeerId.get(state.peerId());
                    if (q == null) continue;
                    q.offer(() -> pushLoop(state));
                }
            }, 0, intervalMs, TimeUnit.MILLISECONDS);
        } catch (RuntimeException scheduleErr) {
            ScheduledExecutorService leaked = this.scheduler;
            this.scheduler = null;
            if (leaked != null) {
                leaked.shutdownNow();
            }
            throw scheduleErr;
        }

        logger.info("ReplicationManager started for {} peers, intervalMs={}, pushWorkers={}",
                peerStates.size(), intervalMs, workerCount);
    }

    /**
     * Phase-2 audit Action 5: worker loop. Each worker drains any
     * non-empty per-peer queue. Round-robin by insertion order of
     * {@link #pushQueuesByPeerId}. Exits when the worker pool is
     * shut down (drained queues will be empty).
     */
    private void pushWorkerLoop(int workerIdx) {
        Thread.currentThread().setName("replication-push-worker-" + workerIdx);
        int idx = 0;
        while (!Thread.currentThread().isInterrupted()) {
            // BUG-10 FIX: re-read pushQueuesByPeerId.values() each iteration so
            // dynamically added peers are serviced by worker loops.
            java.util.List<BoundedPushQueue<Runnable>> queues =
                new java.util.ArrayList<>(pushQueuesByPeerId.values());
            boolean didWork = false;
            for (int i = 0; i < queues.size(); i++) {
                BoundedPushQueue<Runnable> q = queues.get((idx + i) % queues.size());
                Runnable task;
                while ((task = q.poll()) != null) {
                    try {
                        task.run();
                    } catch (Throwable t) {
                        logger.warn("Push worker caught throwable: {}", t.getMessage(), t);
                    }
                    didWork = true;
                }
            }
            idx = (idx + 1) % Math.max(1, queues.size());
            if (!didWork) {
                // Block briefly on any queue to avoid CPU spin when
                // idle. 5 ms is a small fraction of the scheduler tick
                // (≥ 50 ms) so the latency cost is negligible.
                if (queues.isEmpty()) {
                    try {
                        Thread.sleep(5);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    continue;
                }
                Runnable polled;
                try {
                    polled = queues.get(0).poll(5);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (polled != null) {
                    try {
                        polled.run();
                    } catch (Throwable t) {
                        logger.warn("Push worker caught throwable: {}", t.getMessage(), t);
                    }
                }
            }
        }
    }

    /**
     * Test-only accessor: total number of push-loop tasks dropped due
     * to per-peer queue overflow since start(). Includes the per-queue
     * drops PLUS the process-wide counter maintained by
     * {@link #markLocalAndPush}.
     */
    public long totalPushDropsForTest() {
        long total = totalPushDrops.get();
        for (BoundedPushQueue<?> q : pushQueuesByPeerId.values()) {
            total += q.dropped();
        }
        return total;
    }

    public void stop() {
        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        // Phase-3 audit fix: drain pending push-queue runnables BEFORE
        // shutting down the worker pool, otherwise any in-flight
        // markLocalAndPush offers (and the last periodic feeder tick)
        // are silently discarded on shutdownNow(). The drained
        // runnables are executed inline — pushLoop is idempotent for
        // the same stamped entry.
        for (BoundedPushQueue<Runnable> q : pushQueuesByPeerId.values()) {
            Runnable r;
            while ((r = q.poll()) != null) {
                try {
                    r.run();
                } catch (RuntimeException e) {
                    logger.warn("Drained push task threw on shutdown: {}", e.toString());
                }
            }
        }
        pushQueuesByPeerId.clear();
        // Phase-2 audit Action 5: also shut down the push worker pool
        // so the daemon threads don't prevent JVM exit on close.
        if (pushWorkerPool != null) {
            pushWorkerPool.shutdown();
            try {
                if (!pushWorkerPool.awaitTermination(2, TimeUnit.SECONDS)) {
                    pushWorkerPool.shutdownNow();
                }
            } catch (InterruptedException e) {
                pushWorkerPool.shutdownNow();
                Thread.currentThread().interrupt();
            }
            pushWorkerPool = null;
        }
        logger.info("ReplicationManager stopped");
    }

    @Override
    public void markPeerFailed(String peerId) {
        ReplicationPeerState state = peerStates.get(peerId);
        if (state != null) {
            state.recordFailure();
            state.transitionTo(ReplicationState.FAILED);
            logger.error("Peer {} marked FAILED due to replication failure", peerId);
        } else {
            logger.warn("markPeerFailed called for unknown peer: {}", peerId);
        }
    }

    @Override
    public ConnectionState getOrCreateState(Channel channel) {
        return channelStates.computeIfAbsent(channel.id(), id -> new ConnectionState());
    }

    @Override
    public void onPeerConnected(String peerId) {
        ReplicationPeerState state = peerStates.computeIfAbsent(peerId, ReplicationPeerState::new);

        // If the peer was previously flagged for pull-repair, kick a
        // PULL_REQUEST immediately so it gets the missing entries before
        // we resume the regular push pipeline.
        ReplicationState prior = state.state();
        state.transitionTo(ReplicationState.SYNCING);
        logger.info("Peer {} transitioned to SYNCING (prior state={})", peerId, prior);

        if (prior == ReplicationState.PULL_REPAIR && connectionManager != null) {
            triggerPullRequest(peerId);
        }
    }

    @Override
    public void onChannelInactive(Channel channel) {
        channelStates.remove(channel.id());
        String peerId = channelToPeerId.remove(channel);
        if (peerId != null) {
            ReplicationPeerState state = peerStates.get(peerId);
            if (state != null && state.state() != ReplicationState.PULL_REPAIR) {
                // Honor PULL_REPAIR as a sticky recovery directive — the
                // reconnect handler issues a fresh pull request.
                state.transitionTo(ReplicationState.FAILED);
            }
        }
    }

    /**
     * Issue a PULL_REQUEST to the named peer for any WAL entries the peer
     * might be missing. The fromSeq is computed as (last_acked + 1).
     */
    private void triggerPullRequest(String peerId) {
        ReplicationPeerState state = peerStates.get(peerId);
        if (state == null) return;
        long fromSeq = state.lastAcked() + 1;
        if (fromSeq < 0) fromSeq = 0;
        try {
            byte[] frame = BinaryMessage.encodePullRequest(localNodeId, 0L, fromSeq, config.batchSize());
            connectionManager.sendToPeer(peerId, frame);
            logger.info("Issued PULL_REQUEST to {} fromSeq={} limit={}",
                    peerId, fromSeq, config.batchSize());
        } catch (Exception e) {
            logger.warn("Failed to send pull request to {}: {}", peerId, e.getMessage());
        }
    }

    @Override
    public void onPushReceived(String sourceNodeId, byte[] walBatch) {
        List<WALEntry> entries = WALSerializer.deserializePayload(walBatch);
        if (entries.isEmpty()) {
            logger.warn("onPushReceived from {} with empty batch, ignoring", sourceNodeId);
            return;
        }

        logger.info("RECEIVED PUSH from {} entries={}", sourceNodeId, entries.size());

        long batchFirstSeq = entries.get(0).sequenceNumber();
        long walLastSeq    = wal.getCurrentSequence(sourceNodeId);
        long expectedSeq   = walLastSeq + 1;

        // --- Duplicate detection: trim already-applied prefix ---------------
        if (batchFirstSeq < expectedSeq) {
            long overlap = expectedSeq - batchFirstSeq;
            // BUG-15 FIX: guard against overlap > Integer.MAX_VALUE which would overflow
            // when cast to int.
            if (overlap >= entries.size() || overlap > Integer.MAX_VALUE) {
                // Entire batch already applied — re-ACK will be sent by caller.
                logger.info("DUPLICATE_PUSH from {} batchFirst={} walLast={} — skipped",
                        sourceNodeId, batchFirstSeq, walLastSeq);
                return;
            }
            entries = entries.subList((int) overlap, entries.size());
            logger.info("PARTIAL_OVERLAP from {} trimmed {} entries, resuming seq={}",
                    sourceNodeId, overlap, entries.get(0).sequenceNumber());
        }

        // --- Gap detection --------------------------------------------------
        long trimmedFirst = entries.get(0).sequenceNumber();
        if (trimmedFirst != expectedSeq) {
            logger.error("GAP_DETECTED from {} expected={} got={}, requesting repair",
                    sourceNodeId, expectedSeq, trimmedFirst);
            recordGap(sourceNodeId, expectedSeq);
            // PRE-PR-6 FIX: throw the typed GapDetectedException instead of
            // the generic ReplicationException so callers can distinguish
            // a hole from a push-channel corruption. GapDetectedException
            // extends ReplicationException so existing catch sites do not
            // need updating.
            throw new com.polyglotdb.replication.exception.GapDetectedException(
                    expectedSeq, trimmedFirst);
        }

        // --- Append to WAL (WAL.appendBatch also handles overlap safely) ----
        // PR-8: stamped origin = REPLICATED so subscribers (in particular
        // the gRPC Subscribe handler) can filter out replicated entries
        // and only stream locally-originated writes.
        wal.appendBatch(entries,
                com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.REPLICATED);

        // ---- Dangerous window: SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP ---
        // After wal.appendBatch returned, the WAL is durable. Before
        // applyBatchAndBumpSeq, the engine state has NOT caught up — a
        // crash here would mean the WAL has entries the engine doesn't.
        // On restart, recover() replays the WAL to bring the engine to
        // the same state, so the invariant holds even when this window
        // is exercised.
        com.polyglotdb.testutil.FaultHook.before(
            com.polyglotdb.testutil.FaultHook.Window.SNAPSHOT_TRANSFER_BEFORE_APPLIED_SEQ_BUMP);

        // --- Apply to storage engine ----------------------------------------
        // Engine failure is treated as a divergence: the peer is moved to
        // PULL_REPAIR so the next reconnect (or push retry) re-pulls from
        // scratch. Without this, a partial engine apply would leave the WAL
        // and the engine in different states until restart — a silent
        // correctness violation. Replay-from-beginning is cheap because
        // applyBatch is idempotent for the engine types we use.
        long highestSeq;
        try {
            engine.applyBatchAndBumpSeq(entries);
            highestSeq = entries.get(entries.size() - 1).sequenceNumber();
            // Update cluster watermark so the truncator knows we are
            // durably caught up to this seq. Cheap and idempotent.
            onLocalApplied(highestSeq);
        } catch (StorageException e) {
            logger.error("Engine apply failed for push batch from {}", sourceNodeId, e);
            markPeerForPullRepair(sourceNodeId, expectedSeq);
            throw new ReplicationException(
                    "Engine apply failed for push from " + sourceNodeId, e);
        }

        logger.info("PUSH_APPLIED from {} highestSeq={}", sourceNodeId, highestSeq);
    }

    @Override
    public void onPullRequest(String sourceNodeId, long fromSeq, int limit) {
        // Serve the pull by reading our local WAL and sending a PULL_RESPONSE.
        // Both sides must be careful: the local WAL is the source of truth
        // for what we have locally applied; the peer can then merge into
        // its WAL via WAL.appendBatch (idempotent on overlap).
        logger.debug("Pull request from {} fromSeq={} limit={}", sourceNodeId, fromSeq, limit);

        // Pull from our own local sourceNodeId space only when the requester
        // asks for what we authored. Most replication sources have a 1:1
        // mapping between peer and sourceNodeId, so we serve from local
        // space and let the requester remap via its WAL on receipt.
        // limit < 1 is treated as "give me everything".
        int effectiveLimit = limit > 0 ? limit : config.batchSize();
        if (effectiveLimit > config.batchSize()) {
            effectiveLimit = config.batchSize();
        }
        List<WALEntry> entries = wal.readRange(localNodeId, fromSeq, effectiveLimit);
        long floor = wal.minAvailableSeq();
        if (fromSeq < floor) {
            byte[] frame = BinaryMessage.encodeStalePeerNotice(localNodeId, floor);
            if (connectionManager != null) {
                connectionManager.sendToPeer(sourceNodeId, frame);
                logger.info("STALE_PEER_NOTICE to {} fromSeq={} floor={}", sourceNodeId, fromSeq, floor);
            }
            return;
        }
        if (entries.isEmpty()) {
            logger.debug("No entries to send for pull from {} fromSeq={}", sourceNodeId, fromSeq);
            return;
        }
        try {
            byte[] payload = WALSerializer.serializePayloadOnly(entries);
            byte[] frame = BinaryMessage.encodePullResponse(localNodeId, 0L, payload);
            if (connectionManager != null) {
                connectionManager.sendToPeer(sourceNodeId, frame);
                logger.info("Pull response to {} fromSeq={} entries={}",
                        sourceNodeId, fromSeq, entries.size());
            }
        } catch (Exception e) {
            logger.warn("Failed to send pull response to {}: {}", sourceNodeId, e.getMessage());
        }
    }

    @Override
    public void onPullResponse(String sourceNodeId, byte[] walBatch) {
        List<WALEntry> entries = WALSerializer.deserializePayload(walBatch);
        if (entries.isEmpty()) {
            logger.warn("Empty pull response from {}", sourceNodeId);
            return;
        }
        // PR-8: tag the bus publication origin so subscribers can filter.
        wal.appendBatch(entries,
                com.polyglotdb.coordinator.subscribe.WALAppendBus.Origin.REPLICATED);

        // Engine failure during a pull-repair branch transitions the peer
        // back to PULL_REPAIR. The reconnect path retries; idempotency of
        // applyBatch guarantees no harm if entries had already landed
        // partially.
        try {
            engine.applyBatchAndBumpSeq(entries);
            long highestSeq = entries.get(entries.size() - 1).sequenceNumber();
            onLocalApplied(highestSeq);
        } catch (StorageException e) {
            logger.error("Engine apply failed for pull response from {}", sourceNodeId, e);
            markPeerForPullRepair(sourceNodeId, entries.get(0).sequenceNumber());
            throw new ReplicationException(
                    "Engine apply failed for pull response from " + sourceNodeId, e);
        }

        logger.info("Applied pull response batch of {} entries from {}", entries.size(), sourceNodeId);

        // After a successful pull-repair the peer is no longer divergent.
        // Mark it SYNCING (still not STEADY until the regular push pipeline
        // catches up via ack handshake). This is fine: until the peer ACKs
        // us back, we accept that local is ahead.
        ReplicationPeerState st = peerStates.get(sourceNodeId);
        if (st != null && st.state() == ReplicationState.PULL_REPAIR) {
            st.transitionTo(ReplicationState.SYNCING);
            logger.info("Peer {} cleared PULL_REPAIR via successful pull", sourceNodeId);
        }
    }

    /**
     * Transition a peer into PULL_REPAIR and record its expected sequence.
     * Subsequent reconnect handlers will use this to issue a PULL_REQUEST.
     */
    private void markPeerForPullRepair(String peerId, long expectedSeq) {
        ReplicationPeerState state = peerStates.computeIfAbsent(peerId, ReplicationPeerState::new);
        if (state.state() == ReplicationState.STALE_RESYNC) {
            // Already diagnosed as stale beyond the peer's floor; do not regress to PULL_REPAIR
            return;
        }
        state.recordFailure();
        state.transitionTo(ReplicationState.PULL_REPAIR);
        // Remember where we expected the peer to be so the next pull request
        // starts from the right number.
        state.updateLastAcked(expectedSeq - 1);
        logger.warn("Peer {} transitioned to PULL_REPAIR at expectedSeq={}",
                peerId, expectedSeq);
    }

    private void markPeerForStaleResync(String peerId, long floorSeq) {
        ReplicationPeerState state = peerStates.computeIfAbsent(peerId, ReplicationPeerState::new);
        state.recordFailure();
        state.transitionTo(ReplicationState.STALE_RESYNC);
        // Architectural fix Bug-8: do NOT advance lastAcked to floorSeq.
        //
        // The previous behavior jumped lastAcked across the truncated gap
        // [oldLastAcked+1, floorSeq-1] and issued a normal PULL_REQUEST
        // starting at floorSeq+1. The truncated entries are unrecoverable
        // via PULL — the peer's WAL no longer has them — so the gap is
        // silently dropped, leaving the local storage engine permanently
        // diverged.
        //
        // Without a snapshot-transfer wire protocol (Phase-4 I12 work,
        // not yet implemented), the gap cannot be recovered. The honest
        // behavior is to:
        //   1. Keep STALE_RESYNC state.
        //   2. NOT advance lastAcked — the next PULL (if issued for any
        //      reason) will surface the gap via GapDetectedException,
        //      which is observable.
        //   3. Emit an explicit ERROR log so operators see the divergence
        //      instead of silent loss.
        //   4. Subsequent PUSH batches from the peer (seq > floorSeq) are
        //      still accepted via the standard onPushReceived path, so
        //      eventual consistency resumes for newer writes past the gap.
        long oldLastAcked = state.lastAcked();
        // Phase-2 audit Action 8 (Phase-4 I12 stub): route the gap
        // through SnapshotTransferService so future Phase-4 work has a
        // single extension point. The default NoOpSnapshotTransfer logs
        // a rate-limited WARN and reports NOT_SUPPORTED. The pre-fix
        // inline ERROR log is retained in spirit (severity + message
        // shape) — moved out of ReplicationManagerImpl to keep the
        // gap-handling code in one place.
        com.polyglotdb.replication.snapshot.SnapshotTransferService.Outcome outcome =
            snapshotTransferService.requestSnapshotTransfer(peerId, oldLastAcked, floorSeq);
        if (outcome == com.polyglotdb.replication.snapshot.SnapshotTransferService.Outcome.FAILED) {
            logger.error("STALE_RESYNC peer {} — snapshot transfer failed", peerId);
        }
    }

    /**
     * Phase-4 I12: called by {@link RocksDBSnapshotTransfer} after a
     * snapshot checkpoint has been installed into the local engine. The
     * peer is now caught up to {@code appliedSeq} — advance the WAL
     * high-watermark for that source and transition the peer from
     * {@code STALE_RESYNC} back to {@code SYNCED}, resuming the normal
     * push loop.
     */
    private void onSnapshotInstalled(String peerId, long appliedSeq) {
        logger.info("SNAPSHOT_INSTALLED peer={} appliedSeq={}", peerId, appliedSeq);
        if (wal != null) {
            wal.advanceLastSeen(peerId, appliedSeq);
        }
        ReplicationPeerState state = peerStates.get(peerId);
        if (state != null) {
            synchronized (state) {
                state.updateLastAcked(appliedSeq);
                state.resetFailures();
                state.transitionTo(ReplicationState.SYNCED);
            }
        }
        // The local engine now contains everything up to appliedSeq — feed
        // the watermark so the truncator's floor and the quorum waiters
        // observe the progress.
        onLocalApplied(appliedSeq);
        if (walWatermark != null) {
            walWatermark.observed(peerId, appliedSeq);
        }
        fireQuorumWaiters(appliedSeq, peerId);
        logger.info("STALE_RESYNC peer {} recovered via snapshot (SYNCED)", peerId);
    }

    @Override
    public void onSnapshotRequest(String sourceNodeId, long floorSeq) {
        if (snapshotTransferService
                instanceof com.polyglotdb.replication.snapshot.RocksDBSnapshotTransfer rst) {
            rst.onSnapshotRequest(sourceNodeId, floorSeq);
        }
    }

    @Override
    public void onSnapshotChunk(String sourceNodeId, int transferId, String fileName,
                                int chunkIndex, int totalChunks, byte[] payload) {
        if (snapshotTransferService
                instanceof com.polyglotdb.replication.snapshot.RocksDBSnapshotTransfer rst) {
            rst.onSnapshotChunk(sourceNodeId, transferId, fileName,
                    chunkIndex, totalChunks, payload);
        }
    }

    @Override
    public void onSnapshotDone(String sourceNodeId, int transferId, int totalFiles, long appliedSeq) {
        if (snapshotTransferService
                instanceof com.polyglotdb.replication.snapshot.RocksDBSnapshotTransfer rst) {
            rst.onSnapshotDone(sourceNodeId, transferId, totalFiles, appliedSeq);
        }
    }

    @Override
    public void onStalePeerNotice(String sourceNodeId, long floorSeq) {
        if (stalePeerManager != null) {
            stalePeerManager.onStalePeerNotice(sourceNodeId, floorSeq);
        }
    }

    @Override
    public void onAck(String peerId, long highestSeq) {
        logger.info("ACK_RECEIVED on {} from {} highestSeq={}",
                localNodeId, peerId, highestSeq);

        ReplicationPeerState state = peerStates.get(peerId);
        if (state == null) {
            logger.warn("onAck for unknown peer: {}", peerId);
            return;
        }

        // FIX: only advance lastAcked — never go backwards.
        // This guards against out-of-order or duplicate ACKs.
        if (highestSeq <= state.lastAcked()) {
            logger.debug("STALE_ACK from {} highestSeq={} lastAcked={} — ignored",
                peerId, highestSeq, state.lastAcked());
            return;
        }

        // PRE-PR-6 FIX: capture localSeq once so we transition STEADY/SYNCING
        // based on a coherent snapshot rather than racing an appender that
        // may concurrently have increased the local sequence. The
        // synchronization is over the {@link ReplicationPeerState} monitor
        // because the appender path updates sequences via WAL.instance-
        // locks and never touches per-peer state directly, so a peer-
        // lock here is sufficient.
        long localSeq;
        synchronized (state) {
            state.updateLastAcked(highestSeq);
            state.recordSuccess();
            localSeq = (wal != null) ? wal.getCurrentSequence(localNodeId) : 0L;
            if (highestSeq >= localSeq) {
                state.transitionTo(ReplicationState.STEADY);
                logger.info("Peer {} is STEADY (acked {} >= local {})", peerId, highestSeq, localSeq);
            } else {
                state.transitionTo(ReplicationState.SYNCING);
                logger.debug("Peer {} is SYNCING (acked {} < local {})", peerId, highestSeq, localSeq);
            }
        }

        // Push the peer's confirmed-acked seq into the cluster watermark so
        // the truncator can compute a correct floor. We defer the read so
        // the call site is restart-safe: even if the watermark is null at
        // start-up time (constructor ordering) we never NPE.
        if (walWatermark != null) {
            walWatermark.observed(peerId, highestSeq);
        }

        // Phase-5 (QUORUM_REPLICATED): wake any local writers blocked in
        // awaitQuorum(seq) whose seq is covered by this peer ACK.
        fireQuorumWaiters(highestSeq, peerId);
    }

    /**
     * Notifies the watermark that the local node has durably applied up to
     * {@code seq}. Idempotent (lower seq ignored).
     *
     * <p>Called from the apply-side of {@code ReplicationManagerImpl} (push
     * receipt / pull repair) so the truncator can compute the floor.
     * {@code walWatermark} is allocated lazily under {@link #walWatermark}
     * because {@link #start()} runs after the constructor.
     */
    public void onLocalApplied(long seq) {
        if (walWatermark != null && seq > walWatermark.getMyAppliedSeq()) {
            walWatermark.setMyAppliedSeq(seq);
        }
    }

    @Override
    public void onError(ErrorCode code, String message) {
        logger.warn("Replication error: {} - {}", code, message);
    }

    @Override
    public void onBackpressure(String peerId) {
        ReplicationPeerState state = peerStates.get(peerId);
        if (state != null) {
            state.transitionTo(ReplicationState.LAGGING);
            logger.debug("Peer {} transitioned to LAGGING", peerId);
        }
    }

    // FIX: expose WAL's current sequence for a given source so the channel
    // handler can ACK the correct (possibly higher) sequence on duplicate push.
    @Override
    public long getCurrentSequenceForPeer(String sourceNodeId) {
        return wal.getCurrentSequence(sourceNodeId);
    }

    private void pushLoop(ReplicationPeerState state) {
        pushLoop(state, latestEpoch.get());
    }

    private void pushLoop(ReplicationPeerState state, long leaderEpoch) {
        // FIX: read the primary's own sequence under localNodeId.
        // Previously this returned 0 whenever the WAL was created with the
        // default constructor (nodeId="local") instead of the real localNodeId.
        long currentLocalSeq = wal.getCurrentSequence(localNodeId);

        logger.info("PUSH_LOOP peer={} state={} lastAcked={} localSeq={} epoch={}",
                state.peerId(), state.state(), state.lastAcked(), currentLocalSeq, leaderEpoch);

        if (state.state() == ReplicationState.PULL_REPAIR ||
            state.state() == ReplicationState.FAILED ||
            state.state() == ReplicationState.STALE_RESYNC) {
            return;
        }

        long fromSeq = state.lastAcked() + 1;

        if (fromSeq > currentLocalSeq) {
            logger.info("NO_PUSH peer={} fromSeq={} > localSeq={} — already STEADY",
                    state.peerId(), fromSeq, currentLocalSeq);
            state.transitionTo(ReplicationState.STEADY);
            return;
        }

        List<WALEntry> batch = wal.readRange(localNodeId, fromSeq, config.batchSize());

        logger.info("READ_RANGE peer={} sourceId={} fromSeq={} returned={} entries",
                state.peerId(), localNodeId, fromSeq, batch.size());

        if (batch.isEmpty()) {
            logger.info("EMPTY_BATCH peer={} fromSeq={} localSeq={}",
                    state.peerId(), fromSeq, currentLocalSeq);
            return;
        }

        try {
            byte[] walBatch = WALSerializer.serializePayloadOnly(batch);
            byte[] frame    = BinaryMessage.encodePush(localNodeId, leaderEpoch, walBatch);

            if (connectionManager != null) {
                logger.info("SENDING_PUSH peer={} entries={} seqRange=[{}-{}]",
                        state.peerId(),
                        batch.size(),
                        batch.get(0).sequenceNumber(),
                        batch.get(batch.size() - 1).sequenceNumber());

                connectionManager.sendToPeer(state.peerId(), frame);

                state.updateLastSent(batch.get(batch.size() - 1).sequenceNumber());
                state.updatePushTime();
                state.recordSuccess();
            } else {
                logger.warn("NO_CONNECTION_MANAGER for peer={}", state.peerId());
            }

        } catch (Exception e) {
            logger.warn("Push to peer {} failed: {}", state.peerId(), e.getMessage());
            state.recordFailure();
            if (state.consecutiveFailures() >= config.circuitBreakerThreshold()) {
                state.transitionTo(ReplicationState.FAILED);
            }
        }
    }

    @Override
    public boolean isBackpressureNeeded() {
        for (Map.Entry<String, ReplicationPeerState> entry : peerStates.entrySet()) {
            ReplicationPeerState state = entry.getValue();
            if (state.state() == ReplicationState.FAILED) continue;

            long lag = getPeerLag(entry.getKey());
            if (lag > config.maxReplicationLag()) {
                if (state.state() != ReplicationState.LAGGING) {
                    state.transitionTo(ReplicationState.LAGGING);
                    logger.debug("Peer {} lag {} exceeds threshold {}, transitioned to LAGGING",
                            entry.getKey(), lag, config.maxReplicationLag());
                }
                return true;
            }
        }
        return false;
    }

    @Override
    public long getPeerLag(String peerId) {
        ReplicationPeerState state = peerStates.get(peerId);
        if (state == null) return Long.MAX_VALUE;
        return wal.getCurrentSequence(localNodeId) - state.lastAcked();
    }

    public ReplicationPeerState getPeerState(String peerId) {
        return peerStates.get(peerId);
    }

    public void bindChannelToPeer(Channel channel, String peerId) {
        channelToPeerId.put(channel, peerId);
    }

    public void recordGap(String peerId, long expectedSeq) {
        ReplicationPeerState state = peerStates.get(peerId);
        if (state != null) {
            state.transitionTo(ReplicationState.PULL_REPAIR);
            logger.info("Peer {} detected gap at {}, transitioning to PULL_REPAIR",
                    peerId, expectedSeq);
        }
    }

    public Map<String, ReplicationPeerState> allPeerStates() {
        return peerStates;
    }

    @Override
    public int configuredPeerCount() {
        return peerStates.size();
    }

    /**
     * Phase-2 (hybrid) entry-point called by {@code HybridReplicationCoordinator}
     * after a local WAL append. Updates the local watermark and schedules an
     * immediate outbound push to all peers, carrying the stamped leaderEpoch
     * on the wire.
     *
     * <p>For Phase-1 (legacy mesh) this method is also called, but the
     * entry's {@code leaderEpoch} is 0 (legacy code path), and PUSHes are
     * already driven by the timer-based loop; this method provides an
     * extra hook so legacy callers do not break.
     *
     * <p>Thread-safety: idempotent w.r.t. sequence numbers — callers may
     * invoke twice for the same entry safely.
     */
    @Override
    public void markLocalAndPush(WALEntry entry) {
        if (entry == null) return;

        // Update local watermark monotonically
        long prev = latestLocalSeq.get();
        if (entry.sequenceNumber() > prev) {
            latestLocalSeq.set(entry.sequenceNumber());
        }

        // Only locally-originated entries trigger outbound PUSH.
        // Replicated entries already arrived via the channel handler and
        // were processed by onPushReceived() — they do not get re-pushed.
        if (entry.sourceNodeId() == null || !entry.sourceNodeId().equals(localNodeId)) {
            logger.debug("markLocalAndPush skipped (non-local source): sourceNodeId={}",
                entry.sourceNodeId());
            return;
        }

        // Record the latest stamped epoch for the timer-driven push loop.
        // We do this AFTER the source check so latestEpoch always reflects
        // what the local node is sending, not what peers send to us.
        long stamped = entry.leaderEpoch();
        if (stamped > latestEpoch.get()) {
            latestEpoch.set(stamped);
        }

        logger.info("markLocalAndPush: seq={} key={} epoch={} sourceNodeId={}",
            entry.sequenceNumber(), entry.key(), stamped, entry.sourceNodeId());

        if (scheduler == null) {
            // Manager not started yet — let the timer loop handle it on next tick
            return;
        }

        // Phase-3 audit fix: route the one-shot push through the same
        // per-peer BoundedPushQueue used by the timer-driven loop so the
        // back-pressure (Action 5) actually applies to the primary
        // synchronous trigger. Pre-fix, this path invoked pushLoop on the
        // scheduler thread directly, defeating back-pressure: if pushLoop
        // blocked (slow socket) the scheduler thread was stuck and no
        // periodic feeder could enqueue new work.
        for (ReplicationPeerState state : peerStates.values()) {
            if (state.state() != ReplicationState.FAILED &&
                state.state() != ReplicationState.PULL_REPAIR) {
                BoundedPushQueue<Runnable> q = pushQueuesByPeerId.get(state.peerId());
                if (q == null) {
                    // No queue yet — fall back to scheduler (no back-pressure).
                    scheduler.execute(() -> pushLoop(state, stamped));
                    continue;
                }
                Runnable task = () -> pushLoop(state, stamped);
                if (!q.offer(task)) {
                    totalPushDrops.incrementAndGet();
                    if (logger.isDebugEnabled()) {
                        logger.debug("markLocalAndPush: queue full for peer {}", state.peerId());
                    }
                }
            }
        }
    }

    /**
     * Returns the highest locally-originated sequence that has been
     * marked for outbound push since this ReplicationManager was started.
     */
    public long getLatestLocalSeq() {
        return latestLocalSeq.get();
    }

    /**
     * Returns the latest stamped leaderEpoch observed on a locally-originated
     * entry via {@link #markLocalAndPush(WALEntry)}.
     */
    public long getLatestEpoch() {
        return latestEpoch.get();
    }

    /**
     * Returns the highest-seen leaderEpoch ever admitted from {@code sourceNodeId},
     * or 0L if no entry from that source has been admitted yet.
     */
    public long getHighestSeenEpochForSource(String sourceNodeId) {
        return highestSeenEpochBySource.getOrDefault(sourceNodeId, 0L);
    }

    /**
     * Phase-2 (hybrid) receive-side fencing gate. Verifies the incoming
     * {@code incomingEpoch} against the local high-water mark for the
     * named {@code sourceNodeId} using the pure {@link EpochGuard} decision
     * function. If the gate accepts the entry, this method also records
     * the new high-water mark so subsequent stale pushes are rejected.
     *
     * <p>BUG-N5 FIX: the previous implementation was {@code synchronized} on
     * {@code this} (the entire manager instance). In a multi-peer cluster this
     * serialised ALL concurrent push streams behind a single monitor while the
     * critical section included {@link EpochStore#bump} (disk I/O). Replaced
     * with per-source serialisation via {@link ConcurrentHashMap#compute} which
     * locks only the bin for the specific source key. Two distinct sources can
     * now verify their epochs concurrently without contending on a shared lock.
     * The EpochStore persist (potentially slow) runs outside the compute block.
     *
     * <p>Thread-safe: per-source serialised. Concurrent callers for the SAME
     * source see a consistent monotonic high-water mark sequence.
     */
    @Override
    public EpochGuard.Decision verifyIncomingEpoch(
            String sourceNodeId, long incomingEpoch, EpochGuard.BootMode mode) {

        // Per-source atomic check-and-update. CHM.compute locks only the bin
        // for this sourceNodeId, so distinct sources never block each other.
        EpochGuard.Decision[] resultHolder = new EpochGuard.Decision[1];
        long[] newHighHolder = new long[]{-1L};

        highestSeenEpochBySource.compute(sourceNodeId, (k, existing) -> {
            long localHigh = (existing == null) ? 0L : existing;
            EpochGuard.Decision d = epochGuard.verify(incomingEpoch, localHigh, mode);
            resultHolder[0] = d;
            if (d.accepted() && d.newLocalHigh() > localHigh) {
                newHighHolder[0] = d.newLocalHigh();
                return d.newLocalHigh();
            }
            return existing; // no change
        });

        EpochGuard.Decision d = resultHolder[0];
        long newHigh = newHighHolder[0];

        if (d.accepted() && newHigh > 0L) {
            // Persist outside the per-source compute block so slow disk I/O
            // does not hold the CHM bin lock. The in-memory map is already
            // updated; a crash before persist is safe — the fence is at least
            // as conservative as the previous session.
            if (epochStore != null) {
                try {
                    epochStore.bump(newHigh, true);
                } catch (com.polyglotdb.replication.control
                            .EpochStoreException ese) {
                    logger.warn("EpochStore persist on accept failed: {}",
                            ese.getMessage());
                }
            }
            logger.info("EPOCH_GATE_ACCEPTED source={} incoming={} newLocalHigh={} reason={}",
                sourceNodeId, incomingEpoch, newHigh, d.reason());
        } else if (d.accepted()) {
            logger.debug("EPOCH_GATE_BUMP_NOOP source={} incoming={} (newLocalHigh unchanged)",
                sourceNodeId, incomingEpoch);
        } else {
            long localHigh = highestSeenEpochBySource.getOrDefault(sourceNodeId, 0L);
            logger.warn("EPOCH_GATE_REJECTED source={} incoming={} localHigh={} reason={}",
                sourceNodeId, incomingEpoch, localHigh, d.reason());

            // M3 Step 0d: notify observability if we have observers.
            // REJECT_UNTRUSTED_BOOT is a *cold-boot* signal, not a stale-leader
            // signal — we only fire StaleLeaderEvent for REJECT_STALE.
            if (d.action() == EpochGuard.Action.REJECT_STALE
                && !staleLeaderObservers.isEmpty()) {
                StaleLeaderEvent ev = StaleLeaderEvent.of(
                    sourceNodeId, incomingEpoch, localHigh, d.reason());
                for (StaleLeaderObserver o : staleLeaderObservers) {
                    try {
                        o.onStaleLeader(ev);
                    } catch (Exception obsErr) {
                        logger.warn("StaleLeaderObserver {} threw: {}",
                            o.getClass().getSimpleName(), obsErr.getMessage());
                    }
                }
            }
        }
        return d;
    }

    // =====================================================================
    // Phase-5: QUORUM_REPLICATED ack tracking
    // =====================================================================

    @Override
    public boolean awaitQuorum(long seq, int minAckCount, long timeoutMs) {
        if (minAckCount <= 0 || timeoutMs == 0L) {
            // 0 timeout means caller does not want to wait; treat as
            // immediate success so single-threaded / test paths don't
            // accidentally trigger the fallback. Caller is responsible
            // for the "0" semantics.
            return minAckCount <= 0;
        }
        QuorumWaiter w = new QuorumWaiter(seq, minAckCount);
        QuorumWaiter prev = quorumWaiters.putIfAbsent(seq, w);
        if (prev != null) {
            // Another waiter already exists for this seq — coalesce by
            // using the existing one. Both callers wake together.
            w = prev;
        }
        boolean ok;
        try {
            // If enough peers have ALREADY acked this seq before we
            // registered, the predicate is true and we return immediately.
            ok = w.awaitOrFalse(timeoutMs);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            ok = false;
        } finally {
            // Best-effort cleanup. If a different caller's waiter is still
            // parked, leave the entry — it'll be removed when that caller
            // wakes. We use remove(key, value) for atomic single-caller
            // cleanup; otherwise the entry sticks until next ack.
            quorumWaiters.remove(seq, w);
        }
        return ok;
    }

    /**
     * Called from {@link #onAck} when a peer acks a seq. Increments the
     * waiter's ack count; wakes the waiter if its quorum is met.
     */
    private void fireQuorumWaiters(long ackedSeq, String peerId) {
        // Look at waiters for this seq AND any earlier seq that may still
        // be parked (a slow waiter on seq=X can be resolved by an ack
        // covering seq>=X because the waiter's predicate is "any ack >=
        // seq counts").
        for (java.util.Map.Entry<Long, QuorumWaiter> e : quorumWaiters.entrySet()) {
            long waiterSeq = e.getKey();
            if (ackedSeq < waiterSeq) continue;
            QuorumWaiter w = e.getValue();
            if (w.recordAck(peerId) >= w.minAckCount) {
                w.wake(true);
            }
        }
    }

    /**
     * Helper: a count-down latch keyed on the set of distinct peer ids
     * that have ack'd the waiter's seq.
     */
    private static final class QuorumWaiter {
        private final long seq;
        private final int minAckCount;
        private final java.util.Set<String> ackers =
            java.util.concurrent.ConcurrentHashMap.newKeySet();
        private final java.util.concurrent.CountDownLatch latch =
            new java.util.concurrent.CountDownLatch(1);
        private volatile boolean resolved = false;

        QuorumWaiter(long seq, int minAckCount) {
            this.seq = seq;
            this.minAckCount = minAckCount;
        }

        /** Returns the count of distinct peer ACKs observed so far. */
        int recordAck(String peerId) {
            ackers.add(peerId);
            return ackers.size();
        }

        boolean awaitOrFalse(long timeoutMs) throws InterruptedException {
            // Fast-path: already met.
            if (ackers.size() >= minAckCount) {
                return true;
            }
            if (timeoutMs <= 0L) {
                // Do not park.
                return ackers.size() >= minAckCount;
            }
            boolean woke = latch.await(timeoutMs, java.util.concurrent.TimeUnit.MILLISECONDS);
            // After wake, re-check the predicate — wake() is fired by
            // either a successful ack OR a forced timeout-style wake.
            return woke && ackers.size() >= minAckCount;
        }

        void wake(boolean success) {
            if (resolved) return;
            resolved = true;
            // BUG-24 FIX: always unblock the latch; the waiter evaluates whether quorum was met.
            latch.countDown();
        }
    }
}