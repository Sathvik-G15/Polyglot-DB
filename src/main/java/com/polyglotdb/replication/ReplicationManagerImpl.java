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
        this.config = config;
        this.wal = wal;
        this.engine = engine;
        this.localNodeId = localNodeId;
        this.replicationExecutor = replicationExecutor;
        this.epochStore = (config.dataDir() != null)
            ? new EpochStore(config.dataDir())
            : null;
    }

    public void setPeerConnectionManager(PeerConnectionManager pcm) {
        this.connectionManager = pcm;
    }

    public PeerConnectionManager getConnectionManager() {
        return connectionManager;
    }

    public void start() {
        for (String peerId : config.peers().keySet()) {
            peerStates.put(peerId, new ReplicationPeerState(peerId));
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

        walWatermark = new WALWatermark();
        if (engine instanceof EnginePersistenceContract epc) {
            walWatermark.setMyAppliedSeq(epc.appliedSeq());
        }

        if (epochStore != null) {
            try {
                epochStore.load();
            } catch (Exception e) {
                logger.warn("EpochStore load failed (continuing anyway): {}", e.getMessage());
            }
        }

        // FIX: enforce a minimum interval of 50 ms to prevent busy-looping
        // when sendIntervalMs is configured as 0.
        long intervalMs = Math.max(config.sendIntervalMs(), 50L);

        scheduler.scheduleAtFixedRate(() -> {
            for (ReplicationPeerState state : peerStates.values()) {
                if (state.state() != ReplicationState.FAILED &&
                    state.state() != ReplicationState.PULL_REPAIR) {
                    pushLoop(state);
                }
            }
        }, 0, intervalMs, TimeUnit.MILLISECONDS);

        logger.info("ReplicationManager started for {} peers, intervalMs={}",
                peerStates.size(), intervalMs);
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
            if (overlap >= entries.size()) {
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
            throw new ReplicationException(
                    "Gap in replication stream from " + sourceNodeId +
                    ": expected " + expectedSeq + ", got " + trimmedFirst);
        }

        // --- Append to WAL (WAL.appendBatch also handles overlap safely) ----
        wal.appendBatch(entries);

        // --- Apply to storage engine ----------------------------------------
        // Engine failure is treated as a divergence: the peer is moved to
        // PULL_REPAIR so the next reconnect (or push retry) re-pulls from
        // scratch. Without this, a partial engine apply would leave the WAL
        // and the engine in different states until restart — a silent
        // correctness violation. Replay-from-beginning is cheap because
        // applyBatch is idempotent for the engine types we use.
        try {
            engine.applyBatchAndBumpSeq(entries);
        } catch (StorageException e) {
            logger.error("Engine apply failed for push batch from {}", sourceNodeId, e);
            markPeerForPullRepair(sourceNodeId, expectedSeq);
            throw new ReplicationException(
                    "Engine apply failed for push from " + sourceNodeId, e);
        }

        long highestSeq = entries.get(entries.size() - 1).sequenceNumber();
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
        wal.appendBatch(entries);

        // Engine failure during a pull-repair branch transitions the peer
        // back to PULL_REPAIR. The reconnect path retries; idempotency of
        // applyBatch guarantees no harm if entries had already landed
        // partially.
        try {
            engine.applyBatchAndBumpSeq(entries);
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
        state.updateLastAcked(floorSeq);
        logger.warn("Peer {} transitioned to STALE_RESYNC floorSeq={}",
                peerId, floorSeq);
        triggerPullRequest(peerId);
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

        state.updateLastAcked(highestSeq);
        state.recordSuccess();

        long localSeq = wal.getCurrentSequence(localNodeId);

        if (highestSeq >= localSeq) {
            state.transitionTo(ReplicationState.STEADY);
            logger.info("Peer {} is STEADY (acked {} >= local {})", peerId, highestSeq, localSeq);
        } else {
            state.transitionTo(ReplicationState.SYNCING);
            logger.debug("Peer {} is SYNCING (acked {} < local {})", peerId, highestSeq, localSeq);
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
            state.state() == ReplicationState.FAILED) {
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

        // Schedule a one-shot push run on the same single-thread scheduler
        // used by the timer-driven loop. This is FIFO with respect to the
        // periodic loop, so no extra thread is created, and we don't race.
        scheduler.execute(() -> {
            for (ReplicationPeerState state : peerStates.values()) {
                if (state.state() != ReplicationState.FAILED &&
                    state.state() != ReplicationState.PULL_REPAIR) {
                    pushLoop(state, stamped);
                }
            }
        });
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
     * <p>Thread-safe: synchronized on the source node id so concurrent
     * pushes from the same source cannot race the watermark update.
     */
    @Override
    public synchronized EpochGuard.Decision verifyIncomingEpoch(
            String sourceNodeId, long incomingEpoch, EpochGuard.BootMode mode) {
        long localHigh = highestSeenEpochBySource.getOrDefault(sourceNodeId, 0L);
        EpochGuard.Decision d = epochGuard.verify(incomingEpoch, localHigh, mode);

        if (d.accepted()) {
            long newHigh = d.newLocalHigh();
            if (newHigh > localHigh) {
                highestSeenEpochBySource.put(sourceNodeId, newHigh);
                logger.info("EPOCH_GATE_ACCEPTED source={} incoming={} newLocalHigh={} reason={}",
                    sourceNodeId, incomingEpoch, newHigh, d.reason());
            } else {
                logger.debug("EPOCH_GATE_BUMP_NOOP source={} incoming={} (already at newLocalHigh={})",
                    sourceNodeId, incomingEpoch, newHigh);
            }
        } else {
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
}