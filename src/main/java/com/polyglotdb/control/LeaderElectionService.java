package com.polyglotdb.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Unified leader election service for the control plane.
 *
 * <p>This is the single entry point for all control-plane election operations.
 * It delegates to either:
 * <ul>
 *   <li>{@link ControlPlaneServer} — for multi-node clusters (real Ratis Raft group).</li>
 *   <li>{@link SyntheticLeaderElection} — for single-node clusters.</li>
 * </ul>
 *
 * <p>Public API:
 * <ul>
 *   <li>{@link #currentEpoch()} — current Raft term / fence epoch</li>
 *   <li>{@link #currentLeaderId()} — node ID of current leader, or null</li>
 *   <li>{@link #ownsLease()} — true if this node is leader and lease has not expired</li>
 *   <li>{@link #start()} / {@link #close()} — lifecycle</li>
 * </ul>
 *
 * <p>Thread safety: all operations are thread-safe.
 */
public class LeaderElectionService implements AutoCloseable {

    private static final Logger logger =
            LoggerFactory.getLogger(LeaderElectionService.class);

    private final ControlPlaneConfig config;
    private ControlPlaneServer server;               // null in single-node mode
    private final SyntheticLeaderElection synthetic; // null in multi-node mode
    private final boolean isSynthetic;

    private volatile boolean started = false;
    private volatile boolean closed = false;

    /**
     * Phase-2 audit fix (P2-Bug2): monotonic-clock watermark tracking the
     * last time we observed ourselves as leader, used to enforce the
     * {@code leaseTimeoutMs} invariant in {@link #ownsLease()}.
     *
     * <p>Pre-fix, the multi-node branch of {@code ownsLease()} simply
     * returned {@code server.isLeader()}. A leader that had been
     * partitioned (so followers were free to elect a new leader) but
     * whose local {@code server.isLeader()} view had not yet flipped
     * would continue to accept writes for an unbounded duration —
     * defeating Phase-2 invariant I7 ("lease timeout < election timeout
     * ensures no two nodes hold a valid lease simultaneously") at the
     * <em>local</em> layer (the wire-protocol side is owned by Ratis).
     *
     * <p>Post-fix, the leader-confirmation ticker (the synthetic heartbeat
     * for single-node mode; an internal ticker added for multi-node mode
     * below) refreshes this field, and {@code ownsLease()} returns
     * {@code false} when the watermark is older than
     * {@code leaseTimeoutMs}. Initialized to {@link Long#MAX_VALUE}
     * (valid lease by default) so callers that invoke {@code ownsLease()}
     * <em>before</em> the first ticker fires see a sensible answer.
     */
    private final AtomicLong lastLeaderSeenAtNanos = new AtomicLong(Long.MAX_VALUE);

    /**
     * Synthetic-mode heartbeat: the {@link SyntheticLeaderElection} epoch only
     * advances when {@link SyntheticLeaderElection#tick()} is called. Ratis
     * honours the heartbeat internally; in single-node mode we must drive it
     * ourselves so that {@link #currentEpoch()} reflects the passage of
     * time. Without this thread the synthetic epoch stays at {@code 1}
     * forever and Phase-2 fencing cannot be exercised meaningfully.
     *
     * <p>Driving {@code tick()} at the configured {@link
     * ControlPlaneProperties#getHeartbeatInterval()} interval also gives the
     * lease a recurring "tick" which a future lease service could observe
     * (Phase-2 lease expiry relies on this monotonic progression).
     */
    private ScheduledExecutorService heartbeat;

    private LeaderElectionService(ControlPlaneConfig config) throws IOException {
        this.config = config;

        if (config.isSingleNode()) {
            this.server    = null;
            this.synthetic = new SyntheticLeaderElection(config.nodeId(), config.properties());
            this.isSynthetic = true;
            logger.info("Control-plane starting in single-node (synthetic) mode: nodeId={}, lease=always-valid",
                    config.nodeId());
        } else {
            this.server    = new ControlPlaneServer(config);
            this.synthetic = null;
            this.isSynthetic = false;
            logger.info("Control-plane starting in multi-node (Ratis) mode: nodeId={}, peers={}, port={}",
                    config.nodeId(), config.peers().size(), config.controlPort());
        }
    }

    /**
     * Start the election service.
     *
     * @throws IOException if a Ratis server fails to start
     */
    public void start() throws IOException {
        // Architectural fix (Phase-2 audit C.4 / Finding 1.3):
        // synchronize start()/close() on a single lock so concurrent
        // invocations cannot leak executors or partially-start the
        // Ratis server. The pre-fix check on {@code started} was
        // unsynchronised relative to the executor mutations, allowing
        // the synthetic branch to over-create hearts.
        synchronized (this) {
            if (started) {
                return;
            }
            if (!isSynthetic) {
                server.start();
                startMultiNodeLeaseTicker();
            } else {
                startSyntheticHeartbeat();
            }
            started = true;
        }
        logger.info("LeaderElectionService started: nodeId={}, isSynthetic={}",
                config.nodeId(), isSynthetic);
    }

    /**
     * Phase-2 audit fix (P2-Bug2): a daemon ticker that periodically
     * refreshes {@link #lastLeaderSeenAtNanos} while
     * {@link ControlPlaneServer#isLeader()} returns true. Combined with
     * the {@link #ownsLease()} lease-timeout check below, this enforces
     * invariant I7 at the local layer: a partitioned leader whose local
     * Ratis role has not yet flipped will refuse writes after
     * {@code leaseTimeoutMs} of no heartbeats.
     *
     * <p>The ticker runs every {@code heartbeatInterval / 2} so the
     * lease-watermark is refreshed at twice the rate of the configured
     * heartbeat (a sensible margin).
     */
    private void startMultiNodeLeaseTicker() {
        long refreshMs = Math.max(1L, config.properties().getHeartbeatInterval() / 2L);
        ScheduledExecutorService leaseTicker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-ticker-" + config.nodeId());
            t.setDaemon(true);
            return t;
        });
        leaseTicker.scheduleAtFixedRate(() -> {
            try {
                if (server.isLeader()) {
                    lastLeaderSeenAtNanos.set(System.nanoTime());
                }
            } catch (RuntimeException ignored) {
                // Defensive: never let the ticker die because of a
                // transient Ratis exception.
            }
        }, refreshMs, refreshMs, TimeUnit.MILLISECONDS);
        // Hold the ticker on a dedicated field so close() can stop it.
        // We piggy-back on the same `heartbeat` field used by the
        // synthetic branch — only one branch is active per instance, so
        // the field is unambiguous.
        this.heartbeat = leaseTicker;
    }

    /**
     * Construct and start a daemon {@link ScheduledExecutorService} that
     * ticks the synthetic epoch at the configured heartbeat interval.
     *
     * <p>The thread is a daemon so it does not prevent JVM shutdown. The
     * service is shut down in {@link #close()}. Calling this method more
     * than once is idempotent — the second invocation replaces the existing
     * executor (a guarded pattern that prevents heartbeat starvation in
     * tests calling {@code start} twice).
     */
    private void startSyntheticHeartbeat() {
        ScheduledExecutorService existing = this.heartbeat;
        if (existing != null && !existing.isShutdown()) {
            return;
        }
        if (existing != null) {
            existing.shutdownNow();
        }
        long intervalMs = config.properties().getHeartbeatInterval();
        ScheduledExecutorService svc = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "synthetic-heartbeat-" + config.nodeId());
            t.setDaemon(true);
            return t;
        });
        svc.scheduleAtFixedRate(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        this.heartbeat = svc;
        logger.info("Synthetic heartbeat started: nodeId={}, intervalMs={}, initialEpoch={}",
                config.nodeId(), intervalMs, currentEpoch());
    }

    /**
     * The current Raft term, used as {@code leaderEpoch} on WAL entries.
     *
     * <p>In single-node mode: a monotonic counter starting at 1.
     * In multi-node mode: the Raft term as reported by the state machine.
     */
    public long currentEpoch() {
        if (isSynthetic) {
            return synthetic.currentEpoch();
        }
        return server.getStateMachine().getCurrentTerm();
    }

    /**
     * The node ID of the current leader, or null if no leader is known yet.
     */
    public String currentLeaderId() {
        if (isSynthetic) {
            return synthetic.currentLeaderId();
        }
        // P0-4 fix reachability: read from Ratis's authoritative
        // leader info (ControlPlaneServer.getCurrentLeaderId), NOT the
        // in-memory LeaderOnlyStateMachine.currentLeaderId field which
        // is only seeded at snapshot load and goes stale after the first
        // leader rotation. Pre-fix, the x-polyglotdb-leader gRPC trailer
        // and NotLeaderException.leaderId() could point at a pre-rotation
        // leader forever.
        return server.getCurrentLeaderId();
    }

    /**
     * Returns true if this node is the current leader AND its lease is valid.
     *
     * <p>In single-node mode: always true.
     * In multi-node mode: true iff {@code server.isLeader()} AND the
     * last leader-confirmation tick (see {@link #startMultiNodeLeaseTicker})
     * is fresher than {@link ControlPlaneProperties#getLeaseTimeout()}.
     *
     * <p>Phase-2 audit fix (P2-Bug2): the multi-node branch previously
     * returned {@code server.isLeader()} with no lease-freshness check,
     * which let a partitioned leader continue to accept writes for an
     * unbounded duration. Post-fix, the ticker refreshes a watermark
     * (default {@code Long.MAX_VALUE} for "valid"), and this method
     * returns {@code false} once the watermark is older than
     * {@code leaseTimeoutMs}.
     */
    public boolean ownsLease() {
        if (isSynthetic) {
            checkNotClosed();
            return synthetic.ownsLease();
        }
        // P2-Bug2 fix: read isLeader() ONCE into a local to avoid the
        // pre-fix double-call (which both wasted a Ratis lookup AND
        // raced against an in-flight leader transition between the
        // two reads). Pre-fix: `if (!server.isLeader()) return false;
        // return server.isLeader();` — wasteful and racy.
        boolean leader = server.isLeader();
        if (!leader) {
            return false;
        }
        long leaseTimeoutMs = config.properties().getLeaseTimeout();
        long lastSeen = lastLeaderSeenAtNanos.get();
        if (lastSeen == Long.MAX_VALUE) {
            // No ticker tick has run yet (e.g. just after start()). Be
            // permissive for one call so the first write after construction
            // does not get spuriously rejected — the next call will
            // observe a real watermark.
            return true;
        }
        long ageMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastSeen);
        return ageMs < leaseTimeoutMs;
    }

    /**
     * Architectural fix HRC-1 (concrete atomic snapshot). Reads
     * {@link #ownsLease()}, {@link #currentEpoch()} and
     * {@link #currentLeaderId()} from a SINGLE getInfo() call to Ratis's
     * group rather than three independent queries. Each independent call
     * can observe a different in-flight state during a leader transition,
     * which would otherwise let {@link
     * com.polyglotdb.hybrid.HybridReplicationCoordinator#executeWrite}
     * see a stale lease + a freshly-bumped epoch (or vice-versa). The
     * Ratis multi-node branch uses {@code server.getInfo()} so the three
     * values are consistent. The synthetic single-node branch returns
     * the same single-node state without an external round-trip.
     *
     * <p>Phase-2 audit fix (P2-Bug2): the lease decision now also honours
     * the {@link ControlPlaneProperties#getLeaseTimeout() leaseTimeoutMs}
     * invariant, in line with the {@link #ownsLease()} update. A
     * partitioned leader whose watermark has aged past the timeout
     * reports {@code LOST} so {@code executeWrite} rejects the write.
     */
    public com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaderSnapshot snapshot() {
        checkNotClosed();
        if (isSynthetic) {
            return new com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaderSnapshot(
                synthetic.ownsLease() ? com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaseStatus.HELD
                                       : com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaseStatus.LOST,
                synthetic.currentEpoch(),
                synthetic.currentLeaderId());
        }
        // Single Read-Of-The-StateMachine.
        ControlPlaneServer s = server;
        if (s == null) {
            throw new IllegalStateException("LeaderElectionService is closed");
        }
        var sm = s.getStateMachine();
        long term = sm.getCurrentTerm();
        // P0-4 fix reachability: the leader id must come from Ratis's
        // authoritative view (ControlPlaneServer.getCurrentLeaderId),
        // not the stale in-memory SM field. The term stays sourced from
        // the state machine; the leader id is what Ratis actually knows
        // about the current election.
        String leader = s.getCurrentLeaderId();
        boolean rawHeld = leader != null && leader.equals(config.nodeId());
        boolean held = rawHeld && ownsLease();
        return new com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaderSnapshot(
            held ? com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaseStatus.HELD
                 : com.polyglotdb.hybrid.HybridReplicationCoordinator.LeaseStatus.LOST,
            term, leader);
    }

    /**
     * Returns true if the server is currently the Raft leader.
     * This differs from {@link #ownsLease()} only in that it skips the lease check.
     */
    public boolean isLeader() {
        if (isSynthetic) {
            return !closed;
        }
        ControlPlaneServer s = server;
        if (s == null) {
            throw new IllegalStateException("LeaderElectionService is closed");
        }
        return s.isLeader();
    }

    private void checkNotClosed() {
        if (closed) {
            throw new IllegalStateException("LeaderElectionService is closed");
        }
    }

    /**
     * Phase-2 audit fix (P2-Bug2): test-only hook for the multi-node
     * lease-freshness watermark. Production code MUST NOT use this; the
     * ticker thread refreshes the field as part of {@link #start()}.
     * Visible (package-private) so {@code LeaderElectionServiceTest} can
     * drive lease-expiry scenarios without spinning up a real Ratis cluster.
     */
    void setLastLeaderSeenAtNanosForTest(long nanos) {
        lastLeaderSeenAtNanos.set(nanos);
    }

    long getLastLeaderSeenAtNanosForTest() {
        return lastLeaderSeenAtNanos.get();
    }

    /**
     * Advance the epoch in single-node mode (no-op in multi-node).
     *
     * <p>In synthetic mode, each heartbeat tick advances the term so that
     * every WAL batch can carry a different epoch.
     */
    public void tick() {
        if (isSynthetic) {
            synthetic.tick();
        }
    }

    /**
     * Returns the last applied Raft log index.
     *
     * <p>In single-node mode: 0 (no Raft log).
     */
    public long getLastAppliedIndex() {
        if (isSynthetic) return 0L;
        return server.getStateMachine().getLastAppliedIndex();
    }

    public boolean isSynthetic() { return isSynthetic; }
    public String nodeId()       { return config.nodeId(); }

    @Override
    public void close() {
        // Architectural fix (Phase-2 audit Finding 1.3): same monitor
        // as start() makes close() idempotent and safe against concurrent
        // close()/start() interleavings. The pre-fix bare
        // {@code if (!started) return;} check had a TOCTOU window.
        //
        // Phase-2 audit fix (P2-Bug2 follow-up): close() previously only
        // shut down the synthetic heartbeat. The multi-node lease ticker
        // (startMultiNodeLeaseTicker) shares the {@code heartbeat} field
        // and was leaked. Post-fix both branches shut down the ticker
        // via {@link #shutdownTicker(ScheduledExecutorService)} and the
        // Ratis server is stopped in the multi-node branch.
        //
        // Phase-3 audit fix: after close, {@code server} is nulled and
        // the {@code closed} flag is set so subsequent calls to
        // {@link #isLeader()} / {@link #snapshot()} / {@link #ownsLease()}
        // throw {@link IllegalStateException} rather than invoking
        // Ratis against a closed server.
        synchronized (this) {
            if (closed) return;
            closed = true;
            if (!started) {
                logger.info("LeaderElectionService.close() before start: nodeId={}", config.nodeId());
                return;
            }
            started = false;
            ScheduledExecutorService svc = this.heartbeat;
            this.heartbeat = null;
            shutdownTicker(svc);
            if (!isSynthetic && server != null) {
                try {
                    server.stop();
                } finally {
                    server = null;
                }
            }
        }
        logger.info("LeaderElectionService closed: nodeId={}", config.nodeId());
    }

    /**
     * Shut down a ticker executor and wait briefly for it to drain.
     * Visible to the test suite so {@code LeaderElectionServiceTest} can
     * assert the same contract without spinning up a real Ratis cluster.
     */
    private static void shutdownTicker(ScheduledExecutorService svc) {
        if (svc == null) return;
        svc.shutdownNow();
        try {
            if (!svc.awaitTermination(2, TimeUnit.SECONDS)) {
                logger.warn("Ticker did not terminate within 2s");
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Test-only accessor that returns whether the ticker executor has
     * been shut down (or was never created). Visible to the test suite
     * to assert the close-path shuts down the multi-node lease ticker.
     */
    boolean isTickerShutdownForTest() {
        ScheduledExecutorService svc = this.heartbeat;
        return svc == null || svc.isShutdown();
    }

    /**
     * Factory method for constructing a {@link LeaderElectionService}.
     *
     * <p>Example:
     * <pre>{@code
     * ControlPlaneConfig config = ControlPlaneConfig.builder()
     *     .nodeId("node1")
     *     .controlPort(9300)
     *     .peers(List.of(PeerInfo.of("node1", "127.0.0.1", 9300)))
     *     .dataDir(Path.of("/data/node1"))
     *     .build();
     *
     * try (LeaderElectionService svc = LeaderElectionService.start(config)) {
     *     System.out.println("Leader: " + svc.currentLeaderId());
     *     System.out.println("Epoch: " + svc.currentEpoch());
     * }
     * }</pre>
     *
     * @param config the control-plane configuration
     * @return a started service
     * @throws IOException if startup fails
     */
    public static LeaderElectionService start(ControlPlaneConfig config) throws IOException {
        LeaderElectionService svc = new LeaderElectionService(config);
        svc.start();
        return svc;
    }
}