package com.polyglotdb.replication.snapshot;

import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.network.BinaryMessage;
import com.polyglotdb.network.PeerConnectionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

/**
 * Phase-4 I12: real RocksDB snapshot transfer over the Netty replication
 * mesh.
 *
 * <p>Recovers a peer whose WAL has truncated past a divergence gap (the
 * {@code STALE_RESYNC} state). The peer's WAL no longer holds the missing
 * entries, so a normal {@code PULL_REQUEST} cannot repair it — the only
 * correct recovery is a full snapshot of the healthy peer's engine.
 *
 * <p>Protocol (frame types {@code SNAPSHOT_REQUEST}/{@code SNAPSHOT_CHUNK}/
 * {@code SNAPSHOT_DONE}, see {@link BinaryMessage}):
 * <ol>
 *   <li>The stale node sends a {@code SNAPSHOT_REQUEST(floorSeq)} to the
 *       healthy peer ({@link #requestSnapshotTransfer}).</li>
 *   <li>The healthy peer creates a RocksDB checkpoint of its local engine
 *       and streams every file as chunked {@code SNAPSHOT_CHUNK} frames
 *       ({@link #onSnapshotRequest}).</li>
 *   <li>The stale node accumulates chunks into a staging directory and, on
 *       {@code SNAPSHOT_DONE}, installs the snapshot: close engine, swap
 *       {@code <dbPath>} → {@code <dbPath>-old}, stage → {@code <dbPath>},
 *       reopen, bump applied seq ({@link #onSnapshotDone}).</li>
 * </ol>
 *
 * <p>The engine is only usable when it is a {@link RocksDBEngine}; the
 * fallback {@link NoOpSnapshotTransfer} is used for other engine types.
 */
public final class RocksDBSnapshotTransfer implements SnapshotTransferService {

    private static final Logger logger = LoggerFactory.getLogger(RocksDBSnapshotTransfer.class);

    /** Chunk payload size — well under the 10MB frame cap. */
    private static final int CHUNK_SIZE = 1024 * 1024;

    /** How long the receiver waits for in-flight chunk frames to land. */
    private static final long CHUNK_DRAIN_TIMEOUT_MS = 5_000L;

    private static final AtomicInteger TRANSFER_COUNTER = new AtomicInteger();

    private final RocksDBEngine engine;
    private final String localNodeId;
    private final Path stagingRoot;
    private final BiConsumer<String, Long> onInstalled;

    /** Wired after {@code start()} via {@link #setConnectionManager}. */
    private volatile PeerConnectionManager connectionManager;

    /** In-flight receive sessions keyed by {@code sourceNodeId:transferId}. */
    private final ConcurrentHashMap<String, InstallSession> sessions =
        new ConcurrentHashMap<>();

    public RocksDBSnapshotTransfer(
            RocksDBEngine engine,
            String localNodeId,
            Path dataDir,
            BiConsumer<String, Long> onInstalled) {
        this.engine = engine;
        this.localNodeId = localNodeId;
        this.stagingRoot = (dataDir != null)
            ? dataDir
            : (engine.getDbPath() != null ? engine.getDbPath().getParent() : null);
        this.onInstalled = onInstalled;
    }

    public void setConnectionManager(PeerConnectionManager connectionManager) {
        this.connectionManager = connectionManager;
    }

    // =====================================================================
    // Requester side (the stale node)
    // =====================================================================

    @Override
    public Outcome requestSnapshotTransfer(String peerId,
                                           long oldLastAcked,
                                           long peerFloorSeq) {
        PeerConnectionManager pcm = this.connectionManager;
        if (pcm == null) {
            logger.error("requestSnapshotTransfer peer={} — no connectionManager wired", peerId);
            return Outcome.FAILED;
        }
        try {
            byte[] frame = BinaryMessage.encodeSnapshotRequest(localNodeId, peerFloorSeq);
            pcm.sendToPeer(peerId, frame);
            logger.info("SNAPSHOT_REQUEST sent to {} (oldLastAcked={} floorSeq={})",
                    peerId, oldLastAcked, peerFloorSeq);
            return Outcome.INITIATED;
        } catch (Exception e) {
            logger.error("requestSnapshotTransfer to {} failed", peerId, e);
            return Outcome.FAILED;
        }
    }

    // =====================================================================
    // Responder side (the healthy peer)
    // =====================================================================

    /**
     * Called when this node (the healthy peer) receives a
     * {@code SNAPSHOT_REQUEST} from a stale peer. Creates a checkpoint of
     * the local engine, streams every file as chunked
     * {@code SNAPSHOT_CHUNK} frames, then sends {@code SNAPSHOT_DONE}
     * carrying the appliedSeq captured at checkpoint time.
     */
    public void onSnapshotRequest(String requesterNodeId, long floorSeq) {
        int transferId = TRANSFER_COUNTER.incrementAndGet();
        Path ckpt = stagingRoot == null
            ? null
            : stagingRoot.resolve("snapshot-checkpoint-" + transferId);
        try {
            if (ckpt == null) {
                throw new IOException("no staging root for checkpoint");
            }
            // Capture BEFORE the checkpoint: the DB always contains at
            // least everything up to the in-memory appliedSeq, so the
            // checkpoint is guaranteed to cover it (RocksDB COW is
            // point-in-time consistent). Sending a lower bound is safe —
            // the receiver merely re-receives newer entries on the next
            // push.
            long appliedSeq = engine.appliedSeq();
            engine.createCheckpoint(ckpt);

            List<Path> files = walkFiles(ckpt);
            long totalBytes = 0;
            StringBuilder sizes = new StringBuilder();
            for (Path f : files) {
                long sz = Files.size(f);
                totalBytes += sz;
                sizes.append(f.getFileName()).append("=").append(sz).append(" ");
            }
            logger.info("SNAPSHOT serve to {} transferId={} checkpointFiles={} sizes=[{}] totalBytes={}",
                    requesterNodeId, transferId, files, sizes, totalBytes);
            for (Path file : files) {
                String relName = ckpt.relativize(file).toString().replace('\\', '/');
                byte[] bytes = Files.readAllBytes(file);
                int totalChunks = Math.max(1, (bytes.length + CHUNK_SIZE - 1) / CHUNK_SIZE);
                for (int i = 0; i < totalChunks; i++) {
                    int from = i * CHUNK_SIZE;
                    int to = Math.min(bytes.length, from + CHUNK_SIZE);
                    byte[] payload = Arrays.copyOfRange(bytes, from, to);
                    send(requesterNodeId, BinaryMessage.encodeSnapshotChunk(
                            localNodeId, transferId, relName, i, totalChunks, payload));
                }
            }

            send(requesterNodeId, BinaryMessage.encodeSnapshotDone(
                    localNodeId, transferId, files.size(), appliedSeq));
            logger.info("SNAPSHOT served to {} transferId={} files={} appliedSeq={}",
                    requesterNodeId, transferId, files.size(), appliedSeq);
        } catch (Exception e) {
            logger.error("Snapshot serve to {} failed", requesterNodeId, e);
        } finally {
            if (ckpt != null) {
                deleteRecursive(ckpt);
            }
        }
    }

    // =====================================================================
    // Requester receive side (accumulate + install)
    // =====================================================================

    /**
     * Called on the stale node for each {@code SNAPSHOT_CHUNK}. Writes the
     * chunk to a distinct part file so chunks may arrive concurrently /
     * out of order (frames are dispatched onto the cached replication
     * executor pool).
     */
    public void onSnapshotChunk(String sourceNodeId, int transferId, String fileName,
                                int chunkIndex, int totalChunks, byte[] payload) {
        InstallSession session = sessions.computeIfAbsent(
                sessionKey(sourceNodeId, transferId),
                k -> new InstallSession(stagingRoot, sourceNodeId, transferId));
        if (session.dir == null) {
            logger.error("onSnapshotChunk from {} — no staging root", sourceNodeId);
            return;
        }
        try {
            Files.createDirectories(session.dir);
            Path part = session.dir.resolve(sanitize(fileName) + "." + chunkIndex + ".part");
            Files.write(part, payload);
            session.totalChunksByFile.put(fileName, totalChunks);
            session.markChunkReceived(fileName);
        } catch (IOException e) {
            logger.error("Failed to write snapshot chunk {}:{}[{}]", sourceNodeId, fileName, chunkIndex, e);
        }
    }

    /**
     * Called on the stale node when the snapshot transfer completes.
     * Assembles staged part files, then installs the checkpoint into the
     * local engine (dir swap + reopen + appliedSeq bump) and invokes the
     * install callback so the replication manager can transition the peer
     * back to {@code SYNCED}.
     *
     * <p>Frames are dispatched onto the cached replication executor pool,
     * so {@code SNAPSHOT_DONE} may be processed before some
     * {@code SNAPSHOT_CHUNK} frames. We therefore wait (bounded) until
     * every advertised part has been written before assembling — otherwise
     * the assemble step would fail with a spurious "missing chunk".
     */
    public void onSnapshotDone(String sourceNodeId, int transferId, int totalFiles, long appliedSeq) {
        String key = sessionKey(sourceNodeId, transferId);
        // The DONE frame's handler may run on the executor pool before any
        // of the preceding chunk handlers have created the session, so wait
        // (bounded) for the session to appear, then for all expected files
        // (known only via the DONE's totalFiles) to have all of their parts.
        long deadline = System.nanoTime() + CHUNK_DRAIN_TIMEOUT_MS * 1_000_000L;
        InstallSession session = null;
        while (System.nanoTime() < deadline) {
            session = sessions.get(key);
            if (session != null && session.allFilesPresent(totalFiles)) {
                break;
            }
            try {
                Thread.sleep(10L);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                logger.warn("onSnapshotDone from {} interrupted waiting for chunks", sourceNodeId);
                return;
            }
        }
        if (session == null || session.dir == null) {
            logger.warn("onSnapshotDone from {} — no in-flight session (transferId={})",
                    sourceNodeId, transferId);
            return;
        }

        sessions.remove(key);
        if (!session.allFilesPresent(totalFiles)) {
            logger.error("onSnapshotDone from {} transferId={} — expected {} files but only have {} after {}ms; aborting install",
                    sourceNodeId, transferId, totalFiles, session.totalChunksByFile.size(),
                    CHUNK_DRAIN_TIMEOUT_MS);
            return;
        }
        try {
            Path assembled = assemble(session);
            StringBuilder sb = new StringBuilder();
            try (Stream<Path> walk = Files.walk(assembled)) {
                walk.filter(Files::isRegularFile).forEach(p ->
                    sb.append(p.getFileName()).append("=").append(quietSize(p)).append(" "));
            }
            logger.info("ASSEMBLED dir for {} transferId={}: [{}]", sourceNodeId, transferId, sb);
            install(sourceNodeId, assembled, appliedSeq);
            logger.info("SNAPSHOT installed from {} transferId={} appliedSeq={}",
                    sourceNodeId, transferId, appliedSeq);
        } catch (Exception e) {
            logger.error("Snapshot install from {} failed (transferId={})",
                    sourceNodeId, transferId, e);
        } finally {
            deleteRecursive(session.dir);
        }
    }

    // =====================================================================
    // Install
    // =====================================================================

    private void install(String peerId, Path assembledDir, long appliedSeq) throws IOException {
        Path dbPath = engine.getDbPath();
        if (dbPath == null) {
            throw new IOException("engine has no dbPath — cannot install snapshot");
        }
        if (assembledDir == null || !Files.exists(assembledDir)) {
            throw new IOException("assembled snapshot dir missing: " + assembledDir);
        }

        Path oldPath = dbPath.resolveSibling(dbPath.getFileName().toString() + "-old");

        com.polyglotdb.testutil.FaultHook.before(
            com.polyglotdb.testutil.FaultHook.Window.SNAPSHOT_TRANSFER_BEFORE_ENGINE_SWAP);

        engine.close();

        // Crash-safe swap: <dbPath> → <dbPath>-old, <assembledDir> → <dbPath>.
        deleteRecursive(oldPath);
        if (Files.exists(dbPath)) {
            Files.move(dbPath, oldPath);
        }
        Files.createDirectories(assembledDir.getParent());
        Files.move(assembledDir, dbPath);

        com.polyglotdb.testutil.FaultHook.before(
            com.polyglotdb.testutil.FaultHook.Window.SNAPSHOT_TRANSFER_BEFORE_REOPEN);

        engine.reopenAfterInstall();
        engine.setAppliedSeq(appliedSeq);
        engine.persistAppliedSeq();

        deleteRecursive(oldPath);

        if (onInstalled != null) {
            onInstalled.accept(peerId, appliedSeq);
        }
    }

    // =====================================================================
    // Helpers
    // =====================================================================

    private void send(String peerId, byte[] frame) {
        PeerConnectionManager pcm = this.connectionManager;
        if (pcm == null) {
            logger.warn("No connectionManager to send snapshot frame to {}", peerId);
            return;
        }
        pcm.sendToPeer(peerId, frame);
    }

    private static String sessionKey(String sourceNodeId, int transferId) {
        return sourceNodeId + ":" + transferId;
    }

    /** Keep only the base name — no path traversal from a remote peer. */
    private static String sanitize(String fileName) {
        String base = fileName.replace('\\', '/');
        int slash = base.lastIndexOf('/');
        return slash >= 0 ? base.substring(slash + 1) : base;
    }

    private static List<Path> walkFiles(Path root) throws IOException {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> stream = Files.walk(root)) {
            stream.filter(Files::isRegularFile).forEach(files::add);
        }
        files.sort(Comparator.comparing(Path::toString));
        return files;
    }

    /** Concatenate part files in chunk order into a fresh assembly dir. */
    private Path assemble(InstallSession session) throws IOException {
        Path assembled = session.dir.resolveSibling(session.dir.getFileName() + ".assembled");
        deleteRecursive(assembled);
        Files.createDirectories(assembled);

        for (java.util.Map.Entry<String, Integer> e : session.totalChunksByFile.entrySet()) {
            String fileName = e.getKey();
            int totalChunks = e.getValue();
            Path target = assembled.resolve(sanitize(fileName));
            Files.createDirectories(target.getParent());
            try (OutputStream out = Files.newOutputStream(target)) {
                for (int i = 0; i < totalChunks; i++) {
                    Path part = session.dir.resolve(sanitize(fileName) + "." + i + ".part");
                    try (InputStream in = Files.newInputStream(part)) {
                        in.transferTo(out);
                    } catch (IOException missing) {
                        throw new IOException(
                            "missing snapshot chunk " + i + "/" + totalChunks + " for " + fileName, missing);
                    }
                }
            }
        }
        return assembled;
    }

    private static void deleteRecursive(Path p) {
        if (p == null || !Files.exists(p)) return;
        try (Stream<Path> stream = Files.walk(p)) {
            stream.sorted(Comparator.reverseOrder()).forEach(child -> {
                try { Files.deleteIfExists(child); } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }

    private static long quietSize(Path p) {
        try { return Files.size(p); } catch (IOException e) { return -1L; }
    }

    /** Per-transfer receive state. */
    private static final class InstallSession {
        final Path dir;
        final ConcurrentHashMap<String, Integer> totalChunksByFile = new ConcurrentHashMap<>();
        final ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> receivedChunksByFile =
            new ConcurrentHashMap<>();

        InstallSession(Path stagingRoot, String sourceNodeId, int transferId) {
            this.dir = stagingRoot == null
                ? null
                : stagingRoot.resolve("snapshot-install-" + sessionKey(sourceNodeId, transferId)
                    .replace(':', '-'));
        }

        void markChunkReceived(String fileName) {
            receivedChunksByFile.computeIfAbsent(
                fileName, k -> new java.util.concurrent.atomic.AtomicInteger()).incrementAndGet();
        }

        /** True once every expected file has all of its chunks. */
        boolean allFilesPresent(int totalFiles) {
            if (totalChunksByFile.size() < totalFiles) {
                return false;
            }
            for (java.util.Map.Entry<String, Integer> e : totalChunksByFile.entrySet()) {
                java.util.concurrent.atomic.AtomicInteger got = receivedChunksByFile.get(e.getKey());
                if (got == null || got.get() < e.getValue()) {
                    return false;
                }
            }
            return true;
        }
    }
}