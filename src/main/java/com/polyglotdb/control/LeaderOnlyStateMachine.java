package com.polyglotdb.control;

import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.StateMachineStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Minimal Ratis state machine for the control-plane Raft group.
 *
 * <p>This state machine does NOT handle application data. Its only
 * responsibilities are:
 * <ul>
 *   <li>Track the current Raft term and elected leader (in memory).</li>
 *   <li>Reject any non-empty transaction (data belongs in the mesh data plane).</li>
 *   <li>Provide snapshot install support so followers can catch up.</li>
 * </ul>
 *
 * <p>State is kept in memory (term, leaderId, votedId, lastAppliedIndex).
 * Snapshots persist a small {@code snapshot.meta} properties file in the
 * snapshot directory. Log replay on restart is acceptable given the tiny
 * state size.
 *
 * <p>Thread safety: all fields are accessed atomically or under the
 * Raft server's single-threaded apply loop.
 */
public class LeaderOnlyStateMachine extends BaseStateMachine {

    private static final Logger logger =
            LoggerFactory.getLogger(LeaderOnlyStateMachine.class);

    private static final String SNAPSHOT_META = "snapshot.meta";
    private static final String KEY_TERM       = "term";
    private static final String KEY_LEADER_ID   = "leaderId";
    private static final String KEY_VOTED_ID    = "votedId";
    private static final String KEY_LAST_INDEX  = "lastIndex";

    private final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();

    private final AtomicLong                   currentTerm      = new AtomicLong(0L);
    private final AtomicReference<String>      currentLeaderId = new AtomicReference<>(null);
    private final AtomicReference<String>      votedId         = new AtomicReference<>(null);
    private final AtomicReference<TermIndex>   lastApplied     = new AtomicReference<>(TermIndex.valueOf(0L, 0L));
    private final Path                          snapshotRoot;

    public LeaderOnlyStateMachine(Path snapshotRoot) {
        this.snapshotRoot = snapshotRoot;
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage) throws IOException {
        super.initialize(server, groupId, raftStorage);
        try {
            storage.init(raftStorage);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(
                "LeaderOnlyStateMachine storage init failed", e);
        }
        loadLatestSnapshot();
        logger.info("LeaderOnlyStateMachine initialised; groupId={}, term={}, leader={}",
                groupId, currentTerm.get(), currentLeaderId.get());
    }

    @Override
    public StateMachineStorage getStateMachineStorage() {
        return storage;
    }

    // -------------------------------------------------------------------------
    // Transaction handling — reject ALL data
    // -------------------------------------------------------------------------

    @Override
    public java.util.concurrent.CompletableFuture<Message>
    applyTransaction(TransactionContext trx) {
        long index = trx.getLogEntry().getIndex();
        long term  = trx.getLogEntry().getTerm();

        updateLastApplied(term, index);

        // The control plane carries only EMPTY entries (heartbeats).
        // Any entry with data is a bug — reject it.
        if (!isStateMachineEntryEmpty(trx)) {
            logger.error("Control-plane rejected non-empty entry at index={}, term={}", index, term);
            return java.util.concurrent.CompletableFuture.completedFuture(
                Message.valueOf(ByteString.copyFromUtf8("ERROR:control-plane rejects data entries")));
        }

        return java.util.concurrent.CompletableFuture.completedFuture(
            Message.valueOf(ByteString.copyFromUtf8("OK")));
    }

    private static boolean isStateMachineEntryEmpty(TransactionContext trx) {
        try {
            var proto = trx.getLogEntry().getStateMachineLogEntry();
            // Control-plane entries must always be empty (heartbeats only).
            // We check via reflection to avoid version-specific API differences.
            // If the check fails, return false (treat as non-empty → will be rejected).
            if (proto == null) return true;
            java.lang.reflect.Method m = proto.getClass().getMethod("getData");
            Object result = m.invoke(proto);
            return result instanceof com.google.protobuf.ByteString bs && bs.isEmpty();
        } catch (Exception ignored) {
            return false;
        }
    }

    private void updateLastApplied(long term, long index) {
        TermIndex prev = lastApplied.get();
        if (index <= prev.getIndex()) return;
        TermIndex next = TermIndex.valueOf(term, index);
        lastApplied.set(next);
        super.notifyTermIndexUpdated(term, index);
    }

    // -------------------------------------------------------------------------
    // Leader-change notifications
    // -------------------------------------------------------------------------

    @Override
    public void notifyTermIndexUpdated(long term, long index) {
        long prev = currentTerm.getAndSet(term);
        if (term > prev) {
            votedId.set(null); // new term — reset voted-for
        }
    }

    // -------------------------------------------------------------------------
    // Snapshot protocol
    // -------------------------------------------------------------------------

    @Override
    public long takeSnapshot() throws IOException {
        long index = lastApplied.get().getIndex();
        if (index <= 0L) {
            logger.debug("takeSnapshot: nothing to snapshot");
            return 0L;
        }

        Optional<Path> existing = findLatestSnapshotDir();
        if (existing.isPresent() && parseIndexFromDir(existing.get()) >= index) {
            logger.debug("takeSnapshot: snapshot for index {} already exists", index);
            return index;
        }

        Path target = snapshotDirFor(index);
        Files.createDirectories(target);

        // Phase-2 audit fix (P2-Bug4): capture currentTerm ONCE at the
        // top so the snapshot meta file and the in-memory lastApplied
        // TermIndex agree on the term. Pre-fix, four separate reads of
        // {@code currentTerm.get()} were interleaved with {@code votedId}
        // and {@code currentLeaderId} reads, allowing a term advance
        // mid-snapshot to leave the meta file at the old term while the
        // in-memory record was at the new term.
        long termAtSnapshot = currentTerm.get();

        Properties meta = new Properties();
        meta.setProperty(KEY_TERM,       String.valueOf(termAtSnapshot));
        meta.setProperty(KEY_LEADER_ID,   String.valueOf(currentLeaderId.get()));
        meta.setProperty(KEY_VOTED_ID,    String.valueOf(votedId.get()));
        meta.setProperty(KEY_LAST_INDEX,  String.valueOf(index));
        try (var out = Files.newBufferedWriter(target.resolve(SNAPSHOT_META))) {
            meta.store(out, "LeaderOnlyStateMachine-snapshot");
        }

        TermIndex ti = TermIndex.valueOf(termAtSnapshot, index);
        setLastAppliedTermIndex(ti);
        super.notifyTermIndexUpdated(termAtSnapshot, index);
        pruneOldSnapshots();

        logger.info("takeSnapshot: created {} for term={} index={}", target, termAtSnapshot, index);
        return index;
    }

    @Override
    public SnapshotInfo getLatestSnapshot() {
        return storage.getLatestSnapshot();
    }

    @Override
    public void reinitialize() throws IOException {
        loadLatestSnapshot();
        logger.info("LeaderOnlyStateMachine reinitialised; term={}, leader={}",
                currentTerm.get(), currentLeaderId.get());
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private Path snapshotDirFor(long index) {
        return snapshotRoot.resolve(String.format("snapshot-%020d-%020d",
                index, Math.max(0L, currentTerm.get())));
    }

    private Optional<Path> findLatestSnapshotDir() {
        if (!Files.exists(snapshotRoot)) return Optional.empty();
        try (var stream = Files.list(snapshotRoot)) {
            return stream
                .filter(Files::isDirectory)
                .max((a, b) -> Long.compare(parseIndexFromDir(a), parseIndexFromDir(b)));
        } catch (IOException e) {
            logger.warn("Failed to list snapshot directory", e);
            return Optional.empty();
        }
    }

    private long parseIndexFromDir(Path dir) {
        // Format is "snapshot-{index:020d}-{term:020d}" (see snapshotDirFor).
        // The first '-' sits at exactly "snapshot-".length(), i.e. position 9.
        // We want the substring AFTER "snapshot-" up to that first '-'.
        // indexOf('-') returns 9 here, and we want substring(9, 9) = "".
        // An empty parse fails the catch and we return -1 (treated as
        // "not a snapshot dir"). For an actual name with an index portion
        // the substring is non-empty.
        String name = dir.getFileName().toString();
        if (!name.startsWith("snapshot-")) return -1;
        int dash = name.indexOf('-', "snapshot-".length());
        if (dash < 0) return -1;
        try {
            return Long.parseLong(name.substring("snapshot-".length(), dash));
        } catch (Exception e) {
            return -1;
        }
    }

    private void loadLatestSnapshot() {
        try {
            Optional<Path> dir = findLatestSnapshotDir();
            if (dir.isEmpty()) return;

            Properties meta = new Properties();
            try (var in = Files.newBufferedReader(dir.get().resolve(SNAPSHOT_META))) {
                meta.load(in);
            }

            long term      = Long.parseLong(meta.getProperty(KEY_TERM,      "0"));
            String leader  = meta.getProperty(KEY_LEADER_ID, "null");
            String voted   = meta.getProperty(KEY_VOTED_ID,  "null");
            long index     = Long.parseLong(meta.getProperty(KEY_LAST_INDEX, "0"));

            currentTerm.set(term);
            currentLeaderId.set("null".equals(leader) ? null : leader);
            votedId.set(      "null".equals(voted)  ? null : voted);
            TermIndex ti = TermIndex.valueOf(term, index);
            lastApplied.set(ti);
            setLastAppliedTermIndex(ti);

            logger.info("Loaded snapshot from {}: term={}, leader={}, index={}",
                    dir.get(), term, currentLeaderId.get(), index);
        } catch (Exception e) {
            logger.warn("Failed to load latest snapshot, starting from scratch", e);
        }
    }

    private void pruneOldSnapshots() {
        try {
            if (!Files.exists(snapshotRoot)) return;
            List<Path> all = new ArrayList<>();
            try (var stream = Files.list(snapshotRoot)) {
                stream.filter(Files::isDirectory).forEach(all::add);
            }
            if (all.size() <= 2) return;
            all.stream()
                .sorted((a, b) -> Long.compare(parseIndexFromDir(a), parseIndexFromDir(b)))
                .limit(all.size() - 2)
                .forEach(this::deleteRecursive);
        } catch (IOException e) {
            logger.warn("Snapshot prune failed", e);
        }
    }

    private void deleteRecursive(Path p) {
        try {
            try (var stream = Files.walk(p)) {
                stream.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                      .forEach(c -> { try { Files.deleteIfExists(c); } catch (IOException ignored) {} });
            }
        } catch (IOException e) {
            logger.warn("deleteRecursive failed for {}", p, e);
        }
    }

    // -------------------------------------------------------------------------
    // Public read accessors
    // -------------------------------------------------------------------------

    public long   getCurrentTerm()      { return currentTerm.get(); }
    public String getCurrentLeaderId()   { return currentLeaderId.get(); }
    public String getVotedId()          { return votedId.get(); }
    public long   getLastAppliedIndex() { return lastApplied.get().getIndex(); }

    @Override
    public void close() {
        logger.info("LeaderOnlyStateMachine closed");
    }
}