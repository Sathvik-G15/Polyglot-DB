package com.polyglotdb.control;

import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.Reader;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase-2 audit regression test (P2-Bug4): the snapshot meta file
 * must record the same {@code term} as the in-memory {@code lastApplied}
 * TermIndex.
 *
 * <p>Pre-fix {@code takeSnapshot()} read {@code currentTerm.get()} four
 * times, interleaved with {@code votedId} and {@code currentLeaderId}
 * reads. A term advance between the meta-write and the in-memory
 * {@code setLastAppliedTermIndex} call could leave the meta file at the
 * old term while the in-memory record was at the new term.
 *
 * <p>Post-fix {@code takeSnapshot()} captures {@code currentTerm} once
 * at the top and uses that single value for both the meta file and the
 * in-memory TermIndex.
 *
 * <p>This test races a term advance against {@code takeSnapshot()} in a
 * tight loop, asserting the invariant {@code meta.term == lastApplied.term}
 * every iteration.
 */
class LeaderOnlyStateMachineTest {

    @TempDir
    Path tempDir;

    @Test
    void takeSnapshotTermMatchesLastAppliedUnderConcurrentTermAdvance()
            throws Exception {
        // The state machine needs a snapshotRoot; supply the tempDir.
        Path snapshotRoot = tempDir.resolve("snapshots");
        Files.createDirectories(snapshotRoot);
        LeaderOnlyStateMachine sm = new LeaderOnlyStateMachine(snapshotRoot);

        // Seed: currentTerm=1, lastApplied=(term=1, index=5).
        long initialTerm = 1L;
        long initialIndex = 5L;
        sm.notifyTermIndexUpdated(initialTerm, initialIndex);
        seedLastApplied(sm, initialTerm, initialIndex);

        // Now race: thread A repeatedly advances the term; thread B
        // repeatedly advances the index and takes a snapshot. After
        // every snapshot, assert the meta file's term matches the
        // in-memory lastApplied term.
        AtomicLong termAdvancer = new AtomicLong(initialTerm);
        AtomicLong indexAdvancer = new AtomicLong(initialIndex);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch stop = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        int iterations = 200;
        List<Long> recordedMetaTerms = new ArrayList<>(iterations);
        try {
            Future<?> advancer = pool.submit(() -> {
                try {
                    while (stop.getCount() > 0) {
                        long nextTerm = termAdvancer.incrementAndGet();
                        long nextIdx = indexAdvancer.incrementAndGet();
                        sm.notifyTermIndexUpdated(nextTerm, nextIdx);
                        // Tiny sleep to widen the race window without
                        // making the test slow.
                        Thread.sleep(0, 50_000);
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            });

            for (int i = 0; i < iterations; i++) {
                long idx = indexAdvancer.incrementAndGet();
                seedLastApplied(sm, termAdvancer.get(), idx);

                long returnedIndex = sm.takeSnapshot();
                assertThat(returnedIndex).isEqualTo(idx);

                long metaTerm = readMetaTerm(snapshotRoot);
                long lastAppliedTerm = readLastAppliedTermIndex(sm);
                recordedMetaTerms.add(metaTerm);

                // The invariant: meta file's term must equal the
                // inherited BaseStateMachine.lastAppliedTermIndex.term
                // (the same TermIndex that was set at the end of
                // takeSnapshot()). currentTerm may have advanced past
                // it if the advancer thread raced — that's fine; the
                // snapshot represents a coherent state.
                assertThat(metaTerm)
                    .as("iteration %d: meta term %d must equal lastAppliedTermIndex term %d",
                        i, metaTerm, lastAppliedTerm)
                    .isEqualTo(lastAppliedTerm);
            }

            stop.countDown();
            advancer.get(5, TimeUnit.SECONDS);
        } finally {
            stop.countDown();
            pool.shutdownNow();
            pool.awaitTermination(2, TimeUnit.SECONDS);
        }

        assertThat(failure.get())
            .as("advancer thread must not have thrown")
            .isNull();

        // Sanity: we did observe multiple distinct meta-term values
        // across the loop — otherwise the race did not actually fire
        // and the test is a tautology.
        assertThat(recordedMetaTerms.stream().distinct().count())
            .as("must observe at least 2 distinct meta-term values to prove the race fired")
            .isGreaterThan(1L);
    }

    @Test
    void takeSnapshotTermIsStableWhenTermDoesNotChange() throws Exception {
        Path snapshotRoot = tempDir.resolve("snapshots-stable");
        Files.createDirectories(snapshotRoot);
        LeaderOnlyStateMachine sm = new LeaderOnlyStateMachine(snapshotRoot);

        long term = 7L;
        long index = 42L;
        sm.notifyTermIndexUpdated(term, index);
        seedLastApplied(sm, term, index);

        long returned = sm.takeSnapshot();
        assertThat(returned).isEqualTo(index);
        assertThat(readMetaTerm(snapshotRoot)).isEqualTo(term);
    }

    private static void seedLastApplied(LeaderOnlyStateMachine sm,
                                        long term, long index)
            throws Exception {
        Field f = LeaderOnlyStateMachine.class.getDeclaredField("lastApplied");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        AtomicReference<TermIndex> ref = (AtomicReference<TermIndex>) f.get(sm);
        ref.set(TermIndex.valueOf(term, index));
    }

    private static long readMetaTerm(Path snapshotRoot) throws Exception {
        Optional<Path> latest = findLatestSnapshotDir(snapshotRoot);
        assertThat(latest)
            .as("snapshot directory must exist after takeSnapshot()")
            .isPresent();
        Properties meta = new Properties();
        try (Reader r = Files.newBufferedReader(latest.get().resolve("snapshot.meta"))) {
            meta.load(r);
        }
        return Long.parseLong(meta.getProperty("term", "0"));
    }

    private static long readLastAppliedTermIndex(LeaderOnlyStateMachine sm) {
        return sm.getLastAppliedTermIndex().getTerm();
    }

    private static Optional<Path> findLatestSnapshotDir(Path root) throws Exception {
        if (!Files.exists(root)) return Optional.empty();
        Optional<Path> best = Optional.empty();
        long bestIndex = -1L;
        try (var stream = Files.list(root)) {
            for (Path p : (Iterable<Path>) stream::iterator) {
                if (!Files.isDirectory(p)) continue;
                long idx = parseIndexFromDir(p);
                if (idx > bestIndex) {
                    bestIndex = idx;
                    best = Optional.of(p);
                }
            }
        }
        return best;
    }

    private static long parseIndexFromDir(Path dir) {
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
}
