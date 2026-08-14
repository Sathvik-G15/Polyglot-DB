package com.polyglotdb.coordinator.subscribe;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.wal.WALEntry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests for PR-8 origin tagging on the {@link WALAppendBus}.
 *
 * <p>Phase-3 {@code Subscribe} is documented to surface node-local writes
 * only; replicated entries that arrive via PUSH/PULL must not fan out to
 * the gRPC stream. This test exercises the listener contract that
 * catches that: a listener that filters by {@link WALAppendBus.Origin#LOCAL}
 * sees only local-origin entries.
 */
class WALAppendBusOriginTest {

    @Test
    void originAwareListenerFiltersReplicated() {
        WALAppendBus bus = new WALAppendBus();
        AtomicInteger localSeen = new AtomicInteger();
        AtomicInteger replicatedSeen = new AtomicInteger();

        WALAppendBus.OriginAwareListener listener =
                (origin, entries) -> {
                    if (origin == WALAppendBus.Origin.LOCAL) {
                        localSeen.addAndGet(entries.size());
                    } else if (origin == WALAppendBus.Origin.REPLICATED) {
                        replicatedSeen.addAndGet(entries.size());
                    }
                };
        bus.register(listener);

        // Drive a mix of publishes.
        bus.publish(WALAppendBus.Origin.LOCAL,    batch("k1", "k2", "k3"));
        bus.publish(WALAppendBus.Origin.REPLICATED, batch("a", "b"));
        bus.publish(WALAppendBus.Origin.LOCAL,    batch("last"));
        bus.publish(                   batch("noOriginTag"));

        assertEquals(4, localSeen.get(),
                "local-published entries should total 3+1=4");
        assertEquals(2, replicatedSeen.get(),
                "replicated-published entries should total 2");
    }

    @Test
    void legacyListenerReceivesAll() {
        WALAppendBus bus = new WALAppendBus();
        AtomicInteger total = new AtomicInteger();
        WALAppendBus.WALAppendListener legacy = entries -> total.addAndGet(entries.size());
        bus.register(legacy);

        bus.publish(WALAppendBus.Origin.LOCAL,    batch("a", "b"));
        bus.publish(WALAppendBus.Origin.REPLICATED, batch("c"));
        bus.publish(                   batch("d"));

        assertEquals(4, total.get(),
                "legacy listener receives every entry irrespective of origin");
    }

    @Test
    void exceptionInListenerDoesNotPropagateToOthers() {
        WALAppendBus bus = new WALAppendBus();
        AtomicInteger secondSeen = new AtomicInteger();

        AtomicInteger[] sawBy = new AtomicInteger[]{new AtomicInteger(), new AtomicInteger(0)};
        // The first listener throws; the second must still be invoked.
        bus.register(entries -> {
            throw new RuntimeException("intentional failure");
        });
        bus.register(new WALAppendBus.OriginAwareListener() {
            @Override
            public void onWALAppended(WALAppendBus.Origin o, List<WALEntry> entries) {
                secondSeen.addAndGet(entries.size());
            }
        });

        bus.publish(WALAppendBus.Origin.LOCAL, batch("x", "y", "z"));
        assertEquals(3, secondSeen.get(),
                "second listener must be invoked even after first listener throws");
    }

    private static List<WALEntry> batch(String... keys) {
        List<WALEntry> out = new ArrayList<>();
        long seq = 0;
        for (String k : keys) {
            seq++;
            out.add(new WALEntry(seq, OperationType.PUT, k,
                    new byte[0], System.nanoTime()));
        }
        return out;
    }
}
