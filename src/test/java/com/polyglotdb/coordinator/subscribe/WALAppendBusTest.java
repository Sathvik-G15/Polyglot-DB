package com.polyglotdb.coordinator.subscribe;

import com.polyglotdb.KVStore;
import com.polyglotdb.core.OperationType;
import com.polyglotdb.wal.WAL;
import com.polyglotdb.wal.WALEntry;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link WALAppendBus}.
 *
 * <p>Validates that listeners observe writes after the WAL fsync and that
 * listener exceptions do not propagate back into the WAL append path.
 */
class WALAppendBusTest {

    @TempDir
    Path tempDir;

    private KVStore store;

    @BeforeEach
    void setUp() throws Exception {
        store = new KVStore.Builder().dataDir(tempDir).build();
    }

    @AfterEach
    void tearDown() {
        if (store != null) { try { store.close(); } catch (Exception ignored) {} }
    }

    @Test
    void listenerObservesAppends() throws Exception {
        WALAppendBus bus = store.getWalAppendBus();
        AtomicReference<List<WALEntry>> received = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        bus.register(entries -> {
            received.set(new ArrayList<>(entries));
            latch.countDown();
        });
        store.put("k", "v".getBytes());
        assertTrue(latch.await(2, TimeUnit.SECONDS));
        List<WALEntry> entries = received.get();
        assertNotNull(entries);
        assertEquals(1, entries.size());
        assertEquals("k", entries.get(0).key());
        assertEquals("v", new String(entries.get(0).value()));
    }

    @Test
    void listenerExceptionIsSwallowed() throws Exception {
        WALAppendBus bus = store.getWalAppendBus();
        bus.register(entries -> { throw new RuntimeException("simulated listener crash"); });
        // Should not throw — protection is in WALAppendBus.publish itself.
        assertDoesNotThrow(() -> store.put("alpha", "1".getBytes()));
    }

    @Test
    void unregisterPreventsFutureDispatch() throws Exception {
        WALAppendBus bus = store.getWalAppendBus();
        AtomicReference<Integer> count = new AtomicReference<>(0);
        WALAppendBus.WALAppendListener listener = entries -> count.updateAndGet(v -> v + 1);
        bus.register(listener);
        store.put("k1", "v".getBytes());
        Thread.sleep(100);
        bus.unregister(listener);
        store.put("k2", "v".getBytes());
        Thread.sleep(100);
        // Exactly one dispatch before unregistering.
        assertEquals(1, count.get().intValue());
    }
}
