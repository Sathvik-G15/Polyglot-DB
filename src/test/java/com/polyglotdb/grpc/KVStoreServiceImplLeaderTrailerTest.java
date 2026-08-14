package com.polyglotdb.grpc;

import com.polyglotdb.hybrid.NotLeaderException;
import com.polyglotdb.core.StorageException;
import io.grpc.Metadata;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Tests for {@link KVStoreServiceImpl}'s trailer-metadata helper
 * introduced in PR-5.
 *
 * <p>The {@code Put} / {@code Delete} RPCs surface
 * {@link NotLeaderException} as {@code FAILED_PRECONDITION} with a
 * {@code x-polyglotdb-leader} trailer carrying the current leader id.
 * The trailer lets clients redirect without parsing free-text messages.
 */
class KVStoreServiceImplLeaderTrailerTest {

    @Test
    void trailerAttachedForTopLevelNotLeader() throws Exception {
        NotLeaderException nle = new NotLeaderException("local is not leader", "nodeB");
        StorageException wrapped = new StorageException("put failed", nle);

        Metadata md = new Metadata();
        invokeAttach(wrapped, md);

        Object value = readTrailerByName(md, "x-polyglotdb-leader");
        assertEquals("nodeB", value,
                "trailer must surface the leader hint given by NotLeaderException");
    }

    @Test
    void trailerChainWalkFindsCause() throws Exception {
        // Simulate a deeper cause chain: put throw cause → cause → NotLeaderException
        NotLeaderException nle = new NotLeaderException("lease lost", "nodeC");
        RuntimeException mid = new RuntimeException("midway", nle);
        StorageException top = new StorageException("outer", mid);

        Metadata md = new Metadata();
        invokeAttach(top, md);

        assertEquals("nodeC", readTrailerByName(md, "x-polyglotdb-leader"));
    }

    @Test
    void absentCauseLeavesTrailerEmpty() throws Exception {
        // A regular exception without NotLeaderException in its cause chain
        // must NOT inject the trailer.
        StorageException plain = new StorageException("disk full",
                new RuntimeException("io"));
        Metadata md = new Metadata();
        invokeAttach(plain, md);

        Object value = md.get(newStringKeyWithMarshaller("x-polyglotdb-leader"));
        assertNull(value, "no trailer for non-NLE errors");
    }

    @Test
    void nullLeaderIdDoesNotAttachTrailer() throws Exception {
        NotLeaderException nle = new NotLeaderException("no current leader", null);
        StorageException wrapped = new StorageException("put failed", nle);
        Metadata md = new Metadata();
        invokeAttach(wrapped, md);

        // Since leaderId is null, the helper must skip attaching the
        // trailer rather than emitting a null value.
        assertNull(md.get(newStringKeyWithMarshaller("x-polyglotdb-leader")));
    }

    // ---- reflection helpers (the static helper is private) ----

    private static void invokeAttach(Throwable t, Metadata md) throws Exception {
        Method m = KVStoreServiceImpl.class.getDeclaredMethod("maybeAttachLeaderHint",
                Throwable.class, Metadata.class);
        m.setAccessible(true);
        m.invoke(null, t, md);
    }

    private static Object readTrailerByName(Metadata md, String name) {
        Metadata.Key<String> key = newStringKeyWithMarshaller(name);
        return md.get(key);
    }

    private static Metadata.Key<String> newStringKeyWithMarshaller(String name) {
        return Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER);
    }
}
