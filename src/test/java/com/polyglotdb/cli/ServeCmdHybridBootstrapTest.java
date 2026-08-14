package com.polyglotdb.cli;

import com.polyglotdb.KVStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end smoke test for {@link ServeCmd}'s hybrid-mode bootstrap.
 *
 * <p>Drives the {@code openStore} path through {@link KVStore.Builder#hybridReplication}
 * without starting a real network or running {@link ServeCmd#run} (which blocks
 * on {@code Thread.currentThread().join()}). Confirms the wired-up
 * {@link KVStore} opens cleanly when the hybrid properties file is well-formed
 * and surfaces precise errors when it is not.
 */
class ServeCmdHybridBootstrapTest {

    @TempDir
    Path tempDir;

    @Test
    void hybridRequiresConfigPath() {
        ServeCmd.Args args = new ServeCmd.Args(
            0, tempDir, 0, /*hybridMode=*/true, /*hybridConfigPath=*/null);
        assertThrows(IllegalStateException.class, () -> invokeOpenStore(args));
    }

    @Test
    void hybridWithValidConfigOpensStore() throws Exception {
        Path dataDir = tempDir.resolve("data");
        Path conf    = tempDir.resolve("hybrid.conf");
        Files.createDirectories(dataDir);
        Files.writeString(conf, """
            node.id = node1
            node.http.port = 8080
            node.data.dir = %s
            cluster.nodes = node1,node2
            node1.url = http://127.0.0.1:8080
            node2.url = http://127.0.0.1:8081
            ratis.peers = node1:127.0.0.1:9300,node2:127.0.0.1:9301
            """.formatted(dataDir.toString().replace("\\", "/")));

        ServeCmd.Args args = new ServeCmd.Args(
            0, dataDir, 0, /*hybridMode=*/true, /*hybridConfigPath=*/conf);

        try (KVStore store = invokeOpenStore(args)) {
            assertNotNull(store);
            // Cluster.Status should be observable without holding leadership.
            var status = store.clusterStatus();
            assertNotNull(status);
            assertNotNull(status.getReplicationState());
        }
    }

    @Test
    void hybridWithMissingConfigFileSurfacesError() {
        ServeCmd.Args args = new ServeCmd.Args(
            0, tempDir, 0, /*hybridMode=*/true,
            /*hybridConfigPath=*/tempDir.resolve("nope.conf"));
        assertThrows(IllegalArgumentException.class, () -> invokeOpenStore(args));
    }

    @Test
    void hybridWithMalformedRatisPeersSurfacesError() throws Exception {
        Path dataDir = tempDir.resolve("data2");
        Path conf    = tempDir.resolve("bad.conf");
        Files.createDirectories(dataDir);
        Files.writeString(conf, """
            node.id = node1
            node.http.port = 8080
            node.data.dir = %s
            cluster.nodes = node1
            node1.url = http://127.0.0.1:8080
            ratis.peers = not-a-valid-entry
            """.formatted(dataDir.toString().replace("\\", "/")));

        ServeCmd.Args args = new ServeCmd.Args(
            0, dataDir, 0, /*hybridMode=*/true, /*hybridConfigPath=*/conf);
        assertThrows(IllegalArgumentException.class, () -> invokeOpenStore(args));
    }

    /**
     * Reflectively invoke the package-private {@code openStore} so this
     * test exercises the same wiring as {@link ServeCmd#run}.
     */
    private static KVStore invokeOpenStore(ServeCmd.Args args) {
        try {
            java.lang.reflect.Method m = ServeCmd.class.getDeclaredMethod(
                "openStore", ServeCmd.Args.class);
            m.setAccessible(true);
            return (KVStore) m.invoke(null, args);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            Throwable cause = ite.getCause();
            if (cause instanceof RuntimeException re) throw re;
            if (cause instanceof Error err) throw err;
            throw new RuntimeException(cause);
        } catch (ReflectiveOperationException roe) {
            throw new RuntimeException(roe);
        }
    }
}
