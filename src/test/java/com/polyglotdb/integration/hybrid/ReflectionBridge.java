package com.polyglotdb.integration.hybrid;

import com.polyglotdb.KVStore;
import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.engine.EnginePersistenceContract;
import com.polyglotdb.engine.RocksDBEngine;
import com.polyglotdb.hybrid.HybridReplicationCoordinator;
import com.polyglotdb.network.PeerConnectionManager;
import com.polyglotdb.replication.ReplicationManagerImpl;
import com.polyglotdb.wal.WAL;

import java.lang.reflect.Field;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Read-only bridges from a {@link KVStore} instance to its private production
 * fields, for use <b>only</b> by integration tests under
 * {@code com.polyglotdb.integration.hybrid}.
 *
 * <p>This class never modifies the {@code KVStore}. Use the public API of
 * {@link KVStore} (and its package-private gates we expose in
 * {@link HybridClusterHarness}) rather than poking private fields directly.
 *
 * <p>The {@code --add-opens=java.base/java.lang=ALL-UNNAMED} in the surefire
 * configuration is sufficient for these reflective reads; we do not bypass
 * the module system.
 */
final class ReflectionBridge {

    private static final Class<?>[] FIELD_HOSTS = {
        KVStore.class,
    };

    private final KVStore store;
    private final ConcurrentHashMap<String, Field> fieldCache = new ConcurrentHashMap<>();

    ReflectionBridge(KVStore store) {
        this.store = store;
    }

    KVStore store() { return store; }

    private Field field(String name) {
        Field cached = fieldCache.get(name);
        if (cached != null) return cached;
        for (Class<?> host : FIELD_HOSTS) {
            try {
                Field f = host.getDeclaredField(name);
                f.setAccessible(true);
                Field prev = fieldCache.putIfAbsent(name, f);
                return prev != null ? prev : f;
            } catch (NoSuchFieldException ignore) {
            }
        }
        throw new IllegalStateException(
            "ReflectionBridge: no field '" + name + "' on any host");
    }

    @SuppressWarnings("unchecked")
    private <T> T read(String name, Class<T> type) {
        try {
            Object v = field(name).get(store);
            if (v == null) return null;
            if (!type.isInstance(v)) {
                throw new IllegalStateException(
                    "ReflectionBridge: field '" + name + "' is " +
                    v.getClass().getName() + ", not " + type.getName());
            }
            return (T) v;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(
                "ReflectionBridge: cannot access field '" + name + "'", e);
        }
    }

    LeaderElectionService leaderElectionService() {
        return read("leaderElectionService", LeaderElectionService.class);
    }

    HybridReplicationCoordinator hybridReplicationCoordinator() {
        return read("hybridReplicationCoordinator", HybridReplicationCoordinator.class);
    }

    ReplicationManagerImpl replicationManager() {
        return read("replicationManager", ReplicationManagerImpl.class);
    }

    PeerConnectionManager peerConnectionManager() {
        return read("peerConnectionManager", PeerConnectionManager.class);
    }

    WAL wal() {
        return read("wal", WAL.class);
    }

    RocksDBEngine primaryEngine() {
        return read("primaryEngine", RocksDBEngine.class);
    }

    EnginePersistenceContract enginePersistence() {
        return read("primaryEngine", EnginePersistenceContract.class);
    }
}