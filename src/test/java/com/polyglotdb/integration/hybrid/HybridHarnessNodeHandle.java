package com.polyglotdb.integration.hybrid;

import com.polyglotdb.KVStore;
import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.control.LeaderElectionService;
import com.polyglotdb.hybrid.HybridReplicationCoordinator;
import com.polyglotdb.network.PeerConnectionManager;
import com.polyglotdb.replication.ReplicationManagerImpl;

import java.nio.file.Path;

final class HybridHarnessNodeHandle implements AutoCloseable {

    private final String nodeId;
    private final KVStore store;
    private final LeaderElectionService leader;
    private final HybridReplicationCoordinator hybridCoordinator;
    private final ReplicationManagerImpl replicationManager;
    private final PeerConnectionManager peerConnectionManager;
    private final ControlPlaneConfig cachedControlConfig;
    private final int cachedHttpPort;
    private final Path cachedDataDir;
    private final com.polyglotdb.engine.EnginePersistenceContract enginePersistence;

    boolean closed = false;

    HybridHarnessNodeHandle(
            String nodeId,
            KVStore store,
            LeaderElectionService leader,
            HybridReplicationCoordinator hybridCoordinator,
            ReplicationManagerImpl replicationManager,
            PeerConnectionManager peerConnectionManager,
            ControlPlaneConfig cachedControlConfig,
            int cachedHttpPort,
            Path cachedDataDir,
            com.polyglotdb.engine.EnginePersistenceContract enginePersistence) {
        this.nodeId = nodeId;
        this.store = store;
        this.leader = leader;
        this.hybridCoordinator = hybridCoordinator;
        this.replicationManager = replicationManager;
        this.peerConnectionManager = peerConnectionManager;
        this.cachedControlConfig = cachedControlConfig;
        this.cachedHttpPort = cachedHttpPort;
        this.cachedDataDir = cachedDataDir;
        this.enginePersistence = enginePersistence;
    }

    String nodeId()                         { return nodeId; }
    KVStore store()                         { return store; }
    LeaderElectionService leader()          { return leader; }
    HybridReplicationCoordinator hybridCoordinator() { return hybridCoordinator; }
    ReplicationManagerImpl replicationManager()      { return replicationManager; }
    PeerConnectionManager peerConnectionManager()    { return peerConnectionManager; }
    ControlPlaneConfig cachedControlConfig()        { return cachedControlConfig; }
    int cachedHttpPort()                             { return cachedHttpPort; }
    Path cachedDataDir()                             { return cachedDataDir; }
    com.polyglotdb.engine.EnginePersistenceContract enginePersistence() { return enginePersistence; }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        try { store.close(); } catch (Exception e) { /* ignore */ }
    }
}