package com.polyglotdb.hybrid;

import com.polyglotdb.control.ControlPlaneConfig;
import com.polyglotdb.replication.ReplicationConfig;
import java.util.Objects;

public final class HybridConfig {

    private final ControlPlaneConfig controlPlaneConfig;
    private final ReplicationConfig replicationConfig;

    public HybridConfig(ControlPlaneConfig controlPlaneConfig,
                        ReplicationConfig replicationConfig) {
        this.controlPlaneConfig = Objects.requireNonNull(controlPlaneConfig);
        this.replicationConfig  = Objects.requireNonNull(replicationConfig);
    }

    public ControlPlaneConfig controlPlaneConfig() {
        return controlPlaneConfig;
    }

    public ReplicationConfig replicationConfig() {
        return replicationConfig;
    }
}