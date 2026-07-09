package com.polyglotdb.control;

/**
 * Network address information for a single cluster peer.
 *
 * <p>Used by {@link ControlPlaneConfig} to describe all members of the
 * control-plane Raft group.
 *
 * @param nodeId the unique identifier for this peer (must match {@code getId()} in Raft)
 * @param host   the hostname or IP address
 * @param port   the port on which the control-plane Raft server listens
 */
public record PeerInfo(String nodeId, String host, int port) {

    public PeerInfo {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId cannot be null or blank");
        }
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host cannot be null or blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be between 1 and 65535, got: " + port);
        }
    }

    /** Returns the socket address string suitable for RaftPeer address resolution. */
    public String address() {
        return host + ":" + port;
    }
}