package com.polyglotdb.replication.log;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the Phase-6 {@link WALWatermark#clusterHas(long)} predicate.
 *
 * <p>The predicate is the read-side gate for sticky reads: it tells a
 * follower "this seq is in every replica's applied window". The test
 * matrix covers:
 *  - local durability
 *  - peer observability after registration
 *  - the unobserved-peer (silent follower) case
 *
 * <p>Note: clusterHas's contract requires peers to be CONFIGURED via
 * {@link WALWatermark#addConfiguredPeer(String)}. An empty configured
 * set means "single-instance mode" (no peer checks); a freshly
 * registered peer is treated as far-behind until it reports.
 */
public class WALWatermarkClusterHasTest {

    @Test
    public void clusterHas_noConfiguredPeers_returnsTrueOnSingleInstance() {
        // Empty peer registry = no cluster check; locally durable wins.
        WALWatermark w = new WALWatermark();
        w.setMyAppliedSeq(10L);
        assertThat(w.clusterHas(5L)).isTrue();
        assertThat(w.clusterHas(10L)).isTrue();
    }

    @Test
    public void clusterHas_configuredPeerPresentButSilent_returnsFalseUntilReported() {
        // A configured peer that has NOT reported must drive clusterHas
        // to return false — clients must redirect to the leader because
        // we cannot prove the peer has the data.
        WALWatermark w = new WALWatermark();
        w.setMyAppliedSeq(20L);
        w.addConfiguredPeer("peerA");
        // peerA never reports; clusterHas(15) must fail.
        assertThat(w.clusterHas(15L)).isFalse();
        // Once peerA reports its own seq, that seq is convergent.
        w.observed("peerA", 20L);
        assertThat(w.clusterHas(15L)).isTrue();
        assertThat(w.clusterHas(20L)).isTrue();
    }

    @Test
    public void clusterHas_onePeerLagging_returnsFalseForLag() {
        WALWatermark w = new WALWatermark();
        w.setMyAppliedSeq(20L);
        w.addConfiguredPeer("peerA");
        w.addConfiguredPeer("peerB");
        w.observed("peerA", 20L);
        w.observed("peerB", 5L);
        // 20 is not converged because peerB only has 5
        assertThat(w.clusterHas(20L)).isFalse();
        // 5 IS converged (every peer is >= 5)
        assertThat(w.clusterHas(5L)).isTrue();
        // 6..19 not converged (peerB < these)
        assertThat(w.clusterHas(6L)).isFalse();
        assertThat(w.clusterHas(19L)).isFalse();
    }

    @Test
    public void clusterHas_peerCatchesUp_returnsTrue() {
        WALWatermark w = new WALWatermark();
        w.setMyAppliedSeq(15L);
        w.addConfiguredPeer("peerA");
        w.observed("peerA", 10L);
        // 10 should be converged, but above that no.
        assertThat(w.clusterHas(10L)).isTrue();
        assertThat(w.clusterHas(11L)).isFalse();

        // Catch-up: now seq=11 is durably on every replica
        w.observed("peerA", 15L);
        assertThat(w.clusterHas(11L)).isTrue();
        assertThat(w.clusterHas(15L)).isTrue();
    }

    @Test
    public void clusterHas_seqAboveMyApplied_returnsFalse() {
        WALWatermark w = new WALWatermark();
        w.setMyAppliedSeq(50L);
        w.addConfiguredPeer("peerA");
        w.observed("peerA", 100L); // peer is ahead (unusual but legal)
        assertThat(w.clusterHas(51L)).isFalse();
        assertThat(w.clusterHas(99L)).isFalse();
    }

    @Test
    public void clusterHas_removePeerAllowsConvergenceWhenPeerDies() {
        WALWatermark w = new WALWatermark();
        w.setMyAppliedSeq(50L);
        w.addConfiguredPeer("peerA");
        w.observed("peerA", 30L);
        // 30 is converged; above that — peerA is "behind" (still at 30).
        assertThat(w.clusterHas(30L)).isTrue();
        assertThat(w.clusterHas(40L)).isFalse();
        // Operator declares peerA dead; cluster can now converge.
        w.removePeer("peerA");
        assertThat(w.clusterHas(40L)).isTrue();
        assertThat(w.clusterHas(50L)).isTrue();
    }

    @Test
    public void clusterHas_originAndBelow_alwaysConverged() {
        WALWatermark w = new WALWatermark();
        w.addConfiguredPeer("peerA");
        // Empty state still converges at the origin.
        assertThat(w.clusterHas(0L)).isTrue();
    }
}
