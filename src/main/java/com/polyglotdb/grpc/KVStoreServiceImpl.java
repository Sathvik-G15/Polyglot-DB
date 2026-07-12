package com.polyglotdb.grpc;

import com.polyglotdb.KVStore;
import com.google.protobuf.ByteString;
import io.grpc.Metadata;
import io.grpc.stub.StreamObserver;

/**
 * Phase-3 RPC service binder.
 *
 * <p>This class is the single {@link io.grpc.BindableService} for the
 * {@code polyglotdb.KVStore} gRPC service. It owns <i>all</i> eight
 * Phase-1 + Phase-3 RPCs (Put, Get, Delete, Exists, ClusterStatus,
 * RangeScan, PatternQuery, Subscribe). Streaming RPCs delegate to
 * internal helpers ({@link QueryServiceImpl}, {@link
 * SubscriptionServiceImpl}) so we avoid the "two bound services for
 * the same service name" registry collision that gRPC exhibits when
 * multiple {@code BindableService}s extend the same {@code
 * KVStoreImplBase}.
 *
 * <p>Hybrid-model contract (Phase-3): all reads are eventually
 * consistent. No {@code LINEARIZABLE} / {@code FOLLOWER_SAFE}
 * consistency flags exist. Writes routed through
 * {@link KVStore} carry the lease-gating, fencing-epoch and
 * {@code markLocalAndPush} semantics when the store was opened in
 * hybrid mode.
 */
public class KVStoreServiceImpl extends KVStoreGrpc.KVStoreImplBase {

    /**
     * Trailer metadata key used to advertise the current leader when a
     * write is rejected because the local node does not hold the lease.
     * The trailer lets callers redirect transparently without the error
     * becoming opaque.
     */
    private static final Metadata.Key<String> LEADER_HINT_KEY =
        Metadata.Key.of("x-polyglotdb-leader", Metadata.ASCII_STRING_MARSHALLER);

    private final KVStore kvStore;
    private final QueryServiceImpl queryDelegate;
    private final SubscriptionServiceImpl subscriptionDelegate;

    public KVStoreServiceImpl(KVStore kvStore) {
        this.kvStore = kvStore;
        this.queryDelegate         = new QueryServiceImpl(kvStore);
        this.subscriptionDelegate   = new SubscriptionServiceImpl(kvStore);
    }

    // ------ lease-aware write helpers ------

    /**
     * Pull the {@code leaderId} out of a {@link
     * com.polyglotdb.hybrid.NotLeaderException} by unwrapping the
     * {@code StorageException} that {@link KVStore#put(String, byte[])}
     * wraps it in. When the error is a {@code NotLeaderException} the
     * trailer metadata is enriched with the leader hint.
     */
    private static void maybeAttachLeaderHint(Throwable cause, Metadata trailers) {
        if (trailers == null) return;
        for (Throwable t = cause; t != null; t = t.getCause()) {
            if (t instanceof com.polyglotdb.hybrid.NotLeaderException nle) {
                if (nle.leaderId() != null) {
                    trailers.put(LEADER_HINT_KEY, nle.leaderId());
                }
                return;
            }
        }
    }

    // ----- Phase-1 RPCs -----

    @Override
    public void put(PutRequest request,
                    StreamObserver<PutResponse> responseObserver) {
        try {
            kvStore.put(request.getKey(), request.getValue().toByteArray());
            responseObserver.onNext(
                PutResponse.newBuilder().setSuccess(true).build()
            );
            responseObserver.onCompleted();
        } catch (Exception e) {
            // Lease-loss errors carry a leader hint as a trailer so the
            // client can redirect. Other errors map to a generic failure.
            if (e instanceof com.polyglotdb.core.StorageException
                    && e.getCause() instanceof com.polyglotdb.hybrid.NotLeaderException) {
                Metadata trailers = new Metadata();
                maybeAttachLeaderHint(e, trailers);
                responseObserver.onError(
                    io.grpc.Status.FAILED_PRECONDITION
                        .withDescription(e.getMessage())
                        .asRuntimeException(trailers));
                return;
            }
            responseObserver.onNext(
                PutResponse.newBuilder()
                    .setSuccess(false)
                    .setError(e.getMessage())
                    .build()
            );
            responseObserver.onCompleted();
        }
    }

    @Override
    public void get(GetRequest request,
                    StreamObserver<GetResponse> responseObserver) {
        try {
            // Phase-6 sticky-read: when the caller supplies a
            // last-acked seq, decide what to do based on the cluster
            // watermark. clusterHas() requires every configured peer
            // plus this node to have observed seq durably.
            long lastAck = request.getLastAckSeq();
            if (lastAck > 0L) {
                com.polyglotdb.replication.log.WALWatermark watermark =
                    kvStore.getWalWatermark();
                if (watermark != null && !watermark.clusterHas(lastAck)) {
                    // Cluster has not converged past this seq on this
                    // replica. Redirect the client to the current leader
                    // so the read lands on a node that definitely has
                    // it. Fall back to a generic error if we don't know
                    // the leader id (single-node or in-transition).
                    Metadata trailers = new Metadata();
                    String leaderId = kvStore.currentLeaderId();
                    if (leaderId != null) {
                        trailers.put(LEADER_HINT_KEY, leaderId);
                    }
                    responseObserver.onError(
                        io.grpc.Status.FAILED_PRECONDITION
                            .withDescription(
                                "sticky-read redirected: cluster has not "
                                + "converged up to seq=" + lastAck
                                + " on this replica; retry on leader")
                            .asRuntimeException(trailers));
                    return;
                }
            }
            byte[] value = kvStore.get(request.getKey());
            if (value != null) {
                responseObserver.onNext(
                    GetResponse.newBuilder()
                        .setFound(true)
                        .setValue(ByteString.copyFrom(value))
                        .build()
                );
            } else {
                responseObserver.onNext(
                    GetResponse.newBuilder()
                        .setFound(false)
                        .build()
                );
            }
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                io.grpc.Status.INTERNAL
                    .withDescription(e.getMessage())
                    .asRuntimeException()
            );
        }
    }

    @Override
    public void delete(DeleteRequest request,
                       StreamObserver<DeleteResponse> responseObserver) {
        try {
            kvStore.delete(request.getKey());
            responseObserver.onNext(
                DeleteResponse.newBuilder().setSuccess(true).build()
            );
            responseObserver.onCompleted();
        } catch (Exception e) {
            if (e.getCause() instanceof com.polyglotdb.hybrid.NotLeaderException) {
                Metadata trailers = new Metadata();
                maybeAttachLeaderHint(e, trailers);
                responseObserver.onError(
                    io.grpc.Status.FAILED_PRECONDITION
                        .withDescription(e.getMessage())
                        .asRuntimeException(trailers));
                return;
            }
            responseObserver.onNext(
                DeleteResponse.newBuilder().setSuccess(false).build()
            );
            responseObserver.onCompleted();
        }
    }

    // ----- Phase-3 unary RPCs -----

    /**
     * Phase-3 {@code Exists} RPC. Walks {@link KVStore#exists} which
     * consults {@code WALIndex} first (read-your-writes) then the
     * primary engine.
     */
    @Override
    public void exists(ExistsRequest request,
                       StreamObserver<ExistsResponse> responseObserver) {
        try {
            boolean present = kvStore.exists(request.getKey());
            responseObserver.onNext(
                ExistsResponse.newBuilder().setExists(present).build()
            );
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                io.grpc.Status.INTERNAL
                    .withDescription(e.getMessage())
                    .asRuntimeException()
            );
        }
    }

    /**
     * Phase-3 {@code ClusterStatus} RPC. Returns
     * {@code {leaderId, term, localAppliedSeq, meshLag, epoch,
     * replicationState}}. Safe in both hybrid and non-hybrid configurations.
     */
    @Override
    public void clusterStatus(ClusterStatusRequest request,
                              StreamObserver<ClusterStatusResponse> responseObserver) {
        try {
            responseObserver.onNext(kvStore.clusterStatus());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                io.grpc.Status.INTERNAL
                    .withDescription(e.getMessage())
                    .asRuntimeException()
            );
        }
    }

    // ----- Phase-3 streaming RPCs -----

    @Override
    public void rangeScan(RangeScanRequest request,
                          StreamObserver<KeyValueEntry> responseObserver) {
        queryDelegate.rangeScan(request, responseObserver);
    }

    @Override
    public void patternQuery(PatternQueryRequest request,
                             StreamObserver<KeyValueEntry> responseObserver) {
        queryDelegate.patternQuery(request, responseObserver);
    }

    @Override
    public void subscribe(SubscribeRequest request,
                          StreamObserver<SubscribeEvent> responseObserver) {
        subscriptionDelegate.subscribe(request, responseObserver);
    }
}
