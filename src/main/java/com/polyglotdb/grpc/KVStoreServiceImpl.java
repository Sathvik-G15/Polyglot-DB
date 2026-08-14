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
     * Walk the {@link Throwable#getCause()} chain looking for a
     * {@link com.polyglotdb.hybrid.NotLeaderException}; returns true if
     * one is found. Used by every RPC that maps NotLeaderException
     * onto {@code FAILED_PRECONDITION} with a leader-id trailer.
     *
     * <p>Architectural fix (Phase-3 surface 2.x): pre-fix, both
     * {@link #put} and {@link #delete} only inspected
     * {@link Throwable#getCause()} at depth 1, which is brittle when
     * the path is wrapped (any wrapper layer — a {@code CompletionException},
     * an executor wrapper, a future unwrapper — short-circuits the
     * depth-1 test and silently drops the leader hint). The walk on
     * the cause chain matches the {@link #maybeAttachLeaderHint(Throwable,
     * Metadata)} pattern that already lives here.
     */
    private static boolean isWrappedNotLeaderException(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof com.polyglotdb.hybrid.NotLeaderException) {
                return true;
            }
            if (c == c.getCause()) break;  // self-loop guard
        }
        return false;
    }

    /**
     * Walk the {@link com.polyglotdb.hybrid.NotLeaderException} chain
     * and attach the leader-id trailer when found. Used by the FAILED_PRECONDITION
     * branches of every RPC that maps a NotLeaderException.
     *
     * <p>Mirrors the pre-existing depth-1 walk, but uses the same chain-walk
     * pattern as {@link #isWrappedNotLeaderException} so any wrapper layer
     * (CompletionException, executor wrapper, future-unwrap) does not lose
     * the hint.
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
            if (t == t.getCause()) break;  // self-loop guard
        }
    }

    /**
     * Common mapping from any caught exception to a {@code FAILED_PRECONDITION}
     * NotLeaderException trailer (or {@code INTERNAL} otherwise). Used
     * by every read-side RPC (exists, clusterStatus, rangeScan, patternQuery)
     * so lease-loss redirect works on read paths, not just writes.
     */
    private static io.grpc.StatusRuntimeException mapExceptionForRpc(Throwable e, KVStore kvStore) {
        if (isWrappedNotLeaderException(e)) {
            Metadata trailers = new Metadata();
            maybeAttachLeaderHint(e, trailers);
            String leaderId = kvStore.currentLeaderId();
            String desc = "sticky-read redirected: not leader; currentLeader="
                + leaderId + "; " + e.getMessage();
            return io.grpc.Status.FAILED_PRECONDITION
                .withDescription(desc)
                .asRuntimeException(trailers);
        }
        return io.grpc.Status.INTERNAL
            .withDescription(e.getMessage() == null ? e.getClass().getName() : e.getMessage())
            .asRuntimeException();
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
            // Lease-loss: walk the cause chain (depth-N matching the helper below)
            // rather than depth-1 only — wrappers / interposers must not lose the hint.
            if (isWrappedNotLeaderException(e)) {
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
            // Walk the cause chain (not just depth-1) — the put path uses
            // the same helper to avoid losing the leader hint when the
            // exception is wrapped (e.g. by an executor or future unwrap).
            if (isWrappedNotLeaderException(e)) {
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
            responseObserver.onError(mapExceptionForRpc(e, kvStore));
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
            responseObserver.onError(mapExceptionForRpc(e, kvStore));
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
