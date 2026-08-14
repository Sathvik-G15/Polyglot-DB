package com.polyglotdb.grpc;

import com.google.protobuf.ByteString;
import com.polyglotdb.KVStore;
import com.polyglotdb.engine.scan.EngineScanIterator;
import com.polyglotdb.query.expr.ExprCompiler;
import com.polyglotdb.query.expr.ExprEvaluator;
import com.polyglotdb.query.expr.ExprException;

import io.grpc.stub.StreamObserver;

/**
 * Phase-3 query surface — {@code RangeScan} and {@code PatternQuery}.
 *
 * <p>Both RPCs return {@code stream KeyValueEntry} and share the same
 * underlying engine-agnostic walker: {@link EngineScanIterator}. The
 * walker reads from {@link com.polyglotdb.wal.WAL#readFrom(long)} which
 * is itself authoritative for every committed write.
 *
 * <p>Hybrid-model contract:
 *
 * <ul>
 *   <li><b>Eventual consistency.</b> The iterator is bound to the WAL
 *       snapshot at construction time. Concurrent commits after the RPC
 *       started are not observed.</li>
 *   <li><b>No linearizable reads.</b> No read quorum, no leader-only mode,
 *       no LINEARIZABLE / FOLLOWER_SAFE flags — by design.</li>
 *   <li><b>Read-your-writes implied.</b> Because the WAL is the source
 *       of truth, a write that successfully returned to the caller is
 *       always visible to a subsequent iterator.</li>
 * </ul>
 *
 * <p>Phase-3.5's Filter DSL attaches a {@code FilterExpr} at field 10 on
 * both requests. {@link #compileFilter} resolves the source into a cached
 * {@link ExprCompiler.CompiledExpression} at the entry boundary (before
 * opening the iterator) so a malformed filter fails the RPC on open
 * rather than mid-stream; per-row evaluation is applied inside the
 * iterator loop and never extends the iteration range.
 *
 * <p>This class is intentionally <b>not</b> a {@link
 * io.grpc.BindableService}. It exposes {@code rangeScan(...)} and
 * {@code patternQuery(...)} as plain methods; the main registration in
 * {@link KVStoreServiceImpl} delegates here for those two RPCs only, so
 * we never end up with two competing {@code ServerServiceDefinition}s
 * for the same gRPC service.
 */
public class QueryServiceImpl {

    private final KVStore kvStore;

    public QueryServiceImpl(KVStore kvStore) {
        this.kvStore = kvStore;
    }

    /**
     * Stream every {@code (key,value)} in the lexicographic range
     * {@code [start_key, end_key]} (inclusive by default, exclusive if
     * {@code exclusive_end} is set). Bind to the WAL snapshot at the
     * start of the call. Tombstones are filtered out — only live PUTs
     * are emitted.
     *
     * <p>Phase-3.5: when {@code filter_expr} is present and non-blank,
     * each row is evaluated against the compiled expression; rows that
     * do not match are dropped before going on the wire. The filter can
     * only narrow the result — it never extends the iteration range.
     */
    public void rangeScan(RangeScanRequest request,
                          StreamObserver<KeyValueEntry> responseObserver) {
        final ExprCompiler.CompiledExpression filter;
        final boolean valueIsUtf8;
        try {
            FilterExpr fe = request.getFilterExpr();
            valueIsUtf8 = fe != null && fe.getValueIsUtf8();
            filter = compileFilter(fe);
        } catch (ExprException e) {
            // Entry-boundary catch: a malformed filter must fail the RPC
            // on open with INVALID_ARGUMENT, not surface mid-stream.
            responseObserver.onError(
                io.grpc.Status.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .asRuntimeException());
            return;
        }
        try (EngineScanIterator it =
                EngineScanIterator.overRange(
                    kvStore.getWal(),
                    request.getStartKey(),
                    request.getEndKey().isEmpty() ? null : request.getEndKey(),
                    request.getExclusiveEnd(),
                    null)) {
            while (it.hasNext()) {
                EngineScanIterator.ScanRow row = it.next();
                if (!passesFilter(filter, row, valueIsUtf8)) {
                    continue;
                }
                KeyValueEntry entry = KeyValueEntry.newBuilder()
                    .setKey(row.key)
                    .setValue(row.value == null
                        ? ByteString.EMPTY
                        : ByteString.copyFrom(row.value))
                    .setSeq(row.seq)
                    .build();
                responseObserver.onNext(entry);
            }
            responseObserver.onCompleted();
        } catch (ExprException e) {
            // Evaluate-time failure (notably EVAL_GATE_VIOLATION). Map
            // to INVALID_ARGUMENT so the caller sees a filter error.
            responseObserver.onError(
                io.grpc.Status.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .asRuntimeException());
        } catch (Exception e) {
            // Architectural fix: lease-loss errors during a scan must
            // redirect to the leader, not surface as INTERNAL errors.
            // Walks the cause chain (KVStoreServiceImpl.isWrappedNotLeaderException
            // semantic shared) to surface FAILED_PRECONDITION with the
            // x-polyglotdb-leader trailer.
            responseObserver.onError(mapResultException(e));
        }
    }

    /**
     * Compile {@code FilterExpr.expr} into a cached {@link CompiledExpression}.
     * Blank/absent source returns the identity (all-rows pass-through).
     * Runs under the same monitor used by {@link ExprCompiler#compile} so
     * the lookup amortises to one hash hit after first use.
     */
    private static ExprCompiler.CompiledExpression compileFilter(FilterExpr fe) {
        if (fe == null || fe.getExpr() == null || fe.getExpr().isEmpty()) {
            return ExprCompiler.compile(null);
        }
        return ExprCompiler.compile(fe.getExpr());
    }

    /**
     * Apply the compiled filter to a scan row. Returns {@code true} for
     * the identity (blank source). Evaluate-time {@link ExprException}
     * (e.g. the {@code value_as_string} gate violation) propagates to the
     * caller, which owns the boundary mapping.
     */
    private static boolean passesFilter(ExprCompiler.CompiledExpression filter,
                                        EngineScanIterator.ScanRow row,
                                        boolean valueIsUtf8) {
        if (filter.root() == null) {
            return true;
        }
        ExprEvaluator.ExprRow ctx = ExprEvaluator.ExprRow.of(
            row.key, row.value, row.seq, valueIsUtf8);
        return ExprEvaluator.evaluate(filter, ctx);
    }

    /**
     * Mirror of {@code KVStoreServiceImpl}'s cause-chain mapping.
     * Lives in this class so the package-private helpers do not leak
     * across classes unnecessarily.
     */
    private static io.grpc.StatusRuntimeException mapResultException(Throwable e) {
        for (Throwable c = e; c != null; c = c.getCause()) {
            if (c instanceof com.polyglotdb.hybrid.NotLeaderException) {
                com.polyglotdb.hybrid.NotLeaderException nle =
                    (com.polyglotdb.hybrid.NotLeaderException) c;
                io.grpc.Metadata trailers = new io.grpc.Metadata();
                if (nle.leaderId() != null) {
                    trailers.put(
                        io.grpc.Metadata.Key.of(
                            "x-polyglotdb-leader",
                            io.grpc.Metadata.ASCII_STRING_MARSHALLER),
                        nle.leaderId());
                }
                return io.grpc.Status.FAILED_PRECONDITION
                    .withDescription("scanner-not-leader: " + nle.getMessage())
                    .asRuntimeException(trailers);
            }
            if (c == c.getCause()) break;  // self-loop guard
        }
        return io.grpc.Status.INTERNAL
            .withDescription(e.getMessage() == null ? e.getClass().getName() : e.getMessage())
            .asRuntimeException();
    }

    /**
     * Stream every {@code (key,value)} matching the supplied glob pattern.
     * Empty / blank patterns yield an {@code INVALID_ARGUMENT} before any
     * entry is sent.
     *
     * <p>Phase-3.5: the filter runs AFTER the glob match, on the
     * candidates. A filter naming keys not in the glob result is correctly
     * empty. The filter never extends the glob result set.
     */
    public void patternQuery(PatternQueryRequest request,
                             StreamObserver<KeyValueEntry> responseObserver) {
        if (request.getGlob() == null || request.getGlob().isEmpty()) {
            responseObserver.onError(
                io.grpc.Status.INVALID_ARGUMENT
                    .withDescription("glob pattern must be non-empty")
                    .asRuntimeException());
            return;
        }
        final ExprCompiler.CompiledExpression filter;
        final boolean valueIsUtf8;
        try {
            FilterExpr fe = request.getFilterExpr();
            valueIsUtf8 = fe != null && fe.getValueIsUtf8();
            filter = compileFilter(fe);
        } catch (ExprException e) {
            responseObserver.onError(
                io.grpc.Status.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .asRuntimeException());
            return;
        }
        int limit = request.getLimit() > 0 ? request.getLimit() : Integer.MAX_VALUE;
        try (EngineScanIterator it =
                EngineScanIterator.overGlob(kvStore.getWal(), request.getGlob(), null)) {
            int emitted = 0;
            while (it.hasNext() && emitted < limit) {
                EngineScanIterator.ScanRow row = it.next();
                if (!passesFilter(filter, row, valueIsUtf8)) {
                    continue;
                }
                KeyValueEntry entry = KeyValueEntry.newBuilder()
                    .setKey(row.key)
                    .setValue(row.value == null
                        ? ByteString.EMPTY
                        : ByteString.copyFrom(row.value))
                    .setSeq(row.seq)
                    .build();
                responseObserver.onNext(entry);
                emitted++;
            }
            responseObserver.onCompleted();
        } catch (ExprException e) {
            responseObserver.onError(
                io.grpc.Status.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .asRuntimeException());
        } catch (Exception e) {
            responseObserver.onError(mapResultException(e));
        }
    }
}
