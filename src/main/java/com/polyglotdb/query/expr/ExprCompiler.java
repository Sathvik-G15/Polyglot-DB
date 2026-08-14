package com.polyglotdb.query.expr;

import java.util.LinkedHashMap;
import java.util.Map;

import com.polyglotdb.query.expr.ExprAST.Node;

/**
 * Public compilation entry-point for the Phase-3.5 Filter DSL.
 *
 * <p>{@link #compile(String)} turns a filter source into an immutable,
 * thread-safe {@link CompiledExpression}. A blank/absent source returns a
 * {@code CompiledExpression} whose {@code root()} is {@code null} — the
 * all-rows pass-through identity. The caller applies it per-row via
 * {@link ExprEvaluator#evaluate}.
 *
 * <p>Compilation cost is amortised by a synchronized LRU cache bounded to
 * {@link #MAX_CACHE_SIZE} immediately. The cache is shared across handlers
 * and across threads: {@link #compile} synchronises on the same monitor that
 * {@link QueryServiceImpl} uses for its {@code compileFilter} helper-derived
 * lookup, so filter compilation costs at most one hash hit after first use.
 *
 * <p>Cache keys are the raw source text. Because the {@code value_is_utf8}
 * gate is evaluated at run-time (not compile-time), the cached AST is
 * independent of that flag, so no separate cache entries are needed per flag
 * state.
 */
public final class ExprCompiler {

    /** Bounded LRU capacity. Eldest entries are evicted on insertion. */
    public static final int MAX_CACHE_SIZE = 256;

    private static final Map<String, CompiledExpression> CACHE =
        new LRUCache<>(MAX_CACHE_SIZE);

    private ExprCompiler() {
        // Namespace only.
    }

    /**
     * LRU {@link LinkedHashMap} guarded by the class monitor. Eldest-entry
     * eviction keeps memory constant no matter how many distinct bad-sources
     * arrive.
     */
    private static final class LRUCache<K, V> extends LinkedHashMap<K, V> {
        private final int maxSize;

        LRUCache(int maxSize) {
            super(16, 0.75f, true);
            this.maxSize = maxSize;
        }

        @Override
        protected boolean removeEldestEntry(Map.Entry<K, V> eldest) {
            return size() > maxSize;
        }
    }

    /**
     * Immutable compile result. A {@code null} {@link #root()} denotes the
     * identity (blank/absent filter source) and is treated as always-true by
     * the evaluator. {@link #referencesValueAsString()} is computed once at
     * compile time so the evaluator can inspect the gate flag cheaply.
     */
    public record CompiledExpression(Node root, boolean referencesValueAsString) {

        private static final CompiledExpression IDENTITY =
                new CompiledExpression(null, false);

        static CompiledExpression identity() {
            return IDENTITY;
        }
    }

    /**
     * Compile {@code source}, returning a cached {@link CompiledExpression}.
     * Blank/absent sources return the shared identity instance.
     */
    public static CompiledExpression compile(String source) {
        if (source == null || source.isBlank()) {
            return CompiledExpression.identity();
        }
        synchronized (CACHE) {
            CompiledExpression cached = CACHE.get(source);
            if (cached != null) {
                return cached;
            }
            Node root = ExprParser.parse(source);
            CompiledExpression built = new CompiledExpression(
                    root, root.referencesValueAsString());
            CACHE.put(source, built);
            return built;
        }
    }
}