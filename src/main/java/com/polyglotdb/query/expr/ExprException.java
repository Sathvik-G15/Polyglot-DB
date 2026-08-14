package com.polyglotdb.query.expr;

/**
 * Cross-cutting runtime exception for the Phase-3.5 Filter DSL.
 *
 * <p>Throwing paths span lexer (source cap, malformed tokens), parser
 * (depth cap, malformed grammar, type mismatch on identifiers vs literals),
 * compile (unknown identifier whitelist), and evaluator (the
 * {@code value_as_string} gate). All paths map to gRPC
 * {@code Status.INVALID_ARGUMENT} at the {@code QueryServiceImpl} catch
 * boundary, with the {@link Kind} code prefixed into the description so the
 * client can distinguish filter errors from downstream errors.
 *
 * <p>RuntimeException-derived so the {@link ExprCompiler} can throw it
 * without forcing caller code to declare checked-exception noise. The
 * contract documented in docs/phase-3.5-filter-dsl.md requires the message
 * prefix {@code "filter: <Kind>: …"}.
 */
public final class ExprException extends RuntimeException {

    /**
     * Categorises the failure surface.
     *
     * <p>Mappings per spec (phase-3.5-filter-dsl.md "Error surface"):
     * <ul>
     *   <li>{@link #INVALID_ARGUMENT} — source > 8 KiB, unterminated string,
     *       AST depth > 256, malformed LHS / dangling op / missing paren.</li>
     *   <li>{@link #UNKNOWN_FIELD} — identifier not in the whitelist, e.g.
     *       {@code nope == "x"}. Raised at evaluate-time per spec.</li>
     *   <li>{@link #UNKNOWN_OP} — malformed AND without LHS or similar.</li>
     *   <li>{@link #TYPE_MISMATCH} — identifier vs literal type disagreed,
     *       e.g. {@code key == 42} or {@code seq == "x"}.</li>
     *   <li>{@link #EVAL_GATE_VIOLATION} — expression references
     *       {@code value_as_string} and the request did not certify
     *       {@code value_is_utf8}.</li>
     * </ul>
     */
    public enum Kind {
        INVALID_ARGUMENT,
        UNKNOWN_FIELD,
        UNKNOWN_OP,
        TYPE_MISMATCH,
        EVAL_GATE_VIOLATION
    }

    private final Kind kind;

    public ExprException(Kind kind, String message) {
        super("filter: " + kind + ": " + message);
        this.kind = kind;
    }

    public ExprException(Kind kind, String message, Throwable cause) {
        super("filter: " + kind + ": " + message, cause);
        this.kind = kind;
    }

    public Kind kind() {
        return kind;
    }
}
