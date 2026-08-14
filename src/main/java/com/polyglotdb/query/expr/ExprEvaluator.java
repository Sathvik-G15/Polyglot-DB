package com.polyglotdb.query.expr;

import com.polyglotdb.query.expr.ExprAST.Cmp;
import com.polyglotdb.query.expr.ExprAST.Node;

/**
 * Row-wise evaluator for the Phase-3.5 Filter DSL.
 *
 * <p>Walks the AST produced by {@link ExprCompiler#compile}. It is invoked
 * inside the existing {@code EngineScanIterator} loop, so it performs no disk
 * seeks, no parallelism, and no out-of-band reads. Evaluation is strictly
 * better than O(AST) per row and short-circuits {@code OR} / {@code AND}.
 *
 * <p>The {@code value_as_string} gate is enforced here: when a comparison
 * reaches a {@link Cmp.Field#VALUE_AS_STRING} operand and the caller did not
 * certify {@code ExprRow#valueIsUtf8}, the evaluator throws
 * {@link ExprException.Kind#EVAL_GATE_VIOLATION}. The decode therefore happens
 * only when the caller has attested the payload is UTF-8.
 */
public final class ExprEvaluator {

    /**
     * Immutable row context passed to {@link #evaluate(ExprCompiler.
     * CompiledExpression, ExprRow)}. Carries everything the evaluator needs
     * and mirrors the proto {@code FilterExpr} plus the scan row.
     */
    public record ExprRow(String key, byte[] value, long seq, boolean valueIsUtf8) {
        public static ExprRow of(String key, byte[] value, long seq, boolean valueIsUtf8) {
            return new ExprRow(key, value, seq, valueIsUtf8);
        }
    }

    private ExprEvaluator() {
        // Namespace only.
    }

    /**
     * Evaluate {@code compiled} against {@code row}. A {@code null} root
     * (blank source) is the all-rows identity: every row evaluates to
     * {@code true}.
     */
    public static boolean evaluate(ExprCompiler.CompiledExpression compiled, ExprRow row) {
        Node root = compiled.root();
        if (root == null) {
            return true;
        }
        return evalNode(root, row);
    }

    private static boolean evalNode(Node node, ExprRow row) {
        if (node instanceof ExprAST.Or or) {
            for (Node op : or.operands()) {
                if (evalNode(op, row)) {
                    return true;
                }
            }
            return false;
        }
        if (node instanceof ExprAST.And and) {
            for (Node op : and.operands()) {
                if (!evalNode(op, row)) {
                    return false;
                }
            }
            return true;
        }
        if (node instanceof ExprAST.Not not) {
            return !evalNode(not.operand(), row);
        }
        if (node instanceof Cmp cmp) {
            return evalCmp(cmp, row);
        }
        throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
            "unsupported AST node " + node.getClass().getSimpleName());
    }

    private static boolean evalCmp(Cmp cmp, ExprRow row) {
        switch (cmp.field()) {
            case KEY -> { return applyString(cmp, row.key == null ? "" : row.key); }
            case VALUE_SIZE -> {
                long size = row.value() == null ? 0L : (long) row.value().length;
                return applyLong(cmp, size);
            }
            case SEQ -> { return applyLong(cmp, row.seq()); }
            case VALUE_AS_STRING -> {
                if (!row.valueIsUtf8()) {
                    throw new ExprException(ExprException.Kind.EVAL_GATE_VIOLATION,
                        "expression references value_as_string but value_is_utf8 = false");
                }
                String decoded = decodeUtf8(row.value());
                return applyString(cmp, decoded);
            }
        }
        return false; // unreachable
    }

    private static String decodeUtf8(byte[] value) {
        if (value == null) {
            return "";
        }
        return new String(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    private static boolean applyLong(Cmp cmp, long lhs) {
        long rhs = cmp.literal().integerValue();
        int c = Long.compare(lhs, rhs);
        return applyOp(cmp.op(), c);
    }

    private static boolean applyString(Cmp cmp, String lhs) {
        String rhs = cmp.literal().stringValue();
        int c = (lhs == null ? "" : lhs).compareTo(rhs == null ? "" : rhs);
        return applyOp(cmp.op(), c);
    }

    private static boolean applyOp(Cmp.Op op, int c) {
        switch (op) {
            case EQ: return c == 0;
            case NE: return c != 0;
            case LT: return c <  0;
            case LE: return c <= 0;
            case GT: return c >  0;
            case GE: return c >= 0;
        }
        return false; // unreachable
    }
}