package com.polyglotdb.query.expr;

import java.util.List;
import java.util.Objects;

/**
 * AST node types for the Phase-3.5 Filter DSL.
 *
 * <p>The grammar is locked in docs/phase-3.5-filter-dsl.md:
 *
 * <pre>
 * expr := or
 * or   := and ( OR and )*
 * and  := not ( AND not )*
 * not  := NOT not | atom
 * atom := '(' expr ')' | cmp
 * cmp  := IDENT op scalar
 * </pre>
 *
 * <p>This module emits a sealed hierarchy with three boolean sub-expressions
 * {@link Or}, {@link And}, {@link Not} and one comparison
 * {@link Cmp}.  Short-circuit evaluation is implemented in
 * {@link ExprEvaluator}.
 *
 * <p>The {@code final} modifier on the leaf implementations gives the
 * evaluator and copy-on-write caches confidence that they cannot be
 * mutated behind them once built.
 */
public final class ExprAST {

    private ExprAST() {
        // Namespace only.
    }

    /** Public AST root. */
    public sealed interface Node permits Or, And, Not, Cmp {
        /**
         * Lightweight pre-evaluation flag. Set at compile time:
         * {@code true} iff this subtree references the
         * {@code value_as_string} identifier. Used by
         * {@link ExprEvaluator} to short-circuit the gate check when the
         * subtree doesn't decode values.
         */
        boolean referencesValueAsString();
    }

    /** Logical disjunction. Short-circuits on the first {@code true}. */
    public static final class Or implements Node {
        private final List<Node> operands;

        public Or(List<Node> operands) {
            Objects.requireNonNull(operands, "operands");
            if (operands.size() < 2) {
                throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                    "OR requires at least 2 operands, got " + operands.size());
            }
            this.operands = List.copyOf(operands);
        }

        public List<Node> operands() { return operands; }

        @Override
        public boolean referencesValueAsString() {
            for (Node op : operands) {
                if (op.referencesValueAsString()) return true;
            }
            return false;
        }
    }

    /** Logical conjunction. Short-circuits on the first {@code false}. */
    public static final class And implements Node {
        private final List<Node> operands;

        public And(List<Node> operands) {
            Objects.requireNonNull(operands, "operands");
            if (operands.size() < 2) {
                throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                    "AND requires at least 2 operands, got " + operands.size());
            }
            this.operands = List.copyOf(operands);
        }

        public List<Node> operands() { return operands; }

        @Override
        public boolean referencesValueAsString() {
            for (Node op : operands) {
                if (op.referencesValueAsString()) return true;
            }
            return false;
        }
    }

    /** Logical negation. */
    public static final class Not implements Node {
        private final Node operand;

        public Not(Node operand) {
            this.operand = Objects.requireNonNull(operand, "operand");
        }

        public Node operand() { return operand; }

        @Override
        public boolean referencesValueAsString() {
            return operand.referencesValueAsString();
        }
    }

    /**
     * Leaf comparison.  Static analysis at construction time:
     * <ul>
     *   <li>{@code field = key}      → string literal required
     *   <li>{@code field = seq}      → integer literal required
     *   <li>{@code field = value.size}    → integer literal required
     *   <li>{@code field = value_as_string} → string literal required
     *       AND caller must certify {@code value_is_utf8} at evaluate time
     *       (the gate).
     * </ul>
     * Arithmetic on identifier-types is intentionally unsupported and
     * raises {@link ExprException.Kind#TYPE_MISMATCH} at compile time.
     */
    public static final class Cmp implements Node {
        public enum Field {
            KEY("key"),
            SEQ("seq"),
            VALUE_SIZE("value.size"),
            VALUE_AS_STRING("value_as_string");

            private final String text;

            Field(String text) { this.text = text; }

            public String text() { return text; }

            /**
             * Map the lexer text to the enum, raising
             * {@link ExprException.Kind#UNKNOWN_FIELD} on miss. Done at
             * parse-time so a typo {@code nope == "x"} surfaces as a
             * clear error at compile-time, not deep inside the
             * iterator.
             */
            public static Field fromText(String text) {
                for (Field f : values()) {
                    if (f.text.equals(text)) return f;
                }
                throw new ExprException(ExprException.Kind.UNKNOWN_FIELD,
                    "unknown identifier '" + text + "'");
            }
        }

        public enum Op {
            EQ("=="),
            NE("!="),
            LT("<"),
            LE("<="),
            GT(">"),
            GE(">=");

            private final String text;

            Op(String text) { this.text = text; }

            public String text() { return text; }

            /** Inverse mapping; raises {@link ExprException.Kind#UNKNOWN_OP} on miss. */
            public static Op fromText(String text) {
                for (Op op : values()) {
                    if (op.text.equals(text)) return op;
                }
                throw new ExprException(ExprException.Kind.UNKNOWN_OP,
                    "unknown comparison operator '" + text + "'");
            }
        }

        /**
         * Literal value. Carries the natural comparison side as either a
         * {@link Long} (integer fields), {@link java.lang.Boolean}
         * (boolean-style flag — reserved, unused in current grammar), or
         * {@link String} (string fields). Booleans are reserved for
         * future parity with the spec's `BOOLEAN` literal alternative.
         */
        public static final class Literal {
            public enum Kind { STRING, INTEGER, BOOLEAN }

            private final Kind kind;
            private final String stringValue;
            private final long integerValue;
            private final boolean booleanValue;

            private Literal(Kind kind, String s, long i, boolean b) {
                this.kind = kind;
                this.stringValue = s;
                this.integerValue = i;
                this.booleanValue = b;
            }

            public static Literal ofString(String value) {
                return new Literal(Kind.STRING, value, 0L, false);
            }

            public static Literal ofInteger(long value) {
                return new Literal(Kind.INTEGER, null, value, false);
            }

            public static Literal ofBoolean(boolean value) {
                return new Literal(Kind.BOOLEAN, null, value ? 1L : 0L, value);
            }

            public Kind kind()                { return kind; }
            public String stringValue()        { return stringValue; }
            public long integerValue()        { return integerValue; }
            public boolean booleanValue()      { return booleanValue; }
        }

        private final Field field;
        private final Op op;
        private final Literal literal;

        public Cmp(Field field, Op op, Literal literal) {
            this.field = Objects.requireNonNull(field, "field");
            this.op = Objects.requireNonNull(op, "op");
            this.literal = Objects.requireNonNull(literal, "literal");
            // Compile-time type-mismatch check. Catches the obvious
            // mistakes (key == / != 42; seq < "x"; value.size > "y") at
            // parse-time, not deep inside the evaluator.
            switch (field) {
                case KEY, VALUE_AS_STRING -> {
                    if (literal.kind() != Literal.Kind.STRING) {
                        throw new ExprException(ExprException.Kind.TYPE_MISMATCH,
                            field.text() + " requires a string literal");
                    }
                }
                case SEQ, VALUE_SIZE -> {
                    if (literal.kind() != Literal.Kind.INTEGER) {
                        throw new ExprException(ExprException.Kind.TYPE_MISMATCH,
                            field.text() + " requires an integer literal");
                    }
                }
            }
            if (literal.kind() == Literal.Kind.BOOLEAN) {
                // No field carries a boolean natural type in the current
                // grammar; the BOOLEAN scalar is reserved. Reject it here so
                // it cannot silently alias to an integer via the literal's
                // numeric fallback.
                throw new ExprException(ExprException.Kind.TYPE_MISMATCH,
                    "boolean literal is not a valid comparison operand for field '"
                        + field.text() + "'");
            }
        }

        public Field field()        { return field; }
        public Op op()               { return op; }
        public Literal literal()     { return literal; }

        @Override
        public boolean referencesValueAsString() {
            return field == Field.VALUE_AS_STRING;
        }
    }
}
