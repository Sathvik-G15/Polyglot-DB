package com.polyglotdb.query.expr;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import com.polyglotdb.query.expr.ExprAST.Cmp;
import com.polyglotdb.query.expr.ExprCompiler.CompiledExpression;
import com.polyglotdb.query.expr.ExprEvaluator.ExprRow;

/**
 * Unit tests for the Phase-3.5 Filter DSL pipeline (lexer → parser →
 * evaluator → compiler cache). Covers the locked grammar, the
 * {@code value_as_string} gate, precedence rules, the 8 KiB source cap,
 * the 256-deep AST cap, and the error surface.
 */
class ExprTest {

    private static boolean eval(String src, ExprRow row) {
        return ExprEvaluator.evaluate(ExprCompiler.compile(src), row);
    }

    private static ExprRow row(String key, byte[] value, long seq, boolean utf8) {
        return ExprRow.of(key, value, seq, utf8);
    }

    // ---------- identity / blank source ----------

    @Test
    void blankSource_isIdentity_passesAllRows() {
        CompiledExpression blank = ExprCompiler.compile("");
        assertNull(blank.root(), "blank source must compile to a null root");
        assertFalse(blank.referencesValueAsString());
        // Every row evaluates to true.
        assertTrue(eval("", row("any", new byte[]{1, 2}, 99L, false)));
        assertTrue(eval("   ", row("any", null, 0L, true)));
        assertTrue(ExprEvaluator.evaluate(ExprCompiler.compile(null),
            row("x", null, 0L, false)));
    }

    // ---------- key comparisons ----------

    @Test
    void keyEq_matchAndNoMatch() {
        assertTrue(eval("key == \"user:42\"", row("user:42", new byte[0], 1L, false)));
        assertFalse(eval("key == \"user:42\"", row("user:43", new byte[0], 1L, false)));
    }

    @Test
    void keyNe_matchAndNoMatch() {
        assertTrue(eval("key != \"user:42\"", row("user:43", new byte[0], 1L, false)));
        assertFalse(eval("key != \"user:42\"", row("user:42", new byte[0], 1L, false)));
    }

    @Test
    void keyRange_ltLeGtGe() {
        assertTrue(eval("key < \"user:200\"", row("user:100", new byte[0], 1L, false)));
        assertTrue(eval("key <= \"user:100\"", row("user:100", new byte[0], 1L, false)));
        assertTrue(eval("key > \"user:100\"", row("user:200", new byte[0], 1L, false)));
        assertTrue(eval("key >= \"user:200\"", row("user:200", new byte[0], 1L, false)));
        assertFalse(eval("key < \"user:100\"", row("user:100", new byte[0], 1L, false)));
    }

    // ---------- seq comparisons ----------

    @Test
    void seqEq_matchAndNoMatch() {
        assertTrue(eval("seq == 1000", row("k", new byte[0], 1000L, false)));
        assertFalse(eval("seq == 1000", row("k", new byte[0], 1001L, false)));
    }

    @Test
    void seqRange_withNegativeLiteral() {
        assertTrue(eval("seq < 100", row("k", new byte[0], 50L, false)));
        // Sign on the literal integer side is allowed.
        assertTrue(eval("seq > -1", row("k", new byte[0], 0L, false)));
        assertFalse(eval("seq < -1", row("k", new byte[0], 0L, false)));
    }

    // ---------- value.size ----------

    @Test
    void valueSize_eqAndGt() {
        assertTrue(eval("value.size == 4", row("k", "abcd".getBytes(), 1L, false)));
        assertFalse(eval("value.size == 0", row("k", "abcd".getBytes(), 1L, false)));
        assertTrue(eval("value.size > 2", row("k", "abcd".getBytes(), 1L, false)));
    }

    @Test
    void valueSize_nullValue_isZero() {
        // A tombstone row has a null value; size decodes to zero.
        assertTrue(eval("value.size == 0", row("k", null, 1L, false)));
        assertFalse(eval("value.size > 0", row("k", null, 1L, false)));
    }

    // ---------- value_as_string + gate ----------

    @Test
    void valueAsString_matchesWhenUtf8Certified() {
        ExprRow r = row("k", "OK".getBytes(java.nio.charset.StandardCharsets.UTF_8), 1L, true);
        assertTrue(eval("value_as_string == \"OK\"", r));
        assertFalse(eval("value_as_string != \"OK\"", r));
    }

    @Test
    void valueAsString_gateViolationWhenNotCertified() {
        ExprRow r = row("k", "OK".getBytes(java.nio.charset.StandardCharsets.UTF_8), 1L, false);
        ExprException ex = assertThrows(ExprException.class,
            () -> eval("value_as_string == \"OK\"", r));
        assertEquals(ExprException.Kind.EVAL_GATE_VIOLATION, ex.kind());
    }

    @Test
    void valueAsString_shortCircuitBypassesGate() {
        // OR short-circuits true on the LHS, so value_as_string is never
        // evaluated and the gate does NOT fire even with utf8=false.
        ExprRow r = row("k", new byte[]{(byte) 0xFF, (byte) 0xFE}, 1L, false);
        assertTrue(eval("key == \"k\" OR value_as_string == \"x\"", r));
    }

    // ---------- boolean logic / precedence ----------

    @Test
    void orShortCircuits_onFirstTrue() {
        assertTrue(eval("key == \"a\" OR key == \"b\"",
            row("a", new byte[0], 1L, false)));
        assertFalse(eval("key == \"a\" OR key == \"b\"",
            row("c", new byte[0], 1L, false)));
    }

    @Test
    void andShortCircuits_onFirstFalse() {
        assertFalse(eval("key == \"a\" AND seq > 0",
            row("a", new byte[0], 0L, false)));
        assertTrue(eval("key == \"a\" AND seq > 0",
            row("a", new byte[0], 5L, false)));
    }

    @Test
    void notAndParen() {
        assertTrue(eval("NOT (key == \"x\")", row("y", new byte[0], 1L, false)));
        assertFalse(eval("NOT (key == \"y\")", row("y", new byte[0], 1L, false)));
    }

    @Test
    void precedence_orLowerThanAndLowerThanNot() {
        // OR binds looser than AND: a == b AND a == b OR c == c
        // parses as (a==b AND a==b) OR (c==c).
        ExprRow r = row("a", new byte[0], 1L, false);
        assertTrue(eval("key == \"a\" AND key == \"a\" OR key == \"z\"", r));
        // NOT binds tighter than AND: NOT a==a AND a==a == (NOT a==a) AND a==a.
        assertFalse(eval("NOT key == \"a\" AND key == \"a\"", r));
    }

    @Test
    void parenthesesOverridePrecedence() {
        // Without parens: a==a OR a==a AND a==z => true (AND binds tighter).
        // With parens: (a==a OR a==a) AND a==z => false.
        ExprRow r = row("a", new byte[0], 1L, false);
        assertFalse(eval("(key == \"a\" OR key == \"a\") AND key == \"z\"", r));
    }

    // ---------- error surface ----------

    @Test
    void unknownField_throwsAtCompileTime() {
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile("nope == \"x\""));
        assertEquals(ExprException.Kind.UNKNOWN_FIELD, ex.kind());
        assertTrue(ex.getMessage().startsWith("filter: "));
    }

    @Test
    void typeMismatch_keyWithIntegerLiteral() {
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile("key == 5"));
        assertEquals(ExprException.Kind.TYPE_MISMATCH, ex.kind());
    }

    @Test
    void typeMismatch_seqWithStringLiteral() {
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile("seq == \"x\""));
        assertEquals(ExprException.Kind.TYPE_MISMATCH, ex.kind());
    }

    @Test
    void booleanLiteral_rejectedAsCmpOperand() {
        // The grammar permits a BOOLEAN scalar, but no field's natural type
        // is boolean, so every field rejects it with TYPE_MISMATCH.
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile("key == true"));
        assertEquals(ExprException.Kind.TYPE_MISMATCH, ex.kind());
    }

    @Test
    void lowercaseAnd_isIdentifierNotKeyword() {
        // AND/OR/NOT are case-sensitive and must be uppercase. A lowercase
        // 'and' lexes as an IDENT and the parse fails.
        assertThrows(ExprException.class,
            () -> ExprCompiler.compile("key == \"a\" and key == \"b\""));
    }

    @Test
    void unterminatedString_throws() {
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile("key == \"unterminated"));
        assertEquals(ExprException.Kind.INVALID_ARGUMENT, ex.kind());
    }

    @Test
    void malformedOperator_throws() {
        // Bare '=' (instead of '==') is a malformed operator.
        assertThrows(ExprException.class,
            () -> ExprCompiler.compile("key = \"a\""));
    }

    @Test
    void sourceCapExceeded_throws() {
        StringBuilder sb = new StringBuilder("key == \"");
        for (int i = 0; i < ExprLexer.MAX_SOURCE_LEN; i++) sb.append('x');
        sb.append('"');
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile(sb.toString()));
        assertEquals(ExprException.Kind.INVALID_ARGUMENT, ex.kind());
    }

    @Test
    void astDepthCapExceeded_throws() {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < ExprParser.MAX_DEPTH + 1; i++) sb.append("NOT ");
        sb.append("key == \"a\"");
        ExprException ex = assertThrows(ExprException.class,
            () -> ExprCompiler.compile(sb.toString()));
        assertEquals(ExprException.Kind.INVALID_ARGUMENT, ex.kind());
    }

    @Test
    void trailingTokens_rejected() {
        assertThrows(ExprException.class,
            () -> ExprCompiler.compile("key == \"a\" key == \"b\""));
    }

    @Test
    void cacheReturnsSameInstance_forSameSource() {
        CompiledExpression a = ExprCompiler.compile("key == \"a\"");
        CompiledExpression b = ExprCompiler.compile("key == \"a\"");
        assertSame(a, b, "cache should hand out the same instance for identical source");
        assertNotNull(a.root());
        // AST shape: single Cmp at root.
        assertInstanceOf(Cmp.class, a.root());
    }
}
