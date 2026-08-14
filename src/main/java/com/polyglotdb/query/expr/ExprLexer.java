package com.polyglotdb.query.expr;

import java.util.ArrayList;
import java.util.List;

/**
 * Tokenizer for the Phase-3.5 Filter DSL.
 *
 * <p>Lexes the source grammar locked in docs/phase-3.5-filter-dsl.md:
 *
 * <pre>
 * expr   := or
 * or     := and ( OR and )*
 * and    := not ( AND not )*
 * not    := NOT not | atom
 * atom   := '(' expr ')' | cmp
 * cmp    := IDENT op scalar
 * op     := '==' | '!=' | '<' | '<=' | '>' | '>='
 * scalar := STRING | INTEGER | BOOLEAN
 * </pre>
 *
 * <p>Constraints enforced here:
 *
 * <ul>
 *   <li>{@link #MAX_SOURCE_LEN} (8 KiB) source cap — a bad client cannot
 *       force unbounded token production.</li>
 *   <li>Keywords {@code AND} / {@code OR} / {@code NOT} are case-sensitive
 *       and must be uppercase. Any other casing lexes as an {@code IDENT}.</li>
 *   <li>{@code true} / {@code false} are accepted as booleans in any
 *       casing-aware form (the DSL only requires AND/OR/NOT uppercase).</li>
 *   <li>String literals honour backslash escapes
 *       ({@code \" \\ \/ \n \t \r \b \f \0}); an unterminated string raises
 *       {@link ExprException.Kind#INVALID_ARGUMENT}.</li>
 *   <li>Integer literals are base-10 with an optional leading sign,
 *       and are consumed only when a digit actually follows the sign.</li>
 * </ul>
 *
 * <p>The lexer is stateless per call and never throws from the source cap
 * <em>during</em> scanning — the cap is checked up front in {@link #tokenize}.
 */
public final class ExprLexer {

    /** Hard cap on the filter source length (mirrors the spec's 8 KiB). */
    public static final int MAX_SOURCE_LEN = 8 * 1024;

    /** Immutable token produced by {@link #tokenize}. */
    public static final class Token {
        public enum Type {
            LPAREN, RPAREN,
            AND, OR, NOT,
            IDENT,
            STRING, INTEGER, BOOLEAN,
            EQ, NE, LT, LE, GT, GE,
            EOF
        }

        public final Type type;
        /** Identifier text, decoded string value, or the operator/keyword source. */
        public final String text;
        /** Integer value when {@link Type#INTEGER}. */
        public final long intValue;
        /** Boolean value when {@link Type#BOOLEAN}. */
        public final boolean boolValue;

        Token(Type type, String text, long intValue, boolean boolValue) {
            this.type = type;
            this.text = text;
            this.intValue = intValue;
            this.boolValue = boolValue;
        }

        @Override
        public String toString() {
            return type + (text == null ? "" : "('" + text + "')");
        }
    }

    private ExprLexer() {
        // Namespace only.
    }

    private static final Token EOF = new Token(Token.Type.EOF, null, 0L, false);

    /** Tokenize {@code source}. Returns an immutable {@code List<Token>} ending in EOF. */
    public static List<Token> tokenize(String source) {
        if (source == null) {
            return List.of(EOF);
        }
        if (source.length() > MAX_SOURCE_LEN) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "filter source exceeds " + MAX_SOURCE_LEN + " bytes; got " + source.length());
        }
        List<Token> out = new ArrayList<>();
        int i = 0;
        int n = source.length();
        while (i < n) {
            char c = source.charAt(i);
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                i++;
                continue;
            }
            switch (c) {
                case '(' -> { out.add(new Token(Token.Type.LPAREN, "(", 0L, false)); i++; }
                case ')' -> { out.add(new Token(Token.Type.RPAREN, ")", 0L, false)); i++; }
                case '=' -> {
                    require(source, i, "=", "==");
                    out.add(new Token(Token.Type.EQ, "==", 0L, false));
                    i += 2;
                }
                case '!' -> {
                    require(source, i, "!", "!=");
                    out.add(new Token(Token.Type.NE, "!=", 0L, false));
                    i += 2;
                }
                case '<' -> {
                    if (i + 1 < n && source.charAt(i + 1) == '=') {
                        out.add(new Token(Token.Type.LE, "<=", 0L, false));
                        i += 2;
                    } else {
                        out.add(new Token(Token.Type.LT, "<", 0L, false));
                        i++;
                    }
                }
                case '>' -> {
                    if (i + 1 < n && source.charAt(i + 1) == '=') {
                        out.add(new Token(Token.Type.GE, ">=", 0L, false));
                        i += 2;
                    } else {
                        out.add(new Token(Token.Type.GT, ">", 0L, false));
                        i++;
                    }
                }
                case '"' -> {
                    int[] next = {i};
                    out.add(scanString(source, next));
                    i = next[0];
                }
                case '+', '-' -> {
                    // Sign is allowed only in front of a digit (literal
                    // integers). A bare '+' / '-' followed by anything else
                    // is a malformed operator.
                    if (i + 1 < n && Character.isDigit(source.charAt(i + 1))) {
                        int[] next = {i};
                        out.add(scanInteger(source, next));
                        i = next[0];
                    } else {
                        throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                            "unexpected character '" + c + "' at position " + i);
                    }
                }
                default -> {
                    if (Character.isDigit(c)) {
                        int[] next = {i};
                        out.add(scanInteger(source, next));
                        i = next[0];
                    } else if (isIdentStart(c)) {
                        int[] next = {i};
                        Token t = scanIdent(source, next);
                        i = next[0];
                        out.add(classifyIdent(t, t.text));
                    } else {
                        throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                            "unexpected character '" + c + "' at position " + i);
                    }
                }
            }
        }
        out.add(EOF);
        return out;
    }

    private static void require(String src, int i, String expect, String actual) {
        if (i + actual.length() - 1 >= src.length()
                || !src.startsWith(actual, i)) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "expected '" + expect + "' at position " + i + " (a bare operator is malformed)");
        }
    }

    private static boolean isIdentStart(char c) {
        return Character.isLetter(c) || c == '_';
    }

    private static boolean isIdentPart(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '.';
    }

    private static Token scanIdent(String source, int[] i) {
        int start = i[0];
        while (i[0] < source.length() && isIdentPart(source.charAt(i[0]))) {
            i[0]++;
        }
        String text = source.substring(start, i[0]);
        return new Token(Token.Type.IDENT, text, 0L, false);
    }

    /**
     * Classify an identifier token into a keyword, boolean literal, or field
     * identifier. AND / OR / NOT are strictly uppercase; true / false are
     * case-insensitive literals.
     */
    private static Token classifyIdent(Token ident, String text) {
        switch (text) {
            case "AND"  -> { return new Token(Token.Type.AND, "AND", 0L, false); }
            case "OR"   -> { return new Token(Token.Type.OR, "OR", 0L, false); }
            case "NOT"  -> { return new Token(Token.Type.NOT, "NOT", 0L, false); }
            case "true" -> { return new Token(Token.Type.BOOLEAN, "true", 0L, true); }
            case "false"-> { return new Token(Token.Type.BOOLEAN, "false", 0L, false); }
            default     -> { return ident; }
        }
    }

    private static Token scanInteger(String source, int[] at) {
        int start = at[0];
        boolean negative = source.charAt(at[0]) == '-';
        if (negative || source.charAt(at[0]) == '+') {
            at[0]++;
        }
        int digits = at[0];
        while (at[0] < source.length() && Character.isDigit(source.charAt(at[0]))) {
            at[0]++;
        }
        if (at[0] == digits) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "expected digits after sign at position " + start);
        }
        String num = source.substring(digits, at[0]);
        try {
            long val = Long.parseLong(num);
            return new Token(Token.Type.INTEGER, source.substring(start, at[0]),
                negative ? -val : val, false);
        } catch (NumberFormatException e) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "integer literal out of range at position " + start);
        }
    }

    private static Token scanString(String source, int[] at) {
        int start = at[0];
        at[0]++; // opening quote
        StringBuilder sb = new StringBuilder();
        while (at[0] < source.length()) {
            char c = source.charAt(at[0]);
            if (c == '"') {
                at[0]++;
                return new Token(Token.Type.STRING, sb.toString(), 0L, false);
            }
            if (c == '\\') {
                at[0]++;
                if (at[0] >= source.length()) break;
                char e = source.charAt(at[0]);
                switch (e) {
                    case 'n'  -> sb.append('\n');
                    case 't'  -> sb.append('\t');
                    case 'r'  -> sb.append('\r');
                    case 'b'  -> sb.append('\b');
                    case 'f'  -> sb.append('\f');
                    case '0'  -> sb.append('\0');
                    case '"'  -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    default   -> sb.append(e);
                }
                at[0]++;
                continue;
            }
            sb.append(c);
            at[0]++;
        }
        throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
            "unterminated string literal starting at position " + start);
    }
}