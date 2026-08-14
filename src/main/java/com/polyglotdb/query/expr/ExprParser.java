package com.polyglotdb.query.expr;

import java.util.ArrayList;
import java.util.List;

import com.polyglotdb.query.expr.ExprAST.And;
import com.polyglotdb.query.expr.ExprAST.Cmp;
import com.polyglotdb.query.expr.ExprAST.Cmp.Literal;
import com.polyglotdb.query.expr.ExprAST.Node;
import com.polyglotdb.query.expr.ExprAST.Not;
import com.polyglotdb.query.expr.ExprAST.Or;
import com.polyglotdb.query.expr.ExprLexer.Token;
import com.polyglotdb.query.expr.ExprLexer.Token.Type;

/**
 * Recursive-descent parser for the Phase-3.5 Filter DSL.
 *
 * <p>Builds the AST hierarchy from a {@link Token} stream produced by
 * {@link ExprLexer}. The grammar is locked in docs/phase-3.5-filter-dsl.md:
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
 * <p>Precedence is {@code OR < AND < NOT < comparison}. Parentheses override.
 *
 * <p>Constraints:
 * <ul>
 *   <li>AST nesting depth is bounded by {@link #MAX_DEPTH} (256). Nested
 *       {@code NOT} chains and parenthesised groups both count toward the
 *       depth, so a pathological {@code NOT NOT NOT ...} or
 *       {@code ( ( ( ... ) ) )} cannot overflow the evaluator stack.</li>
 *   <li>Comparison LHS must be a whitelisted identifier; {@link Cmp}
 *       validates identifier-to-literal typing at construction time
 *       (raised as {@link ExprException.Kind#TYPE_MISMATCH}).</li>
 *   <li>Unknown identifiers raise {@link ExprException.Kind#UNKNOWN_FIELD}
 *       here (compile-time), matching the spec's behaviour.</li>
 * </ul>
 */
public final class ExprParser {

    /** Bounded AST depth; exceeding it fails the parse with INVALID_ARGUMENT. */
    public static final int MAX_DEPTH = 256;

    /** Operation token types, in precedence order for {@link #parseCmp}. */
    private static final Type[] OP_TYPES = {
        Type.EQ, Type.NE, Type.LT, Type.LE, Type.GT, Type.GE
    };

    private final List<Token> tokens;
    private int pos = 0;
    private int depth = 0;

    private ExprParser(List<Token> tokens) {
        this.tokens = tokens;
    }

    /**
     * Parse a full expression (already tokenized) into a root {@link Node}.
     * Consumes through EOF; any trailing non-EOF token is a syntax error.
     */
    public static Node parse(String source) {
        List<Token> toks = ExprLexer.tokenize(source);
        ExprParser p = new ExprParser(toks);
        Node root = p.parseExpr();
        Token next = p.peek();
        if (next.type != Type.EOF) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "unexpected trailing token '" + next.text + "'");
        }
        return root;
    }

    // ----- recursive-descent productions -----

    private Node parseExpr() {
        return parseOr();
    }

    private Node parseOr() {
        List<Node> operands = new ArrayList<>();
        Node left = parseAnd();
        operands.add(left);
        while (peek().type == Type.OR) {
            pos++;
            operands.add(parseAnd());
        }
        if (operands.size() == 1) {
            return left;
        }
        return new Or(operands);
    }

    private Node parseAnd() {
        List<Node> operands = new ArrayList<>();
        Node left = parseNot();
        operands.add(left);
        while (peek().type == Type.AND) {
            pos++;
            operands.add(parseNot());
        }
        if (operands.size() == 1) {
            return left;
        }
        return new And(operands);
    }

    private Node parseNot() {
        if (peek().type == Type.NOT) {
            pos++;
            enterDepth("NOT");
            Node operand = parseNot();
            leaveDepth();
            return new Not(operand);
        }
        return parseAtom();
    }

    private Node parseAtom() {
        if (peek().type == Type.LPAREN) {
            pos++;
            enterDepth("parenthesised grouping");
            Node inner = parseExpr();
            expect(Type.RPAREN, "')'");
            leaveDepth();
            return inner;
        }
        return parseCmp();
    }

    private Node parseCmp() {
        Token ident = expect(Type.IDENT, "field identifier");
        Type opType = peek().type;
        boolean isOp = false;
        for (Type t : OP_TYPES) {
            if (t == opType) { isOp = true; break; }
        }
        if (!isOp) {
            throw new ExprException(ExprException.Kind.UNKNOWN_OP,
                "expected comparison operator after '" + ident.text + "', got '" + tokenText(opType) + "'");
        }
        Token opTok = peek();
        pos++;

        Token scalar = peek();
        Literal literal = literalFromToken(scalar);
        pos++;

        ExprAST.Cmp.Field field = ExprAST.Cmp.Field.fromText(ident.text);
        ExprAST.Cmp.Op op = ExprAST.Cmp.Op.fromText(opTok.text);
        return new Cmp(field, op, literal);
    }

    // ----- helpers -----

    private void enterDepth(String what) {
        depth++;
        if (depth > MAX_DEPTH) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "AST depth exceeds " + MAX_DEPTH + " (runaway " + what + ")");
        }
    }

    private void leaveDepth() {
        depth--;
    }

    private Token peek() {
        return tokens.get(pos);
    }

    private Token expect(Type type, String what) {
        Token t = peek();
        if (t.type != type) {
            throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "expected " + what + " but got '" + tokenText(t.type) + "'");
        }
        pos++;
        return t;
    }

    private Token consume() {
        return tokens.get(pos++);
    }

    private static Literal literalFromToken(Token t) {
        switch (t.type) {
            case STRING  -> { return Literal.ofString(t.text); }
            case INTEGER -> { return Literal.ofInteger(t.intValue); }
            case BOOLEAN -> { return Literal.ofBoolean(t.boolValue); }
            default -> throw new ExprException(ExprException.Kind.INVALID_ARGUMENT,
                "expected a string, integer or boolean literal but got '" + tokenText(t.type) + "'");
        }
    }

    private static String tokenText(Type t) {
        switch (t) {
            case EOF    -> { return "end of input"; }
            case LPAREN -> { return "("; }
            case RPAREN -> { return ")"; }
            case AND    -> { return "AND"; }
            case OR     -> { return "OR"; }
            case NOT    -> { return "NOT"; }
            case EQ     -> { return "=="; }
            case NE     -> { return "!="; }
            case LT     -> { return "<"; }
            case LE     -> { return "<="; }
            case GT     -> { return ">"; }
            case GE     -> { return ">="; }
            default     -> { return t.name(); }
        }
    }
}