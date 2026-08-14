package com.polyglotdb.engine.scan;

import java.util.regex.Pattern;

/**
 * Tiny glob-to-regex compiler used by {@link EngineScanIterator}
 * {@link EngineScanIterator.Mode#GLOB} mode.
 *
 * <p>Supported metacharacters:
 *
 * <ul>
 *   <li>{@code *} — zero or more characters</li>
 *   <li>{@code ?} — exactly one character</li>
 *   <li>Any other regex meta-character is escaped, so users do not
 *       need to think about regex injection.</li>
 * </ul>
 *
 * <p>The compiler never throws. An empty/blank pattern matches every key.
 * A leading or trailing {@code *} is the most common pattern; it is preserved
 * verbatim through the compile so that {@code user:*} stays a prefix match
 * and not a regex-envelope match.
 */
public final class GlobMatcher {

    private final Pattern compiled;
    private final String source;

    private GlobMatcher(String source, Pattern compiled) {
        this.source = source;
        this.compiled = compiled;
    }

    public static GlobMatcher compile(String pattern) {
        if (pattern == null || pattern.isEmpty()) {
            return new GlobMatcher("", Pattern.compile(".*"));
        }
        StringBuilder rx = new StringBuilder(pattern.length() + 8);
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            switch (c) {
                case '*' -> rx.append(".*");
                case '?' -> rx.append('.');
                case '.' -> rx.append("\\.");
                case '\\' -> rx.append("\\\\");
                case '+' -> rx.append("\\+");
                case '(' -> rx.append("\\(");
                case ')' -> rx.append("\\)");
                case '[' -> rx.append("\\[");
                case ']' -> rx.append("\\]");
                case '{' -> rx.append("\\{");
                case '}' -> rx.append("\\}");
                case '^' -> rx.append("\\^");
                case '$' -> rx.append("\\$");
                case '|' -> rx.append("\\|");
                default -> rx.append(c);
            }
        }
        Pattern compiled = Pattern.compile(rx.toString());
        return new GlobMatcher(pattern, compiled);
    }

    public boolean matches(String s) {
        if (s == null) return false;
        return compiled.matcher(s).matches();
    }

    @Override
    public String toString() {
        return "GlobMatcher{" + source + "}";
    }
}
