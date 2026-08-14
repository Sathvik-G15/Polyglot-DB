package com.polyglotdb.engine.scan;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link GlobMatcher}.
 *
 * <p>Covers {@code *} (any-length), {@code ?} (single-char), literal
 * characters (regex-meta escaping), and edge cases.
 */
class GlobMatcherTest {

    @Test
    void star_matchesAny() {
        GlobMatcher m = GlobMatcher.compile("user:*");
        assertTrue(m.matches("user:42"));
        assertTrue(m.matches("user:"));
        assertFalse(m.matches("usr:42"));
    }

    @Test
    void question_matchesSingleChar() {
        GlobMatcher m = GlobMatcher.compile("?abc");
        assertTrue(m.matches("xabc"));
        assertTrue(m.matches("1abc"));
        assertFalse(m.matches("xxabc"));
    }

    @Test
    void regexMetaCharsAreEscaped() {
        // '.' must be literal; without escape, 'a.c' would match 'abc'.
        GlobMatcher dot = GlobMatcher.compile("a.c");
        assertTrue(dot.matches("a.c"));
        assertFalse(dot.matches("abc"));
    }

    @Test
    void emptyPatternMatchesAnything() {
        GlobMatcher m = GlobMatcher.compile("");
        assertTrue(m.matches(""));
        assertTrue(m.matches("anything"));
    }

    @Test
    void leadingAndTrailingStar() {
        GlobMatcher m = GlobMatcher.compile("*foo*");
        assertTrue(m.matches("xfooy"));
        assertTrue(m.matches("foo"));
        assertFalse(m.matches("FOOx"));
    }
}
