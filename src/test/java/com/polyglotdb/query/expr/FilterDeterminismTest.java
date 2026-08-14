package com.polyglotdb.query.expr;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import com.polyglotdb.KVStore;
import com.polyglotdb.engine.scan.EngineScanIterator;
import com.polyglotdb.query.expr.ExprCompiler.CompiledExpression;
import com.polyglotdb.query.expr.ExprEvaluator.ExprRow;

/**
 * Phase-3.5 determinism tests. Verifies that identical input data fed
 * through the same compiled filter yields an identical, lex-ordered
 * {@code (key,value)} stream on repeated scans and on independent stores.
 *
 * <p>The filter runs on top of {@link EngineScanIterator}, so these tests
 * also police the iterator's "latest write wins, lex-sorted, deterministic"
 * contract in the presence of filtering.
 */
class FilterDeterminismTest {

    @TempDir
    Path tempDirA;

    @TempDir
    Path tempDirB;

    private KVStore storeA;
    private KVStore storeB;

    @BeforeEach
    void setUp() throws Exception {
        storeA = new KVStore.Builder().dataDir(tempDirA).build();
        storeB = new KVStore.Builder().dataDir(tempDirB).build();
        seedBoth();
    }

    @AfterEach
    void tearDown() {
        if (storeA != null) { try { storeA.close(); } catch (Exception ignored) {} }
        if (storeB != null) { try { storeB.close(); } catch (Exception ignored) {} }
    }

    private void seedBoth() throws Exception {
        // Same data, same insertion order, in both stores.
        String[][] rows = {
            {"user:1", "alice"},
            {"user:2", "bob"},
            {"user:3", "carol"},
            {"admin:1", "dave"},
            {"admin:2", "eve"},
        };
        for (String[] r : rows) {
            storeA.put(r[0], r[1].getBytes());
            storeB.put(r[0], r[1].getBytes());
        }
    }

    private List<EngineScanIterator.ScanRow> filteredScan(KVStore s, String expr, boolean utf8) {
        CompiledExpression filter = ExprCompiler.compile(expr);
        List<EngineScanIterator.ScanRow> out = new ArrayList<>();
        try (EngineScanIterator it = EngineScanIterator.overRange(s.getWal(), null, null, null)) {
            while (it.hasNext()) {
                EngineScanIterator.ScanRow row = it.next();
                if (filter.root() == null) {
                    out.add(row);
                    continue;
                }
                ExprRow ctx = ExprRow.of(row.key, row.value, row.seq, utf8);
                if (ExprEvaluator.evaluate(filter, ctx)) {
                    out.add(row);
                }
            }
        }
        return out;
    }

    private static List<String> keyList(List<EngineScanIterator.ScanRow> rows) {
        var keys = new ArrayList<String>();
        for (EngineScanIterator.ScanRow r : rows) keys.add(r.key);
        return keys;
    }

    @Test
    void repeatedScan_sameFilter_identicalOutput() {
        var first  = filteredScan(storeA, "key >= \"user:1\"", false);
        var second = filteredScan(storeA, "key >= \"user:1\"", false);
        assertEquals(keyList(first), keyList(second));
        assertEquals(first.size(), second.size());
    }

    @Test
    void twoStores_sameData_sameFilter_identicalOutput() {
        var a = filteredScan(storeA, "value.size == 5 AND key != \"admin:2\"", false);
        var b = filteredScan(storeB, "value.size == 5 AND key != \"admin:2\"", false);
        assertEquals(keyList(a), keyList(b));
    }

    @Test
    void filteredOrdering_isLexicographic() {
        var rows = filteredScan(storeA, "key >= \"a\"", false);
        for (int i = 1; i < rows.size(); i++) {
            assertTrue(rows.get(i - 1).key.compareTo(rows.get(i).key) <= 0);
        }
    }

    @Test
    void valueSizeFilter_deterministic() {
        // "bob" and "eve" are both 3 bytes; the filter must yield the
        // same set on both stores.
        var a = filteredScan(storeA, "value.size == 3", false);
        var b = filteredScan(storeB, "value.size == 3", false);
        assertEquals(List.of("admin:2", "user:2"), keyList(a));
        assertEquals(keyList(a), keyList(b));
    }

    @Test
    void seqFilter_deterministic() {
        var a = filteredScan(storeA, "seq <= 2", false);
        var b = filteredScan(storeB, "seq <= 2", false);
        assertEquals(2, a.size());
        assertEquals(keyList(a), keyList(b));
    }

    @Test
    void blankFilter_deterministic() {
        var a = filteredScan(storeA, "", false);
        var b = filteredScan(storeB, "   ", false);
        assertEquals(List.of("admin:1", "admin:2", "user:1", "user:2", "user:3"),
            keyList(a));
        assertEquals(keyList(a), keyList(b));
    }

    @Test
    void valueAsStringFilter_deterministic_withUtf8() {
        var a = filteredScan(storeA, "value_as_string == \"carol\"", true);
        var b = filteredScan(storeB, "value_as_string == \"carol\"", true);
        assertEquals(List.of("user:3"), keyList(a));
        assertEquals(keyList(a), keyList(b));
    }
}
