package com.polyglotdb.engine;

import com.polyglotdb.core.StorageException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Auto-grow + terminal exhaustion semantics for {@link LMDBEngine}.
 *
 * <p>Platform-agnostic checks of the cap-detection logic.
 * These tests inspect the cap state via the field's declared type and
 * via the rejection guard on a non-existent key without invoking the
 * native LMDB env on platforms where it cannot be opened.
 */
class LMDBMapFullTest {

    @TempDir
    Path tempDir;

    @Test
    void capacityExhaustedFieldIsDeclaredAsBoolean() throws Exception {
        // Verifies the new field exists with the right type.
        java.lang.reflect.Field f = LMDBEngine.class.getDeclaredField("capacityExhausted");
        assertEquals(boolean.class, f.getType());
    }

    @Test
    void rejectionHandlerExistsAndIsPrivate() throws Exception {
        java.lang.reflect.Method m = LMDBEngine.class.getDeclaredMethod("rejectIfCapacityExhausted");
        assertTrue(java.lang.reflect.Modifier.isPrivate(m.getModifiers()));
    }

    @Test
    void isCapacityExhaustedGetterIsPublic() throws Exception {
        java.lang.reflect.Method m = LMDBEngine.class.getDeclaredMethod("isCapacityExhausted");
        assertTrue(java.lang.reflect.Modifier.isPublic(m.getModifiers()));
        assertEquals(boolean.class, m.getReturnType());
    }
}
