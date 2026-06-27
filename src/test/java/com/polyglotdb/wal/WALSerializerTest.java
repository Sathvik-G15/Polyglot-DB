package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link WALSerializer}.
 *
 * <p>Covers the full serialize → deserialize round trip,
 * operation types, and corruption detection via CRC32.
 */
class WALSerializerTest {

    /**
     * Verify a PUT entry survives a full serialize/deserialize round trip.
     */
    @Test
    void testSerializeAndDeserialize() {
        WALEntry original = new WALEntry(
            100L,
            OperationType.PUT,
            "test-key",
            "test-value".getBytes(),
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(original);
        WALEntry deserialized = WALSerializer.deserialize(serialized);

        assertEquals(original.sequenceNumber(), deserialized.sequenceNumber());
        assertEquals(original.operation(), deserialized.operation());
        assertEquals(original.key(), deserialized.key());
        assertArrayEquals(original.value(), deserialized.value());
        assertEquals(original.timestampNanos(), deserialized.timestampNanos());
    }

    /**
     * Verify a DELETE entry round trips correctly and helper methods work.
     */
    @Test
    void testSerializeDelete() {
        WALEntry deleteEntry = new WALEntry(
            200L,
            OperationType.DELETE,
            "key-to-delete",
            new byte[0],
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(deleteEntry);
        WALEntry deserialized = WALSerializer.deserialize(serialized);

        assertEquals(OperationType.DELETE, deserialized.operation());
        assertTrue(deserialized.isDelete());
        assertFalse(deserialized.isPut());
    }

    /**
     * Verify that corrupting any payload byte causes a WALException.
     * Byte 10 is inside the payload past the 4-byte length prefix.
     */
    @Test
    void testCorruptedData() {
        WALEntry original = new WALEntry(
            100L,
            OperationType.PUT,
            "key",
            "value".getBytes(),
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(original);

        // Flip bits in payload area (byte 10 is past the length prefix)
        serialized[10] = (byte) (serialized[10] ^ 0xFF);

        assertThrows(WALException.class, () ->
            WALSerializer.deserialize(serialized)
        );
    }

    /**
     * Verify getSerializedSize returns the correct total byte count
     * matching the actual serialized array length.
     */
    @Test
    void testSerializedSize() {
        WALEntry entry = new WALEntry(
            1L,
            OperationType.PUT,
            "key",
            "value".getBytes(),
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(entry);
        int calculatedSize = WALSerializer.getSerializedSize(entry);

        assertEquals(serialized.length, calculatedSize);
    }

    /**
     * Verify that a null value in WALEntry is treated as empty byte array.
     */
    @Test
    void testNullValueTreatedAsEmpty() {
        WALEntry entry = new WALEntry(
            1L,
            OperationType.DELETE,
            "key",
            null,
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(entry);
        WALEntry deserialized = WALSerializer.deserialize(serialized);

        assertNotNull(deserialized.value());
        assertEquals(0, deserialized.value().length);
    }

    /**
     * Verify that a Unicode key survives serialization correctly.
     */
    @Test
    void testUnicodeKey() {
        WALEntry entry = new WALEntry(
            1L,
            OperationType.PUT,
            "키-유니코드",
            "value".getBytes(),
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(entry);
        WALEntry deserialized = WALSerializer.deserialize(serialized);

        assertEquals("키-유니코드", deserialized.key());
    }

    /**
     * Verify that a large value of 1MB round trips correctly.
     * Checks first and last byte to confirm no truncation.
     */
    @Test
    void testLargeValue() {
        byte[] largeValue = new byte[1024 * 1024];
        largeValue[0] = 42;
        largeValue[largeValue.length - 1] = 99;

        WALEntry entry = new WALEntry(
            1L,
            OperationType.PUT,
            "large-key",
            largeValue,
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(entry);
        WALEntry deserialized = WALSerializer.deserialize(serialized);

        assertEquals(1024 * 1024, deserialized.value().length);
        assertEquals(42, deserialized.value()[0]);
        assertEquals(99, deserialized.value()[deserialized.value().length - 1]);
    }
}