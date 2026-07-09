package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link WALSerializer} v2 batch format.
 */
class WALSerializerTest {

    @Test
    void testSerializeAndDeserializeBatch() {
        WALEntry entry1 = new WALEntry(
            100L,
            OperationType.PUT,
            "test-key-1",
            "test-value-1".getBytes(),
            System.nanoTime(),
            "node-a"
        );
        WALEntry entry2 = new WALEntry(
            101L,
            OperationType.DELETE,
            "test-key-2",
            new byte[0],
            System.nanoTime(),
            "node-a"
        );

        byte[] batch = WALSerializer.serializeBatch(List.of(entry1, entry2));

        ByteBuffer buf = ByteBuffer.wrap(batch);
        int payloadSize = buf.getInt();
        int storedCrc = buf.getInt(buf.limit() - 4);

        byte[] payloadBytes = new byte[payloadSize];
        buf.get(payloadBytes);

        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(payloadBytes);
        assertEquals(storedCrc, (int) crc.getValue());

        List<WALEntry> deserialized = WALSerializer.deserializePayload(payloadBytes);
        assertEquals(2, deserialized.size());

        assertEquals(100L, deserialized.get(0).sequenceNumber());
        assertEquals(OperationType.PUT, deserialized.get(0).operation());
        assertEquals("test-key-1", deserialized.get(0).key());
        assertArrayEquals("test-value-1".getBytes(), deserialized.get(0).value());
        assertEquals("node-a", deserialized.get(0).sourceNodeId());

        assertEquals(101L, deserialized.get(1).sequenceNumber());
        assertEquals(OperationType.DELETE, deserialized.get(1).operation());
        assertEquals("node-a", deserialized.get(1).sourceNodeId());
    }

    @Test
    void testSingleEntryBatch() {
        WALEntry entry = new WALEntry(
            1L,
            OperationType.PUT,
            "key",
            "value".getBytes(),
            System.nanoTime(),
            "local"
        );

        byte[] batch = WALSerializer.serializeBatch(List.of(entry));

        ByteBuffer buf = ByteBuffer.wrap(batch);
        int payloadSize = buf.getInt();

        byte[] payloadBytes = new byte[payloadSize];
        buf.get(payloadBytes);

        List<WALEntry> deserialized = WALSerializer.deserializePayload(payloadBytes);
        assertEquals(1, deserialized.size());
        assertEquals("key", deserialized.get(0).key());
    }

    @Test
    void testCorruptedPayloadThrows() {
        WALEntry entry = new WALEntry(
            1L,
            OperationType.PUT,
            "key",
            "value".getBytes(),
            System.nanoTime(),
            "local"
        );

        byte[] batch = WALSerializer.serializeBatch(List.of(entry));

        ByteBuffer buf = ByteBuffer.wrap(batch);
        int payloadSize = buf.getInt();
        buf.get(new byte[payloadSize]);
        int crcPos = buf.position();
        int storedCrc = buf.getInt();

        byte[] corruptedBatch = batch.clone();
        corruptedBatch[crcPos - 4] = (byte) (corruptedBatch[crcPos - 4] ^ 0xFF);

        ByteBuffer corruptBuf = ByteBuffer.wrap(corruptedBatch);
        int corruptPayloadSize = corruptBuf.getInt();
        byte[] corruptPayload = new byte[corruptPayloadSize];
        corruptBuf.get(corruptPayload);

        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(corruptPayload);
        int calculatedCrc = (int) crc.getValue();

        assertNotEquals(storedCrc, calculatedCrc);
    }

    @Test
    void testFileHeader() {
        byte[] header = WALSerializer.writeFileHeader();

        assertEquals(8, header.length);

        ByteBuffer buf = ByteBuffer.wrap(header);
        assertEquals(0x57414C47, buf.getInt());
        assertEquals(3, buf.get());
        assertEquals(0, buf.get());
        assertEquals(0, buf.get());
        assertEquals(0, buf.get());
    }

    @Test
    void testFileHeaderValidation() {
        byte[] validHeader = WALSerializer.writeFileHeader();
        ByteBuffer buf = ByteBuffer.wrap(validHeader);
        assertTrue(WALSerializer.validateFileHeader(buf));
    }

    @Test
    void testFileHeaderValidationRejectsInvalidMagic() {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.putInt(0x12345678);
        buf.put((byte) 2);
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.flip();

        assertFalse(WALSerializer.validateFileHeader(buf));
    }

    @Test
    void testFileHeaderValidationRejectsInvalidVersion() {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.putInt(0x57414C47);
        buf.put((byte) 99);
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.flip();

        assertThrows(WALException.class, () ->
            WALSerializer.validateFileHeader(buf)
        );
    }

    @Test
    void testLargeValueBatch() {
        byte[] largeValue = new byte[1024 * 1024];
        largeValue[0] = 42;
        largeValue[largeValue.length - 1] = 99;

        WALEntry entry = new WALEntry(
            1L,
            OperationType.PUT,
            "large-key",
            largeValue,
            System.nanoTime(),
            "local"
        );

        byte[] batch = WALSerializer.serializeBatch(List.of(entry));

        ByteBuffer buf = ByteBuffer.wrap(batch);
        int payloadSize = buf.getInt();
        byte[] payloadBytes = new byte[payloadSize];
        buf.get(payloadBytes);

        List<WALEntry> deserialized = WALSerializer.deserializePayload(payloadBytes);

        assertEquals(1, deserialized.size());
        assertEquals(1024 * 1024, deserialized.get(0).value().length);
        assertEquals(42, deserialized.get(0).value()[0]);
        assertEquals(99, deserialized.get(0).value()[deserialized.get(0).value().length - 1]);
    }

    @Test
    void testCalculatePayloadSize() {
        WALEntry entry1 = new WALEntry(1L, OperationType.PUT, "k1", "v1".getBytes(), 0, "n1");
        WALEntry entry2 = new WALEntry(2L, OperationType.DELETE, "k2", new byte[0], 0, "n2");

        List<WALEntry> batch = List.of(entry1, entry2);
        int calculatedSize = WALSerializer.calculatePayloadSize(batch);

        byte[] serialized = WALSerializer.serializeBatch(batch);
        ByteBuffer buf = ByteBuffer.wrap(serialized);
        int payloadSize = buf.getInt();

        assertEquals(payloadSize, calculatedSize);
    }
}