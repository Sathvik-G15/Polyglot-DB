package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Serializes and deserializes {@link WALEntry} objects to and from bytes.
 *
 * <p>Wire format (length-prefixed):
 * <pre>
 * [payloadLength(4)][seq(8)][op(1)][keyLen(4)][key][valLen(4)][value][timestamp(8)][crc32(4)]
 *  └─── 4 bytes ───└──────────────── payloadLength bytes ──────────────────────────────────┘
 * </pre>
 *
 * <p>The leading 4-byte length field tells the reader exactly how many
 * bytes to read for one complete entry. Without this, the reader cannot
 * find entry boundaries in the file.
 *
 * <p>CRC32 is calculated over all payload bytes except the crc field itself,
 * used to detect corruption on read.
 */
public class WALSerializer {

    /**
     * Payload size in bytes for fixed fields only.
     * seq(8) + op(1) + keyLen(4) + valLen(4) + timestamp(8) + crc(4) = 29
     */
    private static final int FIXED_PAYLOAD_SIZE = 8 + 1 + 4 + 4 + 8 + 4;

    /**
     * Size of the length prefix field in bytes.
     */
    private static final int LENGTH_PREFIX_SIZE = 4;

    /**
     * Private constructor - utility class, not meant to be instantiated.
     */
    private WALSerializer() {}

    /**
     * Serialize a WAL entry to bytes with a length prefix.
     *
     * <p>Format:
     * <pre>
     * [payloadLength(4)][seq(8)][op(1)][keyLen(4)][key][valLen(4)][value][timestamp(8)][crc32(4)]
     * </pre>
     *
     * @param entry the entry to serialize
     * @return the serialized bytes including the length prefix
     */
    public static byte[] serialize(WALEntry entry) {
        byte[] keyBytes = entry.key().getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = entry.value();

        // payload = everything after the 4-byte length prefix
        int payloadSize = FIXED_PAYLOAD_SIZE + keyBytes.length + valueBytes.length;

        // total = length prefix + payload
        ByteBuffer buffer = ByteBuffer.allocate(LENGTH_PREFIX_SIZE + payloadSize);

        // Write length prefix
        buffer.putInt(payloadSize);

        // Remember where payload starts for CRC calculation
        int payloadStart = buffer.position();

        // Write payload fields
        buffer.putLong(entry.sequenceNumber());
        buffer.put(entry.operation().getCode());
        buffer.putInt(keyBytes.length);
        buffer.put(keyBytes);
        buffer.putInt(valueBytes.length);
        buffer.put(valueBytes);
        buffer.putLong(entry.timestampNanos());

        // CRC over payload bytes excluding the crc field itself (last 4 bytes)
        int positionBeforeCrc = buffer.position();
        int crcDataLength = positionBeforeCrc - payloadStart;

        byte[] crcData = new byte[crcDataLength];
        buffer.position(payloadStart);
        buffer.get(crcData);

        CRC32 crc = new CRC32();
        crc.update(crcData);

        // Write CRC at end
        buffer.position(positionBeforeCrc);
        buffer.putInt((int) crc.getValue());

        return buffer.array();
    }

    /**
     * Deserialize bytes to a WAL entry.
     *
     * <p>Expects the full record including the 4-byte length prefix.
     * Verifies CRC32 before returning. Throws if data is corrupt.
     *
     * @param data the full serialized record bytes
     * @return the deserialized entry
     * @throws WALException if CRC verification fails
     */
    public static WALEntry deserialize(byte[] data) {
        ByteBuffer buffer = ByteBuffer.wrap(data);

        // Read and skip length prefix - caller already used it to read this many bytes
        int payloadSize = buffer.getInt();
        int payloadStart = buffer.position();

        // Read fields
        long sequenceNumber = buffer.getLong();
        OperationType operation = OperationType.fromCode(buffer.get());

        int keyLen = buffer.getInt();
        byte[] keyBytes = new byte[keyLen];
        buffer.get(keyBytes);
        String key = new String(keyBytes, StandardCharsets.UTF_8);

        int valueLen = buffer.getInt();
        byte[] value = new byte[valueLen];
        buffer.get(value);

        long timestamp = buffer.getLong();

        // Read expected CRC
        int expectedCrc = buffer.getInt();

        // Recalculate CRC over payload minus the crc field itself
        int crcDataLength = payloadSize - 4;
        byte[] crcData = new byte[crcDataLength];
        System.arraycopy(data, payloadStart, crcData, 0, crcDataLength);

        CRC32 crc = new CRC32();
        crc.update(crcData);
        int actualCrc = (int) crc.getValue();

        if (expectedCrc != actualCrc) {
            throw new WALException(
                "CRC mismatch - data is corrupt. Expected: "
                + expectedCrc + ", actual: " + actualCrc
            );
        }

        return new WALEntry(sequenceNumber, operation, key, value, timestamp);
    }

    /**
     * Calculate the total serialized size of an entry in bytes.
     * Includes the 4-byte length prefix.
     *
     * <p>Used by the WAL reader to allocate the correct buffer size
     * before reading an entry from disk.
     *
     * @param entry the entry to measure
     * @return total byte count including length prefix
     */
    public static int getSerializedSize(WALEntry entry) {
        int keyLen = entry.key().getBytes(StandardCharsets.UTF_8).length;
        int valueLen = entry.value().length;
        return LENGTH_PREFIX_SIZE + FIXED_PAYLOAD_SIZE + keyLen + valueLen;
    }
}