package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

import static java.nio.charset.StandardCharsets.UTF_8;

public class WALSerializer {

    static final int WAL_MAGIC = 0x57414C47;
    static final byte WAL_VERSION = 3;
    static final int FILE_HEADER_SIZE = 8;
    static final int BATCH_LENGTH_SIZE = 4;
    static final int BATCH_CRC_SIZE = 4;

    private WALSerializer() {}

    public static byte[] serializeBatch(List<WALEntry> entries) {
        int payloadSize = calculatePayloadSize(entries);
        int totalSize = BATCH_LENGTH_SIZE + payloadSize + BATCH_CRC_SIZE;

        ByteBuffer buf = ByteBuffer.allocate(totalSize);
        buf.putInt(payloadSize);

        buf.putInt(entries.size());
        for (WALEntry e : entries) {
            serializeEntry(e, buf);
        }

        CRC32 crc = new CRC32();
        int payloadStart = BATCH_LENGTH_SIZE;
        crc.update(buf.array(), payloadStart, payloadSize);
        buf.putInt(payloadStart + payloadSize, (int) crc.getValue());

        return buf.array();
    }
    public static byte[] serializePayloadOnly(List<WALEntry> entries) {
    int payloadSize = calculatePayloadSize(entries);
    ByteBuffer buf = ByteBuffer.allocate(payloadSize);

    buf.putInt(entries.size());
    for (WALEntry e : entries) {
        serializeEntry(e, buf);
    }

    return buf.array();
    }

    private static void serializeEntry(WALEntry e, ByteBuffer buf) {
        buf.putLong(e.sequenceNumber());
        byte[] sourceIdBytes = e.sourceNodeId().getBytes(UTF_8);
        buf.putShort((short) sourceIdBytes.length);
        buf.put(sourceIdBytes);
        buf.put(e.operation().getCode());
        byte[] keyBytes = e.key().getBytes(UTF_8);
        buf.putInt(keyBytes.length);
        buf.put(keyBytes);
        byte[] valueBytes = e.value();
        buf.putInt(valueBytes.length);
        buf.put(valueBytes);
        buf.putLong(e.timestampNanos());
        buf.putLong(e.leaderEpoch());
    }

    public static List<WALEntry> deserializePayload(byte[] payloadBytes) {
        return deserializePayload(payloadBytes, WAL_VERSION);
    }

    /**
     * Deserialize WAL entries from a payload, using the specified file format version.
     *
     * @param payloadBytes  raw payload bytes
     * @param fileVersion   the WAL file format version ({@code 2} or {@code 3}).
     *                      v3 entries include an extra 8-byte leaderEpoch field per entry.
     * @return list of deserialized entries
     */
    public static List<WALEntry> deserializePayload(byte[] payloadBytes, int fileVersion) {
        ByteBuffer parseBuf = ByteBuffer.wrap(payloadBytes);
        int entryCount = parseBuf.getInt();
        List<WALEntry> entries = new ArrayList<>(entryCount);

        for (int i = 0; i < entryCount; i++) {
            entries.add(deserializeEntry(parseBuf, fileVersion));
        }
        return entries;
    }

    private static WALEntry deserializeEntry(ByteBuffer buf) {
        return deserializeEntry(buf, WAL_VERSION);
    }

    private static WALEntry deserializeEntry(ByteBuffer buf, int fileVersion) {
        long seq = buf.getLong();
        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        String sourceId = new String(sourceIdBytes, UTF_8);
        OperationType op = OperationType.fromCode(buf.get());
        int keyLen = buf.getInt();
        byte[] keyBytes = new byte[keyLen];
        buf.get(keyBytes);
        String key = new String(keyBytes, UTF_8);
        int valueLen = buf.getInt();
        byte[] valueBytes = new byte[valueLen];
        buf.get(valueBytes);
        long timestamp = buf.getLong();
        long leaderEpoch = (fileVersion >= 3) ? buf.getLong() : WALEntry.DEFAULT_EPOCH;
        return new WALEntry(seq, op, key, valueBytes, timestamp, sourceId, leaderEpoch);
    }

    public static int calculatePayloadSize(List<WALEntry> entries) {
        int size = 4;
        for (WALEntry e : entries) {
            size += 8;
            byte[] sourceIdBytes = e.sourceNodeId().getBytes(UTF_8);
            size += 2 + sourceIdBytes.length;
            size += 1;
            byte[] keyBytes = e.key().getBytes(UTF_8);
            size += 4 + keyBytes.length;
            size += 4 + e.value().length;
            size += 8;
            size += 8; // leaderEpoch for v3
        }
        return size;
    }

    public static byte[] writeFileHeader() {
        ByteBuffer buf = ByteBuffer.allocate(FILE_HEADER_SIZE);
        buf.putInt(WAL_MAGIC);
        buf.put(WAL_VERSION);
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.put((byte) 0);
        return buf.array();
    }

    public static boolean validateFileHeader(ByteBuffer buf) {
        if (buf.remaining() < FILE_HEADER_SIZE) return false;
        int magic = buf.getInt();
        if (magic != WAL_MAGIC) return false;
        byte version = buf.get();
        if (version != WAL_VERSION && version != 2) {
            // v3 reader accepts v2 files (backward compat); v2 reader rejects v3.
            throw new WALException("Unsupported WAL version: " + version);
        }
        buf.get();
        buf.get();
        buf.get();
        return true;
    }

    /**
     * Return the version byte currently encoded in a file header.
     * Throws if the header is invalid or too short.
     */
    public static int readFileVersion(ByteBuffer buf) {
        if (buf.remaining() < FILE_HEADER_SIZE) {
            throw new WALException("File header too short");
        }
        buf.getInt(); // magic
        byte version = buf.get();
        return version;
    }

    public static int getFileHeaderSize() {
        return FILE_HEADER_SIZE;
    }

    public static int getBatchHeaderSize() {
        return BATCH_LENGTH_SIZE;
    }

    public static int getBatchCrcSize() {
        return BATCH_CRC_SIZE;
    }
}