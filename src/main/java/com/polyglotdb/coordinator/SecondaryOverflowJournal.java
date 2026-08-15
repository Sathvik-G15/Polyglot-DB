package com.polyglotdb.coordinator;

import com.polyglotdb.core.OperationType;
import com.polyglotdb.wal.WALEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Append-only overflow journal for the secondary engine queue.
 *
 * <p>When {@link WriteCoordinator}'s secondary queue is full, writes
 * that would otherwise be silently dropped are appended here instead.
 * On KVStore startup, {@link SyncWorker} drains this journal before
 * consuming the live queue, ensuring no overflow entry is permanently
 * lost across crashes.
 *
 * <p>The journal is bounded (default 8 MB). When a new entry would
 * exceed the bound, the oldest half of the entries aredropped to free
 * space ("drop-oldest" policy, which preserves the freshest writes).
 *
 * <p>File format:
 * <pre>
 * MAGIC (4 bytes)   = 0xSECJRN
 * VERSION (4 bytes) = 1
 * COUNT  (4 bytes) = number of valid entries
 * then COUNT entries each:
 *   SEQ        (8 bytes)
 *   OP         (4 bytes, ordinal)
 *   KEY_LEN    (4 bytes)
 *   VAL_LEN    (4 bytes)
 *   TS_NANOS   (8 bytes)
 *   LEADER_EPOCH (8 bytes)
 *   SRC_LEN    (4 bytes)
 *   KEY        (KEY_LEN bytes, UTF-8)
 *   VALUE      (VAL_LEN bytes)
 * </pre>
 */
public class SecondaryOverflowJournal implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(SecondaryOverflowJournal.class);

    private static final int MAGIC = Integer.parseUnsignedInt("SECJRN", 36);
    private static final int VERSION = 1;
    private static final int HEADER_SIZE = 12; // MAGIC + VERSION + COUNT
    private static final long DEFAULT_MAX_BYTES = 8 * 1024 * 1024; // 8 MB

    private final Path path;
    private final long maxBytes;
    private final RandomAccessFile file;
    private int count;

    public SecondaryOverflowJournal(Path dir) throws IOException {
        this(dir, DEFAULT_MAX_BYTES);
    }

    public SecondaryOverflowJournal(Path dir, long maxBytes) throws IOException {
        this.path = dir.resolve("secondary-overflow.journal");
        this.maxBytes = maxBytes;
        // Phase-3 audit fix: open the RandomAccessFile in a local so a
        // throw from writeHeader/readHeader does not leak the native
        // file handle (the previous code set `this.file` and let the
        // exception propagate, leaving the FD open).
        RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw");
        int initialCount;
        try {
            if (raf.length() == 0) {
                raf.seek(0);
                raf.writeInt(MAGIC);
                raf.writeInt(VERSION);
                raf.writeInt(0);
                initialCount = 0;
            } else {
                raf.seek(0);
                int magic = raf.readInt();
                if (magic != MAGIC) {
                    logger.warn("SecondaryOverflowJournal {} has unknown magic {}. Resetting.",
                            path, Integer.toHexString(magic));
                    raf.seek(0);
                    raf.writeInt(MAGIC);
                    raf.writeInt(VERSION);
                    raf.writeInt(0);
                    initialCount = 0;
                } else {
                    int ver = raf.readInt();
                    if (ver != VERSION) {
                        logger.warn("SecondaryOverflowJournal {} version {} unsupported. Resetting.",
                                path, ver);
                        raf.seek(0);
                        raf.writeInt(MAGIC);
                        raf.writeInt(VERSION);
                        raf.writeInt(0);
                        initialCount = 0;
                    } else {
                        initialCount = raf.readInt();
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            try { raf.close(); } catch (IOException ignored) { }
            throw e;
        }
        this.file = raf;
        this.count = initialCount;
    }

    private void writeHeader(int count) throws IOException {
        file.seek(0);
        file.writeInt(MAGIC);
        file.writeInt(VERSION);
        file.writeInt(count);
    }

    private int readHeader() throws IOException {
        file.seek(0);
        int magic = file.readInt();
        if (magic != MAGIC) {
            logger.warn("SecondaryOverflowJournal {} has unknown magic {}. Resetting.",
                    path, Integer.toHexString(magic));
            writeHeader(0);
            return 0;
        }
        int ver = file.readInt();
        if (ver != VERSION) {
            logger.warn("SecondaryOverflowJournal {} version {} unsupported. Resetting.",
                    path, ver);
            writeHeader(0);
            return 0;
        }
        return file.readInt();
    }

    public void append(WALEntry entry) throws IOException {
        if (entry.value().length > Integer.MAX_VALUE ||
            entry.key().length() > Integer.MAX_VALUE) {
            logger.warn("Entry too large to journal, dropping: key={}", entry.key());
            return;
        }

        int entrySize = estimateEntrySize(entry);
        long currentSize = file.length();
        long newSize = currentSize + entrySize;

        if (newSize > maxBytes) {
            dropOldestHalf(entrySize);
        }

        file.seek(file.length());
        writeEntry(entry);
        count++;
        writeHeader(count);
    }

    private int estimateEntrySize(WALEntry entry) {
        int srcLen = entry.sourceNodeId().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        // BUG-N4 FIX: include srcLen bytes in the size estimate.
        // The previous estimate omitted the srcBytes payload, causing the
        // capacity guard to undercount entry sizes and allow the file to
        // grow beyond maxBytes before triggering dropOldestHalf.
        return 8 + 4 + 4 + 4 + 8 + 8 + 4
            + entry.key().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
            + entry.value().length
            + srcLen;
    }

    private void writeEntry(WALEntry entry) throws IOException {
        byte[] keyBytes = entry.key().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] valBytes = entry.value();
        byte[] srcBytes = entry.sourceNodeId().getBytes(java.nio.charset.StandardCharsets.UTF_8);

        file.writeLong(entry.sequenceNumber());
        file.writeInt(entry.operation().ordinal());
        file.writeInt(keyBytes.length);
        file.writeInt(valBytes.length);
        file.writeLong(entry.timestampNanos());
        file.writeLong(entry.leaderEpoch());
        file.writeInt(srcBytes.length);
        file.write(keyBytes);
        file.write(valBytes);
        // BUG-N4 FIX: srcBytes content was never written to disk.
        // readEntry() called file.readFully(srcBytes) expecting these bytes
        // but would instead consume the next entry's bytes, corrupting
        // sourceNodeId for every overflow entry deserialized after a restart.
        file.write(srcBytes);
    }

    private WALEntry readEntry() throws IOException {
        long seq = file.readLong();
        int opOrd = file.readInt();
        int keyLen = file.readInt();
        int valLen = file.readInt();
        long ts = file.readLong();
        long epoch = file.readLong();
        int srcLen = file.readInt();
        byte[] keyBytes = new byte[keyLen];
        byte[] valBytes = new byte[valLen];
        byte[] srcBytes = new byte[srcLen];
        file.readFully(keyBytes);
        file.readFully(valBytes);
        file.readFully(srcBytes);

        return new WALEntry(
            seq,
            OperationType.values()[opOrd],
            new String(keyBytes, java.nio.charset.StandardCharsets.UTF_8),
            valBytes,
            ts,
            new String(srcBytes, java.nio.charset.StandardCharsets.UTF_8),
            epoch
        );
    }

    private void skipEntry() throws IOException {
        file.skipBytes(8 + 4); // seq + opOrd
        int keyLen = file.readInt();
        int valLen = file.readInt();
        file.skipBytes(8 + 8); // ts + epoch
        int srcLen = file.readInt();
        file.skipBytes(keyLen + valLen + srcLen);
    }

    private void dropOldestHalf(int incomingSize) throws IOException {
        logger.info("SecondaryOverflowJournal {} exceeds max {} bytes. Dropping oldest entries.",
                path, maxBytes);
        int droppedCount = count / 2;
        int keepCount = count - droppedCount;
        if (keepCount == 0) {
            file.setLength(HEADER_SIZE);
            writeHeader(0);
            count = 0;
            return;
        }

        file.seek(HEADER_SIZE);
        // BUG-5 FIX: skip the dropped entries without allocating memory or deserializing objects.
        for (int i = 0; i < droppedCount; i++) {
            skipEntry();
        }

        List<WALEntry> newer = new ArrayList<>(keepCount);
        for (int i = 0; i < keepCount; i++) {
            newer.add(readEntry());
        }

        file.setLength(HEADER_SIZE);
        writeHeader(newer.size());
        for (WALEntry e : newer) {
            writeEntry(e);
        }

        count = newer.size();
        logger.info("SecondaryOverflowJournal drop complete: kept {} entries, dropped {}",
                newer.size(), droppedCount);
    }

    public void drainAll(Consumer<List<WALEntry>> consumer) throws IOException {
        if (count == 0) {
            return;
        }
        List<WALEntry> batch = new ArrayList<>(100);
        file.seek(HEADER_SIZE);
        for (int i = 0; i < count; i++) {
            WALEntry entry = readEntry();
            batch.add(entry);
            if (batch.size() == 100) {
                consumer.accept(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            consumer.accept(batch);
        }

        file.setLength(HEADER_SIZE);
        writeHeader(0);
        count = 0;
        logger.info("SecondaryOverflowJournal drained all entries");
    }

    public int entryCount() {
        return count;
    }

    public void close() throws IOException {
        file.close();
    }
}