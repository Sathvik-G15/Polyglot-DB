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
 * MAGIC (4 bytes)   = 0xSECJRNL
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
public class SecondaryOverflowJournal {

    private static final Logger logger = LoggerFactory.getLogger(SecondaryOverflowJournal.class);

    private static final int MAGIC = Integer.parseUnsignedInt("SECJRNL", 36);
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
        this.file = new RandomAccessFile(path.toFile(), "rw");
        if (file.length() == 0) {
            writeHeader(0);
        } else {
            this.count = readHeader();
        }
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
        return 8 + 4 + 4 + 4 + 8 + 8 + 4
            + entry.key().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
            + entry.value().length;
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

    private void dropOldestHalf(int incomingSize) throws IOException {
        logger.info("SecondaryOverflowJournal {} exceeds max {} bytes. Dropping oldest entries.",
                path, maxBytes);
        int keepCount = count / 2;
        if (keepCount == 0) {
            file.setLength(HEADER_SIZE);
            writeHeader(0);
            count = 0;
            return;
        }

        file.seek(HEADER_SIZE);
        List<WALEntry> older = new ArrayList<>(keepCount);
        for (int i = 0; i < keepCount; i++) {
            older.add(readEntry());
        }

        List<WALEntry> newer = new ArrayList<>(count - keepCount);
        for (int i = keepCount; i < count; i++) {
            newer.add(readEntry());
        }

        file.setLength(HEADER_SIZE);
        writeHeader(newer.size());
        for (WALEntry e : newer) {
            writeEntry(e);
        }

        older.clear();
        logger.info("SecondaryOverflowJournal drop complete: kept {} entries, dropped {}",
                newer.size(), keepCount);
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