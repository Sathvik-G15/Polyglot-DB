package com.polyglotdb.wal;

import com.polyglotdb.core.OperationType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

public class WAL implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WAL.class);
    private static final long MAX_BATCH_SIZE = 100 * 1024 * 1024;

    private final Path walPath;
    private final Path checkpointPath;
    private final FileChannel channel;
    private final String localNodeId;
    private volatile boolean closed = false;
    private int detectedVersion = WALSerializer.WAL_VERSION;

    private final List<WALEntry> entriesCache = new ArrayList<>();
    private final Map<String, Long> lastSeenPerSource = new HashMap<>();

    /**
     * Default constructor for single-node / test usage.
     * Uses "local" as the default nodeId.
     */
    public WAL(Path walPath) throws WALException {
        this(walPath, "local");
    }

    /**
     * Constructor with explicit nodeId for replication mode.
     */
    public WAL(Path walPath, String localNodeId) throws WALException {
        this.walPath = walPath;
        this.checkpointPath = walPath.resolveSibling("checkpoint");
        this.localNodeId = localNodeId;

        try {
            Files.createDirectories(walPath.getParent());

            this.channel = FileChannel.open(
                walPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.READ
            );

            if (channel.size() == 0) {
                writeV3Header();
            } else {
                validateHeader();
            }

            readAll();

            logger.info("WAL opened at: {} localNodeId={} entries={} sources={}",
                walPath, localNodeId, entriesCache.size(), lastSeenPerSource.size());

        } catch (IOException e) {
            throw new WALException("Failed to open WAL at: " + walPath, e);
        }
    }

    private void writeV3Header() throws IOException {
        byte[] headerBytes = WALSerializer.writeFileHeader();
        channel.position(0);
        channel.write(ByteBuffer.wrap(headerBytes));
        channel.force(true);
    }

    private void validateHeader() throws WALException {
        try {
            channel.position(0);
            ByteBuffer headerBuf = ByteBuffer.allocate(WALSerializer.getFileHeaderSize());
            int read = 0;
            while (read < headerBuf.capacity()) {
                int n = channel.read(headerBuf);
                if (n == -1) break;
                if (n == 0) continue;
                read += n;
            }
            if (read < headerBuf.capacity()) {
                throw new WALException("Invalid or missing WAL header");
            }
            headerBuf.flip();
            if (!WALSerializer.validateFileHeader(headerBuf)) {
                throw new WALException("Invalid or missing WAL header");
            }
            // Rewind to read the version byte for deserializer dispatch
            headerBuf.position(0);
            this.detectedVersion = WALSerializer.readFileVersion(headerBuf);
        } catch (WALException e) {
            throw e;
        } catch (IOException e) {
            throw new WALException("Failed to validate WAL header", e);
        }
    }

    public synchronized long append(OperationType operation,
                                    String key,
                                    byte[] value) throws WALException {
        checkNotClosed();

        long seq = getNextSequence();
        WALEntry entry = new WALEntry(
            seq,
            operation,
            key,
            value,
            System.nanoTime(),
            localNodeId
        );

        appendBatch(List.of(entry));
        return seq;
    }

    public synchronized void appendBatch(List<WALEntry> entries) throws WALException {
        checkNotClosed();
        if (entries == null || entries.isEmpty()) return;

        // --- Duplicate / overlap trimming -----------------------------------
        // Find how many leading entries are already applied so we can skip
        // them instead of throwing a monotonicity error on re-delivery.
        String sourceId   = entries.get(0).sourceNodeId();
        long   walLastSeq = lastSeenPerSource.getOrDefault(sourceId, 0L);
        long   batchFirst = entries.get(0).sequenceNumber();

        if (batchFirst <= walLastSeq) {
            long overlap = walLastSeq - batchFirst + 1;
            if (overlap >= entries.size()) {
                // Entire batch already applied — silently ignore (idempotent).
                logger.debug("DUPLICATE_BATCH source={} batchFirst={} walLast={} — skipped",
                        sourceId, batchFirst, walLastSeq);
                return;
            }
            // Partial overlap — trim the already-applied prefix.
            entries = entries.subList((int) overlap, entries.size());
            logger.debug("PARTIAL_OVERLAP source={} trimmed {} entries, resuming seq={}",
                    sourceId, overlap, entries.get(0).sequenceNumber());
        }

        // --- Monotonicity check on the (trimmed) batch ----------------------
        Map<String, Long> tempLastSeen = new HashMap<>(lastSeenPerSource);
        for (WALEntry entry : entries) {
            String src     = entry.sourceNodeId();
            long   lastSeq = tempLastSeen.getOrDefault(src, 0L);
            if (entry.sequenceNumber() != lastSeq + 1) {
                throw new IllegalArgumentException(
                    "Monotonicity violation for " + src +
                    ": expected " + (lastSeq + 1) +
                    ", got " + entry.sequenceNumber()
                );
            }
            tempLastSeen.put(src, entry.sequenceNumber());
        }

        // --- Persist --------------------------------------------------------
        byte[] batch = WALSerializer.serializeBatch(entries);
        try {
            channel.position(channel.size());
            channel.write(ByteBuffer.wrap(batch));
            channel.force(true);
        } catch (IOException e) {
            throw new WALException("Failed to write batch", e);
        }

        for (WALEntry entry : entries) {
            entriesCache.add(entry);
            lastSeenPerSource.put(entry.sourceNodeId(), entry.sequenceNumber());
        }

        logger.debug("Appended batch of {} entries, lastSeenPerSource={}",
                entries.size(), lastSeenPerSource);
    }

    private long getNextSequence() {
        return lastSeenPerSource.getOrDefault(localNodeId, 0L) + 1;
    }

    public synchronized void sync() throws WALException {
        checkNotClosed();
        try {
            channel.force(true);
        } catch (IOException e) {
            throw new WALException("Failed to sync WAL", e);
        }
    }

    public synchronized List<WALEntry> readAll() throws WALException {
        entriesCache.clear();
        lastSeenPerSource.clear();

        try {
            channel.position(WALSerializer.getFileHeaderSize());

            while (true) {
                ByteBuffer lengthBuf = ByteBuffer.allocate(WALSerializer.getBatchHeaderSize());
                int n = channel.read(lengthBuf);
                if (n < 4) break;

                lengthBuf.flip();
                int payloadSize = lengthBuf.getInt();

                if (payloadSize <= 0 || payloadSize > MAX_BATCH_SIZE) break;

                byte[] payloadBytes = new byte[payloadSize];
                ByteBuffer payloadBuf = ByteBuffer.wrap(payloadBytes);
                int payloadRead = 0;
                while (payloadRead < payloadSize) {
                    n = channel.read(payloadBuf);
                    if (n == -1) break;
                    if (n == 0) continue;
                    payloadRead += n;
                }
                if (payloadRead < payloadSize) break;

                ByteBuffer crcBuf = ByteBuffer.allocate(WALSerializer.getBatchCrcSize());
                if (channel.read(crcBuf) < 4) break;
                crcBuf.flip();
                int storedCrc = crcBuf.getInt();

                CRC32 crc = new CRC32();
                crc.update(payloadBytes);
                if ((int) crc.getValue() != storedCrc) {
                    logger.warn("Batch CRC mismatch at entry {} - stopping recovery",
                        entriesCache.size());
                    break;
                }

                List<WALEntry> batch = WALSerializer.deserializePayload(payloadBytes, detectedVersion);
                for (WALEntry entry : batch) {
                    entriesCache.add(entry);
                    lastSeenPerSource.merge(entry.sourceNodeId(), entry.sequenceNumber(),
                        Math::max);
                }
            }
        } catch (IOException e) {
            throw new WALException("Failed to read WAL", e);
        }

        logger.info("WAL recovery complete: {} entries, {} sources, lastSeenPerSource={}",
            entriesCache.size(), lastSeenPerSource.size(), lastSeenPerSource);

        return Collections.unmodifiableList(entriesCache);
    }

    public synchronized List<WALEntry> readFrom(long fromSequence) {
        List<WALEntry> result = new ArrayList<>();
        for (WALEntry entry : entriesCache) {
            if (entry.sequenceNumber() >= fromSequence) {
                result.add(entry);
            }
        }
        return result;
    }

    /**
     * Stream the post-checkpoint WAL entries to a chunk consumer in batches
     * of at most {@code chunkSize}. Bounded memory usage — the entire backlog
     * is never materialized into a single list.
     *
     * <p>This is intended for rehydration paths that must process large WAL
     * backlogs without spiking heap usage.
     *
     * <p>If {@code fromSequence < 0}, the iteration starts at sequence 0.
     * The consumer may be invoked 0..N times with the empty list — implementations
     * must tolerate an empty final invocation if they want to know the boundary.
     *
     * <p>Order matches {@link #readFrom(long)} (cache iteration order).
     *
     * @param fromSequence  first sequence number to include (inclusive)
     * @param chunkSize     maximum entries per chunk (≥ 1)
     * @param consumer      invoked once per non-empty chunk; never receives null
     * @return number of entries delivered in total
     */
    public synchronized long drainFrom(long fromSequence,
                                       int chunkSize,
                                       java.util.function.Consumer<List<WALEntry>> consumer) {
        if (chunkSize < 1) {
            throw new IllegalArgumentException("chunkSize must be >= 1, got " + chunkSize);
        }
        long delivered = 0;
        List<WALEntry> chunk = new ArrayList<>(chunkSize);
        for (WALEntry entry : entriesCache) {
            if (entry.sequenceNumber() < fromSequence) continue;
            chunk.add(entry);
            if (chunk.size() >= chunkSize) {
                consumer.accept(chunk);
                delivered += chunk.size();
                chunk = new ArrayList<>(chunkSize);
            }
        }
        if (!chunk.isEmpty()) {
            consumer.accept(chunk);
            delivered += chunk.size();
        }
        return delivered;
    }

    public synchronized List<WALEntry> readRange(String sourceId,
                                                  long fromSeq,
                                                  int limit) {
        List<WALEntry> result = new ArrayList<>(limit);
        for (WALEntry entry : entriesCache) {
            if (!entry.sourceNodeId().equals(sourceId)) continue;
            if (entry.sequenceNumber() < fromSeq) continue;
            result.add(entry);
            if (result.size() == limit) break;
        }
        return result;
    }

    public synchronized void markCheckpoint(long confirmedSequence) throws WALException {
        try {
            Path tmp = checkpointPath.resolveSibling("checkpoint.tmp");
            Files.writeString(tmp, String.valueOf(confirmedSequence));
            Files.move(tmp, checkpointPath, StandardCopyOption.ATOMIC_MOVE);
            logger.info("Checkpoint written at sequence: {}", confirmedSequence);
        } catch (IOException e) {
            throw new WALException("Failed to write checkpoint", e);
        }
    }

    public synchronized long readCheckpoint() {
        try {
            if (Files.exists(checkpointPath)) {
                return Long.parseLong(Files.readString(checkpointPath).trim());
            }
        } catch (IOException | NumberFormatException e) {
            logger.warn("Could not read checkpoint: {}", e.getMessage());
        }
        return 0L;
    }

    public synchronized long getCurrentSequence() {
        return lastSeenPerSource.getOrDefault(localNodeId, 0L);
    }

    public synchronized long getCurrentSequence(String sourceId) {
        return lastSeenPerSource.getOrDefault(sourceId, 0L);
    }

    public Path getWalPath() {
        return walPath;
    }

    /**
     * Returns the sequence number of the oldest entry still retained in the
     * WAL cache. This is the floor for safe WAL reads — entries below this
     * sequence may have been truncated.
     *
     * <p>Used by the WAL truncator to determine safe truncation boundaries.
     * Returns {@code 0L} when the WAL cache is empty.
     *
     * @return the minimum sequence number in the cache, or 0 if cache is empty
     */
    public synchronized long minAvailableSeq() {
        if (entriesCache.isEmpty()) return 0L;
        return entriesCache.get(0).sequenceNumber();
    }

    @Override
    public synchronized void close() throws WALException {
        if (closed) return;
        try {
            channel.force(true);
            channel.close();
            closed = true;
            entriesCache.clear();
            logger.info("WAL closed");
        } catch (IOException e) {
            throw new WALException("Failed to close WAL", e);
        }
    }

    private void checkNotClosed() {
        if (closed) throw new WALException("WAL is closed");
    }
}