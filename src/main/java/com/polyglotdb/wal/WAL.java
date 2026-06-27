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
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Write-Ahead Log for durability.
 *
 * <p>Every mutation (PUT or DELETE) is written here before being
 * applied to the storage engine. On restart, unconfirmed entries
 * are replayed to bring the engine back to a consistent state.
 *
 * <p>Write order that must always be followed:
 * <pre>
 * 1. wal.append()   - write to WAL file
 * 2. wal.sync()     - fsync to disk
 * 3. index.put()    - update in-memory index
 * 4. engine.put()   - write to storage engine
 * </pre>
 *
 * <p>File format - each record is length-prefixed so the reader
 * always knows exactly how many bytes to read for one entry:
 * <pre>
 * [payloadLength(4)][seq(8)][op(1)][keyLen(4)][key][valLen(4)][value][timestamp(8)][crc32(4)]
 *  └─── 4 bytes ───└──────────────── payloadLength bytes ──────────────────────────────────┘
 * </pre>
 *
 * <p>Recovery behaviour:
 * <ul>
 *   <li>Truncated entry (crash mid-write) - stop here, entry was never complete</li>
 *   <li>CRC mismatch (corruption) - stop here, do not replay corrupt data</li>
 *   <li>Clean EOF - normal end of file</li>
 * </ul>
 *
 * <p>Thread safety: all public methods are synchronized on {@code this}.
 */
public class WAL implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(WAL.class);

    /**
     * Maximum allowed payload size in bytes.
     * Protects against corrupt length values causing huge allocations.
     * Set to 100MB - no single WAL entry should ever be this large.
     */
    private static final int MAX_PAYLOAD_SIZE = 100 * 1024 * 1024;

    private final Path walPath;
    private final Path checkpointPath;
    private final FileChannel channel;
    private final AtomicLong sequenceNumber;
    private volatile boolean closed = false;

    /**
     * Open or create a WAL file at the given path.
     *
     * <p>If the file already exists, reads all entries to restore
     * the sequence number to where it left off. This ensures that
     * after a restart, new entries continue from the correct sequence
     * number rather than restarting from 1.
     *
     * @param walPath path to the WAL file (not a directory)
     * @throws WALException if the directory cannot be created,
     *                      or if the file cannot be opened
     */
    public WAL(Path walPath) throws WALException {
        this.walPath = walPath;
        this.checkpointPath = walPath.resolveSibling("checkpoint");

        try {
            Files.createDirectories(walPath.getParent());

            this.channel = FileChannel.open(
                walPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.READ
            );

            // Restore sequence number from existing entries
            List<WALEntry> existing = readAll();
            long lastSeq = existing.isEmpty() ? 0L :
                existing.get(existing.size() - 1).sequenceNumber();
            this.sequenceNumber = new AtomicLong(lastSeq);

            logger.info("WAL opened at: {} with {} existing entries, last seq: {}",
                walPath, existing.size(), lastSeq);

        } catch (IOException e) {
            throw new WALException("Failed to open WAL at: " + walPath, e);
        }
    }

    /**
     * Append a new entry to the WAL file.
     *
     * <p>Sequence number assignment and file write are inside one
     * synchronized block. This prevents two threads from:
     * <ul>
     *   <li>Getting the same sequence number</li>
     *   <li>Writing entries out of sequence order in the file</li>
     * </ul>
     *
     * <p>If the file write fails, the sequence number is rolled back
     * so recovery does not see a gap in the sequence.
     *
     * <p>Note: this method does not call {@link #sync()}. The caller
     * must call sync() after append() to guarantee durability.
     *
     * @param operation the operation type (PUT or DELETE)
     * @param key       the key, must not be null or empty
     * @param value     the value bytes for PUT, empty array for DELETE
     * @return the sequence number assigned to this entry
     * @throws WALException if the WAL is closed or the write fails
     */
    public synchronized long append(OperationType operation,
                                    String key,
                                    byte[] value) throws WALException {
        checkNotClosed();

        long seq = sequenceNumber.incrementAndGet();

        WALEntry entry = new WALEntry(
            seq,
            operation,
            key,
            value,
            System.nanoTime()
        );

        byte[] serialized = WALSerializer.serialize(entry);
        ByteBuffer buffer = ByteBuffer.wrap(serialized);

        try {
            channel.position(channel.size());
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        } catch (IOException e) {
            // Roll back so recovery does not see a sequence gap
            sequenceNumber.decrementAndGet();
            throw new WALException("Failed to append entry for key: " + key, e);
        }

        return seq;
    }

    /**
     * Force all written bytes to physical storage (fsync).
     *
     * <p>Must be called after every {@link #append} or batch of appends
     * to guarantee durability. Without this, a power loss can discard
     * entries that are still in the OS page cache.
     *
     * <p>Passing {@code true} to {@link FileChannel#force} also syncs
     * file metadata (size, modification time) not just data.
     *
     * @throws WALException if the WAL is closed or fsync fails
     */
    public synchronized void sync() throws WALException {
        checkNotClosed();
        try {
            channel.force(true);
        } catch (IOException e) {
            throw new WALException("Failed to sync WAL to disk", e);
        }
    }

    /**
     * Read all valid entries from the WAL file starting from the beginning.
     *
     * <p>Uses length-prefixed parsing:
     * <ol>
     *   <li>Read 4 bytes → payload length</li>
     *   <li>Read exactly that many bytes → one complete entry</li>
     *   <li>Deserialize and verify CRC32</li>
     *   <li>Repeat until EOF or error</li>
     * </ol>
     *
     * <p>Stops and returns what was collected so far on:
     * <ul>
     *   <li>Clean EOF - normal case</li>
     *   <li>Truncated length prefix - crash during write header</li>
     *   <li>Truncated payload - crash during write body</li>
     *   <li>Invalid payload size - corrupt length field</li>
     *   <li>CRC mismatch - corrupt payload bytes</li>
     * </ul>
     *
     * <p>Stopping at the first corrupt entry is safe because entries
     * after a corruption point cannot be trusted.
     *
     * @return all valid entries in sequence order, never null
     * @throws WALException if an I/O error occurs reading the file
     */
    public synchronized List<WALEntry> readAll() throws WALException {
        List<WALEntry> entries = new ArrayList<>();

        try {
            channel.position(0);
            ByteBuffer lengthBuf = ByteBuffer.allocate(4);

            while (true) {
                // Step 1 - read the 4-byte length prefix
                lengthBuf.clear();
                int bytesRead = channel.read(lengthBuf);

                if (bytesRead == -1 || bytesRead == 0) {
                    break; // clean EOF
                }

                if (bytesRead < 4) {
                    logger.warn("Truncated length prefix - stopping recovery. " +
                        "Entries recovered: {}", entries.size());
                    break;
                }

                lengthBuf.flip();
                int payloadSize = lengthBuf.getInt();

                // Guard against corrupt length values
                if (payloadSize <= 0 || payloadSize > MAX_PAYLOAD_SIZE) {
                    logger.warn("Invalid payload size {} at entry {} - " +
                        "WAL may be corrupt", payloadSize, entries.size());
                    break;
                }

                // Step 2 - read exactly payloadSize bytes
                ByteBuffer payloadBuf = ByteBuffer.allocate(payloadSize);
                int payloadRead = channel.read(payloadBuf);

                if (payloadRead < payloadSize) {
                    logger.warn("Truncated payload at entry {} - " +
                        "crash during write. Entries recovered: {}",
                        entries.size(), entries.size());
                    break;
                }

                // Step 3 - reconstruct full record and deserialize
                byte[] fullRecord = new byte[4 + payloadSize];
                lengthBuf.rewind();
                lengthBuf.get(fullRecord, 0, 4);
                payloadBuf.flip();
                payloadBuf.get(fullRecord, 4, payloadSize);

                try {
                    WALEntry entry = WALSerializer.deserialize(fullRecord);
                    entries.add(entry);
                } catch (WALException e) {
                    logger.warn("CRC mismatch at entry {} - stopping recovery: {}",
                        entries.size(), e.getMessage());
                    break;
                }
            }

        } catch (IOException e) {
            throw new WALException("Failed to read WAL at: " + walPath, e);
        }

        return entries;
    }

    /**
     * Read all entries with sequence number at or above {@code fromSequence}.
     *
     * <p>Used by the sync worker to find entries not yet applied
     * to a secondary engine. The sync worker persists its own
     * checkpoint so it knows which sequence to resume from after restart.
     *
     * <p>This method reads the entire file then filters. For large WAL files
     * a future optimisation would seek directly to the target sequence.
     *
     * @param fromSequence the sequence number to start from (inclusive)
     * @return entries from that sequence number onward, never null
     * @throws WALException if reading fails
     */
    public synchronized List<WALEntry> readFrom(long fromSequence)
            throws WALException {
        List<WALEntry> result = new ArrayList<>();
        for (WALEntry entry : readAll()) {
            if (entry.sequenceNumber() >= fromSequence) {
                result.add(entry);
            }
        }
        return result;
    }

    /**
     * Write a checkpoint marker to disk recording that all entries
     * up to and including {@code confirmedSequence} have been safely
     * applied to the primary storage engine.
     *
     * <p>On next startup, {@link #readCheckpoint()} returns this value
     * so recovery only replays entries after this point rather than
     * replaying the entire WAL from the beginning.
     *
     * <p>Uses atomic write (write to temp file then rename) to ensure
     * the checkpoint file is never partially written. A crash between
     * write and rename leaves the old checkpoint file intact.
     *
     * @param confirmedSequence the last sequence number confirmed applied
     * @throws WALException if the checkpoint file cannot be written
     */
    public void markCheckpoint(long confirmedSequence) throws WALException {
        try {
            Path tmp = checkpointPath.resolveSibling("checkpoint.tmp");
            Files.writeString(tmp, String.valueOf(confirmedSequence));
            Files.move(tmp, checkpointPath, StandardCopyOption.ATOMIC_MOVE);
            logger.info("Checkpoint written at sequence: {}", confirmedSequence);
        } catch (IOException e) {
            throw new WALException("Failed to write checkpoint", e);
        }
    }

    /**
     * Read the last confirmed checkpoint sequence number from disk.
     *
     * <p>Returns {@code 0} if no checkpoint file exists, which means
     * this is either a first-ever startup or the checkpoint was never
     * written. In that case recovery replays from the beginning of the WAL.
     *
     * @return last checkpointed sequence number, or {@code 0} if none exists
     */
    public long readCheckpoint() {
        try {
            if (Files.exists(checkpointPath)) {
                String content = Files.readString(checkpointPath).trim();
                return Long.parseLong(content);
            }
        } catch (IOException e) {
            logger.warn("Could not read checkpoint file at: {} - starting from 0",
                checkpointPath, e);
        } catch (NumberFormatException e) {
            logger.warn("Corrupt checkpoint file at: {} - starting from 0",
                checkpointPath, e);
        }
        return 0L;
    }

    /**
     * Get the sequence number of the last entry appended to this WAL.
     * Returns {@code 0} if nothing has been appended yet.
     *
     * @return current sequence number
     */
    public long getCurrentSequence() {
        return sequenceNumber.get();
    }

    /**
     * Flush pending writes to disk and close the file channel.
     *
     * <p>Idempotent - safe to call multiple times. Second and subsequent
     * calls return immediately without doing anything.
     *
     * @throws WALException if the final sync or channel close fails
     */
    @Override
    public synchronized void close() throws WALException {
        if (closed) {
            return;
        }
        try {
            channel.force(true);
            channel.close();
            closed = true;
            logger.info("WAL closed at: {}", walPath);
        } catch (IOException e) {
            throw new WALException("Failed to close WAL at: " + walPath, e);
        }
    }

    /**
     * Throws {@link WALException} if this WAL has been closed.
     * Called at the start of every public method that requires an open WAL.
     */
    private void checkNotClosed() {
        if (closed) {
            throw new WALException("WAL is closed: " + walPath);
        }
    }
}