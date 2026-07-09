package com.polyglotdb.coordinator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Manages the durable checkpoint for the SyncWorker.
 * Records the sequence number of the last successfully synced batch.
 *
 * <p>Uses atomic file moves to ensure the checkpoint is never corrupted
 * during a crash.
 */
public class SyncCheckpoint {
    private static final Logger logger = LoggerFactory.getLogger(SyncCheckpoint.class);
    private final Path checkpointPath;

    public SyncCheckpoint(Path dataDir) {
        this.checkpointPath = dataDir.resolve("sync_checkpoint.meta");
    }

    /**
     * Reads the last synced sequence number from the checkpoint file.
     *
     * @return the sequence number, or 0 if no checkpoint exists
     */
    public long readCheckpoint() {
        if (!Files.exists(checkpointPath)) {
            return 0;
        }
        try {
            String content = Files.readString(checkpointPath).trim();
            if (content.isEmpty()) return 0;
            return Long.parseLong(content);
        } catch (Exception e) {
            logger.warn("Could not read sync checkpoint at {} - starting from 0", checkpointPath, e);
            return 0;
        }
    }

    /**
     * Atomically writes the sequence number to the checkpoint file.
     *
     * @param sequenceNumber the sequence number to write
     */
    public void writeCheckpoint(long sequenceNumber) {
        Path tmp = checkpointPath.resolveSibling("sync_checkpoint.tmp");
        try {
            Files.writeString(tmp, String.valueOf(sequenceNumber));
            Files.move(tmp, checkpointPath, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            logger.error("Failed to write sync checkpoint to {}", checkpointPath, e);
        }
    }
}
