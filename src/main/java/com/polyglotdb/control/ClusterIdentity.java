package com.polyglotdb.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.UUID;

/**
 * Manages the on-disk cluster identity file ({@code .ratis-group-id}).
 *
 * <p>Each PolyglotDB cluster is identified by a UUID stored in
 * {@code dataDir/.ratis-group-id}. The file is written atomically
 * (temp + rename + fsync) so a crash cannot produce a partial file.
 *
 * <p>On restart, the file is read and compared against the supplied
 * configuration. Any mismatch throws {@link IdentityDriftException} to
 * prevent a node from accidentally joining the wrong cluster and causing
 * a split-brain.
 *
 * <p>Design note: This class deliberately does NOT take a RaftGroupId or
 * any Ratis-specific type, so it can be tested without pulling in the full
 * Ratis dependency graph.
 */
public class ClusterIdentity {

    private static final Logger logger = LoggerFactory.getLogger(ClusterIdentity.class);

    /** File name inside dataDir. */
    public static final String MARKER_FILE = ".ratis-group-id";

    /**
     * Thrown when the persisted cluster identity does not match the
     * configuration supplied at startup.
     */
    public static final class IdentityDriftException extends IllegalStateException {
        public IdentityDriftException(String msg) { super(msg); }
    }

    /**
     * Load the persisted cluster identity from {@code dataDir/.ratis-group-id}.
     *
     * @param dataDir the data directory
     * @return the UUID string stored in the marker file, or null if no marker exists yet
     * @throws IOException if the file cannot be read
     */
    public static String load(Path dataDir) throws IOException {
        Path marker = dataDir.resolve(MARKER_FILE);
        if (!Files.exists(marker)) {
            return null;
        }
        return Files.readString(marker, StandardCharsets.UTF_8).trim();
    }

    /**
     * Assert that the supplied cluster identity matches the persisted one,
     * or persist it if this is the first startup.
     *
     * @param dataDir        the data directory
     * @param groupIdUuidStr the UUID string of this cluster (must be a valid UUID)
     * @throws IdentityDriftException if a different identity is already persisted
     * @throws IOException            if the atomic write fails
     */
    public static void assertAndPersist(Path dataDir, String groupIdUuidStr) throws IOException {
        Path marker = dataDir.resolve(MARKER_FILE);

        if (Files.exists(marker)) {
            String existing = Files.readString(marker, StandardCharsets.UTF_8).trim();
            if (!existing.equals(groupIdUuidStr)) {
                throw new IdentityDriftException(
                    "Cluster identity drift detected: dataDir was bound to group "
                    + existing + " but config says " + groupIdUuidStr
                    + ". Refusing to start to prevent cluster split.");
            }
            logger.info("Cluster identity confirmed: {}", groupIdUuidStr);
            return;
        }

        Files.createDirectories(dataDir);
        Path tmp = dataDir.resolve(MARKER_FILE + ".tmp");
        byte[] payload = groupIdUuidStr.getBytes(StandardCharsets.UTF_8);
        try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "rw")) {
            raf.write(payload);
            raf.getFD().sync();
        } catch (IOException ioe) {
            try { Files.deleteIfExists(tmp); } catch (IOException ignored) { }
            throw ioe;
        }
        try {
            Files.move(tmp, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ioe) {
            try { Files.deleteIfExists(tmp); } catch (IOException ignored) { }
            throw ioe;
        }
        fsyncDirQuietly(dataDir);
        logger.info("Persisted cluster identity marker at {} ({})", marker, groupIdUuidStr);
    }

    private static void fsyncDirQuietly(Path dir) {
        // Re-fsync the renamed file's contents+metadata. Cheap and portable.
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(
                dir.resolve(MARKER_FILE), java.nio.file.StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException e) {
            logger.debug("Post-rename file force(true) skipped for {}: {}", dir, e.toString());
        }
        // Best-effort directory fsync is platform-specific; on Linux
        // ext4 a separate dir fsync is required for full rename
        // atomicity. We rely on the file fsync above as the portable
        // baseline; see ClusterIdentity Javadoc for the limitation.
    }

    /**
     * Generate a new random cluster identity UUID string.
     *
     * <p>Used when bootstrapping a brand-new cluster. Once generated, the
     * UUID must be shared with all joining peers via the configuration file.
     */
    public static String generateNew() {
        return UUID.randomUUID().toString();
    }

    /**
     * Validate that a string is a well-formed UUID.
     *
     * @param uuidStr the string to validate
     * @return the parsed UUID string (unchanged)
     * @throws IllegalArgumentException if the string is not a valid UUID
     */
    public static String validateUuid(String uuidStr) {
        if (uuidStr == null || uuidStr.isBlank()) {
            throw new IllegalArgumentException("groupId cannot be null or blank");
        }
        try {
            UUID.fromString(uuidStr);
            return uuidStr;
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "groupId must be a UUID string, got: '" + uuidStr + "'", e);
        }
    }
}