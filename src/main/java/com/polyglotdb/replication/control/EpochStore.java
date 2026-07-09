package com.polyglotdb.replication.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.zip.CRC32;

/**
 * Persists the highest leader-elevation vector (epoch) seen by this node.
 *
 * <p>The store is a small sidecar file {@code <dataDir>/epoch.meta} updated via
 * a temp file + atomic rename + {@code fsync}. A CRC32 over the payload guards
 * against torn writes — on corruption {@link #load()} throws
 * {@link EpochStoreException} so the node never silently accepts a low epoch.
 *
 * <p>Pickled fields: {@code version=2\u0001lastSeen=<long>\u0001crc=<int>\n}.
 */
public final class EpochStore {

    private static final Logger logger = LoggerFactory.getLogger(EpochStore.class);

    /** Marker file inside {@code dataDir}. */
    public static final String EPOCH_META = "epoch.meta";

    /** Initial epoch value before any leader activity. */
    public static final long DEFAULT_EPOCH = 0L;

    private final Path dataDir;
    private final Path epochFile;
    private volatile long lastSeenEpoch = DEFAULT_EPOCH;
    private boolean loaded = false;

    public EpochStore(Path dataDir) {
        this.dataDir = dataDir;
        this.epochFile = dataDir.resolve(EPOCH_META);
    }

    /** Loads the persisted epoch if the marker exists. Idempotent. */
    public synchronized void load() throws EpochStoreException {
        if (loaded) return;
        if (dataDir == null) {
            loaded = true;
            logger.info("EpochStore: no dataDir configured; starting at epoch={}", DEFAULT_EPOCH);
            return;
        }
        try {
            if (!Files.exists(dataDir)) {
                Files.createDirectories(dataDir);
            }
        } catch (IOException e) {
            throw new EpochStoreException("Failed to ensure dataDir: " + dataDir, e);
        }
        if (!Files.exists(epochFile)) {
            loaded = true;
            logger.info("EpochStore: no marker file; starting at epoch={}", DEFAULT_EPOCH);
            return;
        }
        long persisted;
        try (RandomAccessFile raf = new RandomAccessFile(epochFile.toFile(), "r")) {
            persisted = parseAndValidate(raf);
        } catch (IOException e) {
            throw new EpochStoreException("Failed to read epoch.meta", e);
        }
        if (persisted < lastSeenEpoch) {
            throw new EpochStoreException(
                "Persisted epoch " + persisted + " is lower than in-memory "
                    + lastSeenEpoch + " — refusing to silently roll forward.");
        }
        lastSeenEpoch = persisted;
        loaded = true;
        logger.info("EpochStore: loaded persisted lastSeenEpoch={}", lastSeenEpoch);
    }

    /** Returns the last-seen epoch. Loads lazily if not yet loaded. */
    public long lastSeenEpoch() throws EpochStoreException {
        if (!loaded) load();
        return lastSeenEpoch;
    }

    /** Always supplies the value without reloading. */
    public long cachedLastSeenEpoch() {
        return lastSeenEpoch;
    }

    /** Path to the persisted marker (does not check existence). */
    public Path cachedEpochFilePath() {
        return epochFile;
    }

    /**
     * Bumps the in-memory epoch. Persists asynchronously if {@code persist=true}.
     * The bump is monotonic-non-decreasing: a request to set a lower epoch is
     * rejected with no state change.
     */
    public synchronized void bump(long incoming, boolean persist) throws EpochStoreException {
        if (incoming < lastSeenEpoch) {
            throw new EpochStoreException(
                "Refusing to bump below current high (was=" + lastSeenEpoch + ", requested=" + incoming + ")");
        }
        // Skip persistence when the value did not change.
        if (incoming == lastSeenEpoch) {
            loaded = true;
            return;
        }
        lastSeenEpoch = incoming;
        loaded = true;
        if (persist) {
            persistInternal();
        }
    }

    /** Persists the current epoch to disk. */
    public synchronized void persist() throws EpochStoreException {
        if (!loaded) load();
        if (dataDir == null) {
            logger.warn("EpochStore: cannot persist, dataDir is null");
            return;
        }
        persistInternal();
    }

    /**
     * Returns whether {@code incoming} is acceptable.
     *   - {@code true} when {@code incoming >= lastSeenEpoch}.
     *   - {@code false} when {@code incoming < lastSeenEpoch}.
     */
    public boolean canAccept(long incoming) throws EpochStoreException {
        return incoming >= lastSeenEpoch();
    }

    private void persistInternal() throws EpochStoreException {
        try {
            if (!Files.exists(dataDir)) {
                Files.createDirectories(dataDir);
            }
            Path tmp = dataDir.resolve(EPOCH_META + ".tmp");
            byte[] payload = buildPayload(lastSeenEpoch);
            Files.write(tmp, payload);
            // fsync the file so the rename below is durable.
            try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "rw")) {
                raf.getFD().sync();
            }
            Files.move(tmp, epochFile,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new EpochStoreException("Failed to persist epoch.meta", e);
        }
    }

    /* ---------- internal helpers (visible for tests) ---------- */

    static byte[] buildPayload(long epoch) {
        String string = "version=2\u0001lastSeen=" + epoch + "\u0001crc=";
        byte[] head = string.getBytes(StandardCharsets.UTF_8);
        CRC32 crc = new CRC32();
        crc.update(head);
        // payload includes the CRC at the end
        int crcValue = (int) crc.getValue();
        String suffix = String.format("%08x%n", crcValue);
        byte[] tail = suffix.getBytes(StandardCharsets.UTF_8);
        byte[] full = new byte[head.length + tail.length];
        System.arraycopy(head, 0, full, 0, head.length);
        System.arraycopy(tail, 0, full, head.length, tail.length);
        return full;
    }

    /** Parses {@code version=2\u0001lastSeen=N\u0001crc=XXXXXX} and returns N. */
    static long parseAndValidate(RandomAccessFile raf) throws IOException {
        byte[] data = new byte[(int) Math.min(raf.length(), 256)];
        raf.seek(0);
        raf.readFully(data);
        String s = new String(data, StandardCharsets.UTF_8).trim();
        long version = -1;
        long lastSeen = DEFAULT_EPOCH;
        String crcStr = null;
        for (String field : s.split("\u0001")) {
            if (field.startsWith("version=")) {
                version = Long.parseLong(field.substring("version=".length()));
            } else if (field.startsWith("lastSeen=")) {
                lastSeen = Long.parseLong(field.substring("lastSeen=".length()));
            } else if (field.startsWith("crc=")) {
                crcStr = field.substring("crc=".length());
            }
        }
        if (version != 2) {
            throw new IOException("Unsupported epoch.meta version=" + version);
        }
        // The CRC is hashed over `version=2\u0001lastSeen=N\u0001crc=` (without the trailing value).
        if (crcStr == null) throw new IOException("Missing CRC in epoch.meta");
        String head = "version=2\u0001lastSeen=" + lastSeen + "\u0001crc=";
        CRC32 crc = new CRC32();
        crc.update(head.getBytes(StandardCharsets.UTF_8));
        int expected = (int) crc.getValue();
        int stored;
        try {
            stored = Integer.parseUnsignedInt(crcStr, 16);
        } catch (NumberFormatException nfe) {
            throw new IOException("Malformed CRC encoding in epoch.meta", nfe);
        }
        if (stored != expected) {
            throw new IOException("CRC mismatch in epoch.meta (stored=0x" + Integer.toHexString(stored)
                + ", expected=0x" + Integer.toHexString(expected) + ")");
        }
        return lastSeen;
    }
}
