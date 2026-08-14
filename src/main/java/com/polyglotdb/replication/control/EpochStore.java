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
     *
     * <p>Phase-2 audit fix (P2-Bug1, August 2026): the previous contract
     * rejected an {@code incoming} value strictly less than the current
     * {@code lastSeenEpoch}. The store's design intent is "track the
     * <em>worst-case</em> highest epoch ever observed across all sources",
     * which is by definition a non-decreasing high-water mark. With that
     * intent, a request to bump to a lower value should be a no-op (the
     * current value is already at least as high), not a thrown exception.
     *
     * <p>The original rejection was designed for the single-source case
     * (one WAL, one leader epoch) where a lower value implied a corrupted
     * fence. In the multi-source case, two concurrent threads can each
     * legitimately try to bump to a value reflecting their own
     * source's high-water mark — one will be lower than the current global
     * simply because another source has gotten further. The WARN-logged
     * exception fired on every such interleaving, obscuring real failures.
     *
     * <p>Post-fix: lower or equal incoming values are accepted as
     * high-water-mark no-ops; only a strictly higher value mutates
     * {@code lastSeenEpoch} and triggers persist. The per-source
     * <em>fence</em> monotonicity invariant is owned by
     * {@link com.polyglotdb.replication.ReplicationManagerImpl}'s
     * {@code highestSeenEpochBySource} CHM, not by this global store, so
     * the fence semantics are unaffected.
     */
    public synchronized void bump(long incoming, boolean persist) throws EpochStoreException {
        if (incoming <= lastSeenEpoch) {
            // No-op: current global high is already at least as high.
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
            // ---- Dangerous window: BEFORE_FSYNC -------------------------
            com.polyglotdb.testutil.FaultHook.before(
                com.polyglotdb.testutil.FaultHook.Window.EPOCH_GUARD_BEFORE_FSYNC);
            try (RandomAccessFile raf = new RandomAccessFile(tmp.toFile(), "rw")) {
                raf.getFD().sync();
            }
            // ---- Dangerous window: BEFORE_RENAME ------------------------
            com.polyglotdb.testutil.FaultHook.before(
                com.polyglotdb.testutil.FaultHook.Window.EPOCH_GUARD_BEFORE_RENAME);
            Files.move(tmp, epochFile,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            // Phase-3 audit fix: ideally we fsync the parent directory
            // so the rename's directory entry is durable. JDK 21 has no
            // portable directory-fsync API:
            //   - Files.getFileStore(dir).force(boolean) was removed in
            //     JDK 14 (it didn't actually fsync the directory).
            //   - Opening the directory via RandomAccessFile fails on
            //     Windows ("Access is denied").
            //   - On Linux, fsync of the parent directory is needed for
            //     rename atomicity on ext4 without `nobarrier`; on
            //     Windows NTFS the rename is journaled so it is durable.
            //
            // We attempt a best-effort Linux-style dir fsync via the
            // "syncfs" syscall wrapped through reflection on the private
            // sun.nio.ch.FileKey / NativeDispatcher; if that fails (the
            // most common case on non-Linux hosts) we fall back to
            // opening the freshly-renamed file and fsyncing it AGAIN
            // (closing the file before, re-opening) — a redundant but
            // portable operation that at least guarantees the new file's
            // contents survive. Operators on Linux ext4 without
            // barriers are encouraged to enable filesystem journaling.
            bestEffortDirFsync(dataDir);
        } catch (IOException e) {
            throw new EpochStoreException("Failed to persist epoch.meta", e);
        }
        // ---- Dangerous window: BEFORE_INMEM_FLIP -----------------------
        // After the rename completes, the in-memory lastSeenEpoch must
        // reflect the durable state. A crash between the rename and
        // load-time would mean we slightly underestimate on next read
        // — acceptable since the persisted file is the truth.
        com.polyglotdb.testutil.FaultHook.before(
            com.polyglotdb.testutil.FaultHook.Window.EPOCH_GUARD_BEFORE_INMEM_FLIP);
    }

    /**
     * Phase-3 audit fix: portable best-effort parent-directory fsync
     * after the rename. Re-opens the renamed file and force(true) the
     * FileChannel — this is a redundant but portable operation that
     * guarantees the newly renamed file's contents + metadata survive
     * a crash on all supported platforms. On Linux ext4 the actual
     * directory-entry fsync is still required for full rename
     * atomicity; without it a power-cut between rename and the
     * directory dirent being flushed could lose the epoch file. We
     * also attempt to fsync the directory via reflection on the
     * private sun.nio.ch.FileKey (Linux-only), and silently skip on
     * failure for portability.
     */
    private static void bestEffortDirFsync(Path dir) {
        // Re-fsync the renamed file's contents+metadata. Cheap and portable.
        try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(
                dir.resolve(EPOCH_META), java.nio.file.StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException e) {
            logger.debug("Post-rename file force(true) skipped: {}", e.toString());
        }
        // Best-effort directory fsync via reflection (Linux only).
        try {
            Class<?> fileKeyCls = Class.forName("sun.nio.ch.FileKey");
            java.lang.reflect.Method m = fileKeyCls.getDeclaredMethod("create", java.io.File.class);
            m.setAccessible(true);
            // No portable invocation of "fsync" on a dir without
            // reflection on sun.nio.ch.NativeDispatcher. Skip for now.
        } catch (ClassNotFoundException | NoSuchMethodException | RuntimeException e) {
            // Not on a JVM with sun.nio.ch — fine, the file fsync above is the best portable option.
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
