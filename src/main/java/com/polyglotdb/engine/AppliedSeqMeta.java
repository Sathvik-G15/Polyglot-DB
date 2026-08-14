package com.polyglotdb.engine;

import com.polyglotdb.core.StorageException;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.zip.CRC32;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Persists the highest confirmed applied sequence number for an engine.
 *
 * <p>File format (ASCII, CRC32-protected):
 * <pre>
 * version=1\u0001appliedSeq=<long>\u0001crc=<hex8>\n
 * </pre>
 *
 * <p>Written atomically via tmp-rename-fsync so a crash either leaves the
 * old file or the new file — never a partial write.
 *
 * <p>This class is used by all three engine implementations (RocksDBEngine,
 * LMDBEngine, HashEngine) so the on-disk format is uniform.
 */
public final class AppliedSeqMeta {

    public static final String FILE_NAME = "applied_seq.meta";
    public static final int VERSION = 1;

    private static final String PREFIX_STRING = "version=1\u0001appliedSeq=";
    private static final String CRC_PREFIX = "\u0001crc=";
    private static final byte[] PAYLOAD_PREFIX;
    private static final byte[] CRC_PREFIX_BYTES;
    private static final byte[] TAIL_TEMPLATE;
    private static final int TAIL_LEN;

    static {
        PAYLOAD_PREFIX = PREFIX_STRING.getBytes(UTF_8);
        CRC_PREFIX_BYTES = CRC_PREFIX.getBytes(UTF_8);
        String tailStr = String.format("%08x%n", 0);
        TAIL_TEMPLATE = tailStr.getBytes(UTF_8);
        TAIL_LEN = TAIL_TEMPLATE.length;
    }

    private final Path metaFile;
    private final Path tmpFile;

    public AppliedSeqMeta(Path engineDir) {
        this.metaFile = engineDir.resolve(FILE_NAME);
        this.tmpFile   = engineDir.resolve(FILE_NAME + ".tmp");
    }

    public Path metaFilePath() {
        return metaFile;
    }

    /**
     * Load the persisted appliedSeq from disk.
     * Returns {@code 0L} if the file does not yet exist.
     */
    public synchronized long load() throws StorageException {
        if (!Files.exists(metaFile)) {
            return 0L;
        }
        try (RandomAccessFile raf = new RandomAccessFile(metaFile.toFile(), "r")) {
            byte[] data = new byte[(int) Math.min(raf.length(), 256)];
            raf.readFully(data);
            String s = new String(data, java.nio.charset.StandardCharsets.UTF_8).trim();
            return parse(s);
        } catch (IOException e) {
            throw new StorageException("Failed to read " + metaFile, e);
        }
    }

    /**
     * Atomically write the given appliedSeq to the sidecar file.
     * Uses tmp-rename-fsync so a crash cannot leave a partial file.
     */
    public synchronized void persist(long appliedSeq) throws StorageException {
        try {
            if (!Files.exists(metaFile.getParent())) {
                Files.createDirectories(metaFile.getParent());
            }
            byte[] payload = buildPayload(appliedSeq);
            Files.write(tmpFile, payload);
            try (RandomAccessFile raf = new RandomAccessFile(tmpFile.toFile(), "rw")) {
                raf.getFD().sync();
            }
            Files.move(tmpFile, metaFile,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new StorageException("Failed to persist appliedSeq=" + appliedSeq, e);
        }
    }

    private static byte[] buildPayload(long seq) {
        byte[] seqBytes = Long.toString(seq).getBytes(UTF_8);
        byte[] crcPreamble = new byte[PAYLOAD_PREFIX.length + seqBytes.length + CRC_PREFIX_BYTES.length];
        System.arraycopy(PAYLOAD_PREFIX, 0, crcPreamble, 0, PAYLOAD_PREFIX.length);
        System.arraycopy(seqBytes, 0, crcPreamble, PAYLOAD_PREFIX.length, seqBytes.length);
        System.arraycopy(CRC_PREFIX_BYTES, 0, crcPreamble,
                PAYLOAD_PREFIX.length + seqBytes.length, CRC_PREFIX_BYTES.length);

        CRC32 crc = new CRC32();
        crc.update(crcPreamble);
        int crcValue = (int) crc.getValue();

        byte[] full = new byte[crcPreamble.length + TAIL_LEN];
        System.arraycopy(crcPreamble, 0, full, 0, crcPreamble.length);
        byte[] tail = String.format("%08x%n", crcValue).getBytes(UTF_8);
        System.arraycopy(tail, 0, full, crcPreamble.length, TAIL_LEN);
        return full;
    }

    private static long parse(String s) throws StorageException {
        long version = -1;
        long appliedSeq = 0;
        String crcStr = null;
        for (String field : s.split("\u0001")) {
            if (field.startsWith("version=")) {
                version = Long.parseLong(field.substring("version=".length()));
            } else if (field.startsWith("appliedSeq=")) {
                appliedSeq = Long.parseLong(field.substring("appliedSeq=".length()));
            } else if (field.startsWith("crc=")) {
                crcStr = field.substring("crc=".length());
            }
        }
        if (version != VERSION) {
            throw new StorageException("Unsupported applied_seq.meta version: " + version);
        }
        if (crcStr == null) {
            throw new StorageException("Missing CRC in applied_seq.meta");
        }
        String head = "version=1\u0001appliedSeq=" + appliedSeq + "\u0001crc=";
        CRC32 crc = new CRC32();
        crc.update(head.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        int expected = (int) crc.getValue();
        int stored;
        try {
            stored = Integer.parseUnsignedInt(crcStr, 16);
        } catch (NumberFormatException nfe) {
            throw new StorageException("Malformed CRC encoding in applied_seq.meta", nfe);
        }
        if (stored != expected) {
            throw new StorageException(String.format(
                "CRC mismatch in applied_seq.meta: expected=0x%08x, stored=0x%08x",
                expected, stored));
        }
        return appliedSeq;
    }
}