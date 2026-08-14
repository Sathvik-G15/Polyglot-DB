package com.polyglotdb.control;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase-3 audit regression tests for
 * {@link ClusterIdentity#assertAndPersist(Path, String)}.
 *
 * <p>Covers:
 * <ul>
 *   <li>First-startup persists the marker file with the supplied UUID.</li>
 *   <li>Re-startup with the same UUID is idempotent (no throw, file
 *       still present, contents unchanged).</li>
 *   <li>Re-startup with a DIFFERENT UUID throws
 *       {@link ClusterIdentity.IdentityDriftException}.</li>
 *   <li>The {@code dataDir} is created if missing (Phase-3 audit fix
 *       P1-2: assertAndPersist is a public API that anyone can call).</li>
 *   <li>The temp file is cleaned up on a successful rename.</li>
 * </ul>
 */
class ClusterIdentityTest {

    @TempDir
    Path tempDir;

    @Test
    void firstStartupPersistsMarker() throws IOException {
        String uuid = ClusterIdentity.generateNew();
        ClusterIdentity.assertAndPersist(tempDir, uuid);

        assertTrue(Files.exists(tempDir.resolve(ClusterIdentity.MARKER_FILE)));
        assertEquals(uuid, ClusterIdentity.load(tempDir));
    }

    @Test
    void secondStartupWithSameUuidIsIdempotent() throws IOException {
        String uuid = ClusterIdentity.generateNew();
        ClusterIdentity.assertAndPersist(tempDir, uuid);
        // Second call must not throw.
        assertDoesNotThrow(() -> ClusterIdentity.assertAndPersist(tempDir, uuid));
        assertEquals(uuid, ClusterIdentity.load(tempDir));
    }

    @Test
    void driftDetectedThrows() throws IOException {
        String uuid1 = ClusterIdentity.generateNew();
        String uuid2 = ClusterIdentity.generateNew();
        ClusterIdentity.assertAndPersist(tempDir, uuid1);

        ClusterIdentity.IdentityDriftException ex = assertThrows(
            ClusterIdentity.IdentityDriftException.class,
            () -> ClusterIdentity.assertAndPersist(tempDir, uuid2));
        assertNotNull(ex.getMessage());
        assertTrue(ex.getMessage().contains("drift"));
    }

    @Test
    void dataDirCreatedIfMissing() throws IOException {
        Path missing = tempDir.resolve("nested/deep/dir");
        String uuid = ClusterIdentity.generateNew();
        assertDoesNotThrow(() -> ClusterIdentity.assertAndPersist(missing, uuid));
        assertTrue(Files.exists(missing.resolve(ClusterIdentity.MARKER_FILE)));
    }

    @Test
    void tempFileCleanedAfterSuccess() throws IOException {
        String uuid = ClusterIdentity.generateNew();
        ClusterIdentity.assertAndPersist(tempDir, uuid);
        // Phase-3 audit fix P0-1: the .tmp file must NOT linger after
        // a successful rename; pre-fix the file was leaked on every
        // successful persist (no unlink of the tmp post-rename).
        assertTrue(Files.notExists(tempDir.resolve(ClusterIdentity.MARKER_FILE + ".tmp")),
            "tmp file must not linger after successful rename");
    }

    @Test
    void generateNewProducesValidUuid() {
        String uuid = ClusterIdentity.generateNew();
        assertNotNull(uuid);
        assertEquals(uuid, ClusterIdentity.validateUuid(uuid));
    }
}
