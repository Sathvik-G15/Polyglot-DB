package com.polyglotdb.cli;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link ServeCmd}'s argument parser. The {@link ServeCmd#run}
 * path is exercised by the {@code ServeSmokeTest} end-to-end suite.
 */
class ServeCmdArgsTest {

    @Test
    void defaultsAreReasonable() {
        ServeCmd.Args args = ServeCmd.parseServeArgs(new String[] { "serve" });
        assertEquals(7070, args.grpcPort);
        assertEquals(Paths.get("./data"), args.dataDir);
        assertEquals(0, args.metricsPort);
        assertFalse(args.hybridMode);
    }

    @Test
    void flagParseLongForm() {
        ServeCmd.Args args = ServeCmd.parseServeArgs(new String[] {
            "serve", "--port", "9100", "--data-dir", "/tmp/x", "--metrics-port", "9091"
        });
        assertEquals(9100, args.grpcPort);
        assertEquals(Paths.get("/tmp/x"), args.dataDir);
        assertEquals(9091, args.metricsPort);
        assertFalse(args.hybridMode);
    }

    @Test
    void flagParseEqForm() {
        ServeCmd.Args args = ServeCmd.parseServeArgs(new String[] {
            "serve", "--port=8080", "--data-dir=/tmp/y"
        });
        assertEquals(8080, args.grpcPort);
        assertEquals(Paths.get("/tmp/y"), args.dataDir);
    }

    @Test
    void hybridModeRequiresConfig() {
        ServeCmd.Args args = ServeCmd.parseServeArgs(new String[] {
            "serve", "--port", "9100", "--data-dir", "/tmp/x", "--hybrid"
        });
        assertTrue(args.hybridMode);
        assertNull(args.hybridConfigPath);
    }
}
