package com.polyglotdb.network;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase-4 I12 — wire-format coverage for the snapshot-transfer frames
 * ({@code SNAPSHOT_REQUEST}, {@code SNAPSHOT_CHUNK}, {@code SNAPSHOT_DONE}).
 *
 * <p>Verifies symmetric encode/decode round-trips including Unicode node
 * ids, multi-chunk payloads, and the CRC footer that the frame decoder
 * validates. Exercises the exact records {@link ReplicationChannelHandler}
 * decodes when routing snapshot traffic between stale and healthy peers.
 */
class BinaryMessageSnapshotTest {

    @Test
    void snapshotRequest_roundTrips() {
        BinaryMessage.SnapshotRequest req =
            BinaryMessage.decodeSnapshotRequest(
                BinaryMessage.encodeSnapshotRequest("stale-node-1", 42L));

        assertEquals("stale-node-1", req.sourceNodeId());
        assertEquals(42L, req.floorSeq());
        assertEquals(MessageType.SNAPSHOT_REQUEST,
            BinaryMessage.getMessageType(
                BinaryMessage.encodeSnapshotRequest("x", 0L)));
    }

    @Test
    void snapshotRequest_unicodeAndZeroFloor_roundTrips() {
        BinaryMessage.SnapshotRequest req =
            BinaryMessage.decodeSnapshotRequest(
                BinaryMessage.encodeSnapshotRequest("nœud-λ", 0L));

        assertEquals("nœud-λ", req.sourceNodeId());
        assertEquals(0L, req.floorSeq());
    }

    @Test
    void snapshotChunk_singleChunk_roundTrips() {
        byte[] payload = "hello-snapshot".getBytes(StandardCharsets.UTF_8);

        BinaryMessage.SnapshotChunk c =
            BinaryMessage.decodeSnapshotChunk(
                BinaryMessage.encodeSnapshotChunk("healthy-node", 7,
                    "MANIFEST-000001", 0, 1, payload));

        assertEquals("healthy-node", c.sourceNodeId());
        assertEquals(7, c.transferId());
        assertEquals("MANIFEST-000001", c.fileName());
        assertEquals(0, c.chunkIndex());
        assertEquals(1, c.totalChunks());
        assertArrayEquals(payload, c.payload());
    }

    @Test
    void snapshotChunk_multiChunk_reassemblesInOrder() {
        int transferId = 99;
        String fileName = "000007.sst";
        byte[] whole = new byte[1024 * 1024 + 17];
        for (int i = 0; i < whole.length; i++) {
            whole[i] = (byte) (i * 31);
        }
        int chunkSize = 256 * 1024;
        int totalChunks = (whole.length + chunkSize - 1) / chunkSize;

        List<byte[]> decoded = new ArrayList<>();
        for (int i = 0; i < totalChunks; i++) {
            int from = i * chunkSize;
            int to = Math.min(whole.length, from + chunkSize);
            byte[] slice = Arrays.copyOfRange(whole, from, to);
            BinaryMessage.SnapshotChunk c =
                BinaryMessage.decodeSnapshotChunk(
                    BinaryMessage.encodeSnapshotChunk("nodeA", transferId,
                        fileName, i, totalChunks, slice));
            assertEquals(i, c.chunkIndex());
            assertEquals(totalChunks, c.totalChunks());
            decoded.add(c.payload());
        }

        // Reassemble out of the decoded slices, then compare with the source.
        int total = decoded.stream().mapToInt(b -> b.length).sum();
        byte[] rebuilt = new byte[total];
        int off = 0;
        for (byte[] d : decoded) {
            System.arraycopy(d, 0, rebuilt, off, d.length);
            off += d.length;
        }
        assertArrayEquals(whole, rebuilt, "chunked payload must reassemble to the source bytes");
    }

    @Test
    void snapshotChunk_emptyFile_stillSendsSingleChunk() {
        BinaryMessage.SnapshotChunk c =
            BinaryMessage.decodeSnapshotChunk(
                BinaryMessage.encodeSnapshotChunk("nodeB", 3,
                    "OPTIONS-000007", 0, 1, new byte[0]));

        assertEquals("OPTIONS-000007", c.fileName());
        assertEquals(0, c.payload().length);
        assertEquals(1, c.totalChunks());
    }

    @Test
    void snapshotDone_roundTrips() {
        BinaryMessage.SnapshotDone done =
            BinaryMessage.decodeSnapshotDone(
                BinaryMessage.encodeSnapshotDone("healthy-node", 12, 4, 123_456L));

        assertEquals("healthy-node", done.sourceNodeId());
        assertEquals(12, done.transferId());
        assertEquals(4, done.totalFiles());
        assertEquals(123_456L, done.appliedSeq());
    }

    @Test
    void snapshotFrames_haveDistinctMessageTypes() {
        assertEquals(MessageType.SNAPSHOT_REQUEST,
            BinaryMessage.getMessageType(BinaryMessage.encodeSnapshotRequest("a", 1L)));
        assertEquals(MessageType.SNAPSHOT_CHUNK,
            BinaryMessage.getMessageType(BinaryMessage.encodeSnapshotChunk(
                "a", 1, "f", 0, 1, new byte[]{1})));
        assertEquals(MessageType.SNAPSHOT_DONE,
            BinaryMessage.getMessageType(BinaryMessage.encodeSnapshotDone("a", 1, 1, 1L)));
    }

    @Test
    void snapshotChunk_corruptFrame_throws() {
        byte[] frame = BinaryMessage.encodeSnapshotChunk(
            "nodeA", 1, "file", 0, 1, new byte[]{1, 2, 3});
        // Flip a payload byte so the CRC footer no longer matches.
        frame[frame.length - 5] ^= 0x7F;
        assertThrows(MessageException.class,
            () -> BinaryMessage.decodeSnapshotChunk(frame));
    }
}