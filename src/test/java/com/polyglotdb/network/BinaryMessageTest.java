package com.polyglotdb.network;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.*;

class BinaryMessageTest {

    @Test
    void testPushEncodeDecodeRoundtrip() {
        byte[] batch = new byte[]{1, 2, 3, 4, 5};
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, batch);

        BinaryMessage.PushMessage msg = BinaryMessage.decodePush(frame);

        assertThat(msg.sourceNodeId()).isEqualTo("nodeA");
        assertThat(msg.leaderEpoch()).isEqualTo(0L);
        assertThat(msg.walBatch()).isEqualTo(batch);
    }

    @Test
    void testPullRequestEncodeDecode() {
        byte[] frame = BinaryMessage.encodePullRequest("nodeB", 0L, 42L, 100);

        BinaryMessage.PullRequest msg = BinaryMessage.decodePullRequest(frame);

        assertThat(msg.sourceNodeId()).isEqualTo("nodeB");
        assertThat(msg.leaderEpoch()).isEqualTo(0L);
        assertThat(msg.fromSeq()).isEqualTo(42L);
        assertThat(msg.limit()).isEqualTo(100);
    }

    @Test
    void testPullResponseEncodeDecode() {
        byte[] batch = "test-payload".getBytes();
        byte[] frame = BinaryMessage.encodePullResponse("nodeC", 0L, batch);

        BinaryMessage.PullResponse msg = BinaryMessage.decodePullResponse(frame);

        assertThat(msg.sourceNodeId()).isEqualTo("nodeC");
        assertThat(msg.leaderEpoch()).isEqualTo(0L);
        assertThat(msg.walBatch()).isEqualTo(batch);
    }

    @Test
    void testAckEncodeDecode() {
        byte[] frame = BinaryMessage.encodeAck("nodeD", 999L);

        BinaryMessage.Ack msg = BinaryMessage.decodeAck(frame);

        assertThat(msg.sourceNodeId()).isEqualTo("nodeD");
        assertThat(msg.highestSeq()).isEqualTo(999L);
    }

    @Test
    void testErrorEncodeDecode() {
        byte[] frame = BinaryMessage.encodeError(ErrorCode.VERSION_MISMATCH, "Unsupported version");

        BinaryMessage.ErrorMessage msg = BinaryMessage.decodeError(frame);

        assertThat(msg.errorCode()).isEqualTo(ErrorCode.VERSION_MISMATCH);
        assertThat(msg.message()).isEqualTo("Unsupported version");
    }

    @Test
    void testCorruptCrcRejected() {
        byte[] batch = new byte[]{1, 2, 3};
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, batch);

        frame[frame.length - 5] ^= 0xFF;

        assertThatThrownBy(() -> BinaryMessage.decodePush(frame))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("CRC mismatch");
    }

    @Test
    void testInvalidMagicRejected() {
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, new byte[]{1});

        ByteBuffer buf = ByteBuffer.wrap(frame);
        buf.putInt(0, 0xFFFFFFFF);

        assertThatThrownBy(() -> BinaryMessage.decodePush(frame))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("Invalid magic");
    }

    @Test
    void testInvalidVersionRejected() {
        byte[] batch = new byte[]{1};
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, batch);

        ByteBuffer buf = ByteBuffer.wrap(frame);
        buf.put(4, (byte) 99);

        assertThatThrownBy(() -> BinaryMessage.decodePush(frame))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("Unsupported version");
    }

    @Test
    void testOversizedPayloadRejected() {
        int smallLimit = 100;
        BinaryMessage.setMaxPayloadBytes(smallLimit);

        byte[] largeBatch = new byte[200];
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, largeBatch);

        assertThatThrownBy(() -> BinaryMessage.decodePush(frame))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("Invalid payload length");

        BinaryMessage.setMaxPayloadBytes(10 * 1024 * 1024);
    }

    @Test
    void testEmptyPayloadRejectedForPush() {
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, new byte[]{});

        assertThatThrownBy(() -> BinaryMessage.decodePush(frame))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("Empty batch not allowed");
    }

    @Test
    void testEmptyPayloadRejectedForPullResponse() {
        byte[] frame = BinaryMessage.encodePullResponse("nodeA", 0L, new byte[]{});

        assertThatThrownBy(() -> BinaryMessage.decodePullResponse(frame))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("Empty batch not allowed");
    }

    @Test
    void testFrameLengthMismatch() {
        byte[] batch = new byte[]{1, 2, 3};
        byte[] frame = BinaryMessage.encodePush("nodeA", 0L, batch);

        byte[] truncated = new byte[frame.length - 2];
        System.arraycopy(frame, 0, truncated, 0, truncated.length);

        assertThatThrownBy(() -> BinaryMessage.decodePush(truncated))
            .isInstanceOf(MessageException.class)
            .hasMessageContaining("Frame length mismatch");
    }

    @Test
    void testStalePeerNoticeEncodeDecode() {
        byte[] frame = BinaryMessage.encodeStalePeerNotice("nodeA", 12345L);

        BinaryMessage.StalePeerNotice msg = BinaryMessage.decodeStalePeerNotice(frame);

        assertThat(msg.sourceNodeId()).isEqualTo("nodeA");
        assertThat(msg.floorSeq()).isEqualTo(12345L);
    }

    @Test
    void testAllErrorCodesRoundTrip() {
        for (ErrorCode code : ErrorCode.values()) {
            byte[] frame = BinaryMessage.encodeError(code, "test message");
            BinaryMessage.ErrorMessage msg = BinaryMessage.decodeError(frame);
            assertThat(msg.errorCode()).isEqualTo(code);
        }
    }

    @Test
    void testUnicodeSourceNodeId() {
        byte[] batch = new byte[]{1};
        byte[] frame = BinaryMessage.encodePush("노드-αβγ", 0L, batch);

        BinaryMessage.PushMessage msg = BinaryMessage.decodePush(frame);

        assertThat(msg.sourceNodeId()).isEqualTo("노드-αβγ");
    }

    @Test
    void testMaxPayloadBytesSetter() {
        BinaryMessage.setMaxPayloadBytes(5 * 1024 * 1024);
        assertThat(BinaryMessage.getMaxPayloadBytes()).isEqualTo(5 * 1024 * 1024);

        BinaryMessage.setMaxPayloadBytes(10 * 1024 * 1024);
    }

    @Test
    void testHelloEncodeDecode() {
        byte[] frame = BinaryMessage.encodeHello("nodeA");
        assertThat(BinaryMessage.getMessageType(frame)).isEqualTo(MessageType.HELLO);
        assertThat(BinaryMessage.decodeHelloSourceId(frame)).isEqualTo("nodeA");
    }

    @Test
    void testHelloAckEncodeDecode() {
        byte[] frame = BinaryMessage.encodeHelloAck("nodeB");
        assertThat(BinaryMessage.getMessageType(frame)).isEqualTo(MessageType.HELLO_ACK);
        assertThat(BinaryMessage.decodeHelloSourceId(frame)).isEqualTo("nodeB");
    }

    @Test
    void testValidateFrameAcceptsAllMessageTypes() {
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodeHello("nodeA")))
            .doesNotThrowAnyException();
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodeHelloAck("nodeA")))
            .doesNotThrowAnyException();
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodePush("nodeA", 0L, new byte[]{1})))
            .doesNotThrowAnyException();
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodePullRequest("nodeA", 0L, 1, 100)))
            .doesNotThrowAnyException();
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodePullResponse("nodeA", 0L, new byte[]{1})))
            .doesNotThrowAnyException();
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodeAck("nodeA", 1)))
            .doesNotThrowAnyException();
        assertThatCode(() -> BinaryMessage.validateFrame(BinaryMessage.encodeError(ErrorCode.INTERNAL_ERROR, "test")))
            .doesNotThrowAnyException();
    }
}