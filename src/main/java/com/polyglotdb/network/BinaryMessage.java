package com.polyglotdb.network;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class BinaryMessage {

    static final int MAGIC = 0x50445250;
    static final byte VERSION = 3;
    static final int HEADER_SIZE = 12;
    static final int FOOTER_SIZE = 4;

    private static volatile int MAX_PAYLOAD_BYTES = 10 * 1024 * 1024;

    private BinaryMessage() {}

    public static void setMaxPayloadBytes(int maxBytes) {
        MAX_PAYLOAD_BYTES = maxBytes;
    }

    public static int getMaxPayloadBytes() {
        return MAX_PAYLOAD_BYTES;
    }

    public record PushMessage(String sourceNodeId, long leaderEpoch, byte[] walBatch) {}
    public record PullRequest(String sourceNodeId, long leaderEpoch, long fromSeq, int limit) {}
    public record PullResponse(String sourceNodeId, long leaderEpoch, byte[] walBatch) {}
    public record Ack(String sourceNodeId, long highestSeq) {}
    public record ErrorMessage(ErrorCode errorCode, String message) {}
    public record HelloMessage(String sourceNodeId) {}
    public record StalePeerNotice(String sourceNodeId, long floorSeq) {}

    public static MessageType getMessageType(byte[] frame) {
        // PRE-PR-9: the indexed read at offset 5 was assumed safe; on a
        // truncated frame (length < 6) this would ArrayIndexOutOfBounds
        // before any validation could matter. Guard the bounds here.
        if (frame == null || frame.length < HEADER_SIZE - 1) {
            throw new MessageException("Frame too short to carry a type byte");
        }
        return MessageType.fromCode(frame[5]);
    }

    public static byte[] encodeHello(String sourceNodeId) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int payloadLength = 2 + sourceIdBytes.length;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.HELLO.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdBytes.length);
        buf.put(sourceIdBytes);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static byte[] encodeHelloAck(String sourceNodeId) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int payloadLength = 2 + sourceIdBytes.length;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.HELLO_ACK.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdBytes.length);
        buf.put(sourceIdBytes);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static String decodeHelloSourceId(byte[] frame) {
        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);
        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        return new String(sourceIdBytes, UTF_8);
    }

    public static byte[] encodePush(String sourceNodeId, long leaderEpoch, byte[] walBatch) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int sourceIdLen = sourceIdBytes.length;
        int batchLen = walBatch.length;
        int payloadLength = 2 + sourceIdLen + 8 + 4 + batchLen;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.PUSH.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdLen);
        buf.put(sourceIdBytes);
        buf.putLong(leaderEpoch);
        buf.putInt(batchLen);
        buf.put(walBatch);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static PushMessage decodePush(byte[] frame) {
        validateFrame(frame, MessageType.PUSH);

        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);

        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        String sourceNodeId = new String(sourceIdBytes, UTF_8);

        long leaderEpoch = buf.getLong();
        int batchLen = buf.getInt();
        validateBatchNotEmpty(batchLen, MessageType.PUSH);
        byte[] walBatch = new byte[batchLen];
        buf.get(walBatch);

        return new PushMessage(sourceNodeId, leaderEpoch, walBatch);
    }

    public static byte[] encodePullRequest(String sourceNodeId, long leaderEpoch, long fromSeq, int limit) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int sourceIdLen = sourceIdBytes.length;
        int payloadLength = 2 + sourceIdLen + 8 + 8 + 4;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.PULL_REQUEST.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdLen);
        buf.put(sourceIdBytes);
        buf.putLong(leaderEpoch);
        buf.putLong(fromSeq);
        buf.putInt(limit);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static PullRequest decodePullRequest(byte[] frame) {
        validateFrame(frame, MessageType.PULL_REQUEST);

        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);

        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        String sourceNodeId = new String(sourceIdBytes, UTF_8);

        long leaderEpoch = buf.getLong();
        long fromSeq = buf.getLong();
        int limit = buf.getInt();

        return new PullRequest(sourceNodeId, leaderEpoch, fromSeq, limit);
    }

    public static byte[] encodePullResponse(String sourceNodeId, long leaderEpoch, byte[] walBatch) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int sourceIdLen = sourceIdBytes.length;
        int batchLen = walBatch.length;
        int payloadLength = 2 + sourceIdLen + 8 + 4 + batchLen;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.PULL_RESPONSE.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdLen);
        buf.put(sourceIdBytes);
        buf.putLong(leaderEpoch);
        buf.putInt(batchLen);
        buf.put(walBatch);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static PullResponse decodePullResponse(byte[] frame) {
        validateFrame(frame, MessageType.PULL_RESPONSE);

        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);

        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        String sourceNodeId = new String(sourceIdBytes, UTF_8);

        long leaderEpoch = buf.getLong();
        int batchLen = buf.getInt();
        validateBatchNotEmpty(batchLen, MessageType.PULL_RESPONSE);
        byte[] walBatch = new byte[batchLen];
        buf.get(walBatch);

        return new PullResponse(sourceNodeId, leaderEpoch, walBatch);
    }

    public static byte[] encodeAck(String sourceNodeId, long highestSeq) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int sourceIdLen = sourceIdBytes.length;
        int payloadLength = 2 + sourceIdLen + 8;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.ACK.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdLen);
        buf.put(sourceIdBytes);
        buf.putLong(highestSeq);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static Ack decodeAck(byte[] frame) {
        validateFrame(frame, MessageType.ACK);

        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);

        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        String sourceNodeId = new String(sourceIdBytes, UTF_8);

        long highestSeq = buf.getLong();

        return new Ack(sourceNodeId, highestSeq);
    }

    public static byte[] encodeError(ErrorCode errorCode, String message) {
        byte[] messageBytes = message.getBytes(UTF_8);
        int messageLen = messageBytes.length;
        int payloadLength = 2 + 2 + messageLen;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.ERROR.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort(errorCode.getCode());
        buf.putShort((short) messageLen);
        buf.put(messageBytes);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static ErrorMessage decodeError(byte[] frame) {
        validateFrame(frame, MessageType.ERROR);

        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);

        short code = buf.getShort();
        ErrorCode errorCode = ErrorCode.fromCode(code);

        short messageLen = buf.getShort();
        byte[] messageBytes = new byte[messageLen];
        buf.get(messageBytes);
        String message = new String(messageBytes, UTF_8);

        return new ErrorMessage(errorCode, message);
    }

    public static byte[] encodeStalePeerNotice(String sourceNodeId, long floorSeq) {
        byte[] sourceIdBytes = sourceNodeId.getBytes(UTF_8);
        int sourceIdLen = sourceIdBytes.length;
        int payloadLength = 2 + sourceIdLen + 8;

        byte[] frame = new byte[HEADER_SIZE + payloadLength + FOOTER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(frame);

        buf.putInt(MAGIC);
        buf.put(VERSION);
        buf.put(MessageType.STALE_PEER_NOTICE.getCode());
        buf.put((byte) 0);
        buf.put((byte) 0);
        buf.putInt(payloadLength);

        buf.putShort((short) sourceIdLen);
        buf.put(sourceIdBytes);
        buf.putLong(floorSeq);

        int crc = computeCrc(frame, payloadLength);
        buf.putInt(frame.length - 4, crc);

        return frame;
    }

    public static StalePeerNotice decodeStalePeerNotice(byte[] frame) {
        validateFrame(frame, MessageType.STALE_PEER_NOTICE);

        ByteBuffer buf = ByteBuffer.wrap(frame, HEADER_SIZE, frame.length - HEADER_SIZE - FOOTER_SIZE);

        short sourceIdLen = buf.getShort();
        byte[] sourceIdBytes = new byte[sourceIdLen];
        buf.get(sourceIdBytes);
        String sourceNodeId = new String(sourceIdBytes, UTF_8);

        long floorSeq = buf.getLong();

        return new StalePeerNotice(sourceNodeId, floorSeq);
    }

    private static int computeCrc(byte[] frame, int payloadLength) {
        CRC32 crc = new CRC32();
        crc.update(frame, 4, 8 + payloadLength);
        return (int) crc.getValue();
    }

    public static void validateFrame(byte[] frame) {
        if (frame.length < HEADER_SIZE + FOOTER_SIZE) {
            throw new MessageException("Frame too short");
        }

        ByteBuffer buf = ByteBuffer.wrap(frame);

        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new MessageException("Invalid magic");
        }

        byte version = buf.get();
        if (version != VERSION) {
            throw new MessageException("Unsupported version: " + version);
        }

        byte type = buf.get();
        try {
            MessageType.fromCode(type);
        } catch (IllegalArgumentException e) {
            throw new MessageException("Unknown message type: " + type);
        }

        buf.get();
        buf.get();

        int payloadLength = buf.getInt();

        if (payloadLength < 0 || payloadLength > MAX_PAYLOAD_BYTES) {
            throw new MessageException("Invalid payload length: " + payloadLength);
        }

        if (frame.length != HEADER_SIZE + payloadLength + FOOTER_SIZE) {
            throw new MessageException("Frame length mismatch");
        }

        int storedCrc = ByteBuffer.wrap(frame, frame.length - 4, 4).getInt();
        int computedCrc = computeCrc(frame, payloadLength);

        if (storedCrc != computedCrc) {
            throw new MessageException("CRC mismatch");
        }
    }

    private static void validateFrame(byte[] frame, MessageType expectedType) {
        validateFrame(frame);

        byte type = frame[5];
        if (type != expectedType.getCode()) {
            throw new MessageException("Unexpected message type");
        }
    }

    private static void validateBatchNotEmpty(int batchLen, MessageType type) {
        if (batchLen == 0) {
            throw new MessageException("Empty batch not allowed for " + type);
        }
    }
}