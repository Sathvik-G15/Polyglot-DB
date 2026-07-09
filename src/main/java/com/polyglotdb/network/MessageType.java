package com.polyglotdb.network;

public enum MessageType {
    HELLO((byte) 0),
    PUSH((byte) 1),
    PULL_REQUEST((byte) 2),
    PULL_RESPONSE((byte) 3),
    ACK((byte) 4),
    ERROR((byte) 5),
    HELLO_ACK((byte) 6),
    STALE_PEER_NOTICE((byte) 7);

    private final byte code;

    MessageType(byte code) {
        this.code = code;
    }

    public byte getCode() {
        return code;
    }

    public static MessageType fromCode(byte code) {
        for (MessageType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown message type code: " + code);
    }
}