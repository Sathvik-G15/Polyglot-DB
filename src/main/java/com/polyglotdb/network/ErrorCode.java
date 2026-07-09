package com.polyglotdb.network;

public enum ErrorCode {
    MALFORMED_FRAME((short) 1),
    VERSION_MISMATCH((short) 2),
    PAYLOAD_TOO_LARGE((short) 3),
    UNKNOWN_MESSAGE_TYPE((short) 4),
    INTERNAL_ERROR((short) 5),
    CRC_MISMATCH((short) 6),
    PROTOCOL_MISMATCH((short) 7);

    private final short code;

    ErrorCode(short code) {
        this.code = code;
    }

    public short getCode() {
        return code;
    }

    public static ErrorCode fromCode(short code) {
        for (ErrorCode ec : values()) {
            if (ec.code == code) return ec;
        }
        throw new IllegalArgumentException("Unknown error code: " + code);
    }
}