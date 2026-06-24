package com.polyglotdb.core;

public enum OperationType {
    PUT((byte) 1),
    DELETE((byte) 2);
    
    private final byte code;
    
    OperationType(byte code) {
        this.code = code;
    }
    
    public byte getCode() {
        return code;
    }
    
    public static OperationType fromCode(byte code) {
        return switch (code) {
            case 1 -> PUT;
            case 2 -> DELETE;
            default -> throw new IllegalArgumentException("Unknown code: " + code);
        };
    }
}