package com.polyglotdb.hybrid;

public class NotLeaderException extends RuntimeException {

    private final String leaderId;

    public NotLeaderException(String message) {
        super(message);
        this.leaderId = null;
    }

    public NotLeaderException(String message, String leaderId) {
        super(message);
        this.leaderId = leaderId;
    }

    public String leaderId() {
        return leaderId;
    }
}