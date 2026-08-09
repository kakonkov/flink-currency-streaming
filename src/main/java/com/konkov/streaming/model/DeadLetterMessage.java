package com.konkov.streaming.model;

public class DeadLetterMessage {

    private String originalMessage;
    private String errorMessage;
    private long timestamp;

    public DeadLetterMessage() {
    }

    public DeadLetterMessage(
            String originalMessage,
            String errorMessage,
            long timestamp
    ) {
        this.originalMessage = originalMessage;
        this.errorMessage = errorMessage;
        this.timestamp = timestamp;
    }

    public String getOriginalMessage() {
        return originalMessage;
    }

    public void setOriginalMessage(String originalMessage) {
        this.originalMessage = originalMessage;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "DeadLetterMessage{" +
                "originalMessage='" + originalMessage + '\'' +
                ", errorMessage='" + errorMessage + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}