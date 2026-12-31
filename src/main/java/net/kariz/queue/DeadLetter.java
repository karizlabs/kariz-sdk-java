package net.kariz.queue;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/** Metadata of a dead-lettered message. */
public final class DeadLetter {
    private final String messageId;
    private final String groupId;
    private final String contentType;
    private final long payloadSize;
    private final Map<String, String> headers;
    private final int attemptCount;
    private final int redriveCount;
    private final String lastErrorCode;
    private final String lastErrorMessage;
    private final Instant deadLetteredAt;
    private final Instant createdAt;

    public DeadLetter(
            String messageId,
            String groupId,
            String contentType,
            long payloadSize,
            Map<String, String> headers,
            int attemptCount,
            int redriveCount,
            String lastErrorCode,
            String lastErrorMessage,
            Instant deadLetteredAt,
            Instant createdAt) {
        this.messageId = messageId;
        this.groupId = groupId;
        this.contentType = contentType;
        this.payloadSize = payloadSize;
        this.headers = headers;
        this.attemptCount = attemptCount;
        this.redriveCount = redriveCount;
        this.lastErrorCode = lastErrorCode;
        this.lastErrorMessage = lastErrorMessage;
        this.deadLetteredAt = deadLetteredAt;
        this.createdAt = createdAt;
    }

    public String messageId() { return messageId; }
    public String groupId() { return groupId; }
    public String contentType() { return contentType; }
    public long payloadSize() { return payloadSize; }
    public Map<String, String> headers() { return headers; }
    public int attemptCount() { return attemptCount; }
    public int redriveCount() { return redriveCount; }
    public String lastErrorCode() { return lastErrorCode; }
    public String lastErrorMessage() { return lastErrorMessage; }
    public Instant deadLetteredAt() { return deadLetteredAt; }
    public Instant createdAt() { return createdAt; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof DeadLetter)) return false;
        DeadLetter that = (DeadLetter) o;
        return payloadSize == that.payloadSize
                && attemptCount == that.attemptCount
                && redriveCount == that.redriveCount
                && Objects.equals(messageId, that.messageId)
                && Objects.equals(groupId, that.groupId)
                && Objects.equals(contentType, that.contentType)
                && Objects.equals(headers, that.headers)
                && Objects.equals(lastErrorCode, that.lastErrorCode)
                && Objects.equals(lastErrorMessage, that.lastErrorMessage)
                && Objects.equals(deadLetteredAt, that.deadLetteredAt)
                && Objects.equals(createdAt, that.createdAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(messageId, groupId, contentType, payloadSize, headers, attemptCount, redriveCount,
                lastErrorCode, lastErrorMessage, deadLetteredAt, createdAt);
    }

    @Override
    public String toString() {
        return "DeadLetter[messageId=" + messageId + ", groupId=" + groupId + ", contentType=" + contentType
                + ", payloadSize=" + payloadSize + ", headers=" + headers + ", attemptCount=" + attemptCount
                + ", redriveCount=" + redriveCount + ", lastErrorCode=" + lastErrorCode
                + ", lastErrorMessage=" + lastErrorMessage + ", deadLetteredAt=" + deadLetteredAt
                + ", createdAt=" + createdAt + "]";
    }
}
