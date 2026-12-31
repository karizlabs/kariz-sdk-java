package net.kariz.queue;

import java.util.Objects;

/**
 * Result of publishing a message.
 */
public final class SendResult {
    private final String messageId;
    private final boolean duplicate;

    public SendResult(String messageId, boolean duplicate) {
        this.messageId = messageId;
        this.duplicate = duplicate;
    }

    /** The message ID, given or generated. */
    public String messageId() {
        return messageId;
    }

    /** True when this message ID was already sent before with the same content. */
    public boolean duplicate() {
        return duplicate;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof SendResult)) return false;
        SendResult that = (SendResult) o;
        return duplicate == that.duplicate && Objects.equals(messageId, that.messageId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(messageId, duplicate);
    }

    @Override
    public String toString() {
        return "SendResult[messageId=" + messageId + ", duplicate=" + duplicate + "]";
    }
}
