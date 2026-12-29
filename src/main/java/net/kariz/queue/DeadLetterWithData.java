package net.kariz.queue;

import com.fasterxml.jackson.core.type.TypeReference;
import java.time.Instant;
import java.util.Map;
import net.kariz.internal.Codec;

/**
 * A dead-lettered message together with its payload.
 *
 * @param deadLetter message metadata
 * @param data decoded like {@link Message#data()}: JSON values, strings, or raw {@code byte[]}
 * @param body raw payload bytes
 */
public record DeadLetterWithData(DeadLetter deadLetter, Object data, byte[] body) {

    public DeadLetterWithData {
        body = body == null ? new byte[0] : body.clone();
    }

    @Override
    public byte[] body() {
        return body.clone();
    }

    public String messageId() {
        return deadLetter.messageId();
    }

    public String groupId() {
        return deadLetter.groupId();
    }

    public String contentType() {
        return deadLetter.contentType();
    }

    public long payloadSize() {
        return deadLetter.payloadSize();
    }

    public Map<String, String> headers() {
        return deadLetter.headers();
    }

    public int attemptCount() {
        return deadLetter.attemptCount();
    }

    public int redriveCount() {
        return deadLetter.redriveCount();
    }

    public String lastErrorCode() {
        return deadLetter.lastErrorCode();
    }

    public String lastErrorMessage() {
        return deadLetter.lastErrorMessage();
    }

    public Instant deadLetteredAt() {
        return deadLetter.deadLetteredAt();
    }

    public Instant createdAt() {
        return deadLetter.createdAt();
    }

    /** Converts the payload to a specific Java type using Jackson. */
    public <T> T data(Class<T> type) {
        return Codec.toType(data, body, type);
    }

    /** Converts the payload to a parameterized Java type such as {@code new TypeReference<List<Order>>() {}}. */
    public <T> T data(TypeReference<T> type) {
        return Codec.toType(data, body, type);
    }
}
