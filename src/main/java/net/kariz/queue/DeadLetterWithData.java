package net.kariz.queue;

import com.fasterxml.jackson.core.type.TypeReference;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import net.kariz.internal.Codec;

/**
 * A dead-lettered message together with its payload.
 */
public final class DeadLetterWithData {
    private final DeadLetter deadLetter;
    private final Object data;
    private final byte[] body;

    public DeadLetterWithData(DeadLetter deadLetter, Object data, byte[] body) {
        this.deadLetter = deadLetter;
        this.data = data;
        this.body = body == null ? new byte[0] : body.clone();
    }

    public DeadLetter deadLetter() { return deadLetter; }
    /** Decoded like {@link Message#data()}: JSON values, strings, or raw {@code byte[]}. */
    public Object data() { return data; }
    /** Raw payload bytes. */
    public byte[] body() { return body.clone(); }

    public String messageId() { return deadLetter.messageId(); }
    public String groupId() { return deadLetter.groupId(); }
    public String contentType() { return deadLetter.contentType(); }
    public long payloadSize() { return deadLetter.payloadSize(); }
    public Map<String, String> headers() { return deadLetter.headers(); }
    public int attemptCount() { return deadLetter.attemptCount(); }
    public int redriveCount() { return deadLetter.redriveCount(); }
    public String lastErrorCode() { return deadLetter.lastErrorCode(); }
    public String lastErrorMessage() { return deadLetter.lastErrorMessage(); }
    public Instant deadLetteredAt() { return deadLetter.deadLetteredAt(); }
    public Instant createdAt() { return deadLetter.createdAt(); }

    /** Converts the payload to a specific Java type using Jackson. */
    public <T> T data(Class<T> type) {
        return Codec.toType(data, body, type);
    }

    /** Converts the payload to a parameterized Java type such as {@code new TypeReference<List<Order>>() {}}. */
    public <T> T data(TypeReference<T> type) {
        return Codec.toType(data, body, type);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof DeadLetterWithData)) return false;
        DeadLetterWithData that = (DeadLetterWithData) o;
        return Objects.equals(deadLetter, that.deadLetter)
                && Objects.equals(data, that.data)
                && java.util.Arrays.equals(body, that.body);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(deadLetter, data);
        result = 31 * result + java.util.Arrays.hashCode(body);
        return result;
    }

    @Override
    public String toString() {
        return "DeadLetterWithData[deadLetter=" + deadLetter + ", data=" + data
                + ", body=" + java.util.Arrays.toString(body) + "]";
    }
}
