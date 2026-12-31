package net.kariz.queue;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Options for {@link Queue#send(Object, SendOptions)}. All fields are optional.
 * Create an instance and chain setters:
 * <pre>{@code new SendOptions().setMessageId("order-42").setDelaySeconds(60)}</pre>
 */
public class SendOptions {
    private String messageId;
    private String groupId;
    private Integer delaySeconds;
    private Instant scheduledAt;
    private Integer maxAttempts;
    private Map<String, String> headers;

    public SendOptions() {}

    public SendOptions(SendOptions other) {
        this.messageId = other.messageId;
        this.groupId = other.groupId;
        this.delaySeconds = other.delaySeconds;
        this.scheduledAt = other.scheduledAt;
        this.maxAttempts = other.maxAttempts;
        this.headers = other.headers == null ? null : Collections.unmodifiableMap(new HashMap<String, String>(other.headers));
    }

    /** Makes retries safe: sending the same ID with the same content again is a no-op. A random UUID is used when omitted. */
    public String getMessageId() {
        return messageId;
    }

    public SendOptions setMessageId(String messageId) {
        this.messageId = messageId;
        return this;
    }

    /** Messages with the same group ID are delivered one at a time, in order. */
    public String getGroupId() {
        return groupId;
    }

    public SendOptions setGroupId(String groupId) {
        this.groupId = groupId;
        return this;
    }

    /** Seconds before the message may be delivered (0 to 94,608,000). Cannot be combined with {@link #getScheduledAt()}. */
    public Integer getDelaySeconds() {
        return delaySeconds;
    }

    public SendOptions setDelaySeconds(Integer delaySeconds) {
        this.delaySeconds = delaySeconds;
        return this;
    }

    /** Absolute delivery time. Cannot be combined with {@link #getDelaySeconds()}. */
    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public SendOptions setScheduledAt(Instant scheduledAt) {
        this.scheduledAt = scheduledAt;
        return this;
    }

    /** Maximum delivery attempts for this message (1 to 50). When omitted, the queue's setting is used. */
    public Integer getMaxAttempts() {
        return maxAttempts;
    }

    public SendOptions setMaxAttempts(Integer maxAttempts) {
        this.maxAttempts = maxAttempts;
        return this;
    }

    /** Custom string headers attached to the message. */
    public Map<String, String> getHeaders() {
        return headers;
    }

    public SendOptions setHeaders(Map<String, String> headers) {
        this.headers = headers == null ? null : Collections.unmodifiableMap(new HashMap<String, String>(headers));
        return this;
    }
}
