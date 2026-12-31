package net.kariz.queue;

import java.time.Instant;
import java.util.Objects;

/**
 * Queue configuration.
 */
public final class QueueInfo {
    private final String name;
    private final String status;
    private final int maxAttempts;
    private final int visibilityTimeoutSeconds;
    private final Instant createdAt;

    public QueueInfo(String name, String status, int maxAttempts, int visibilityTimeoutSeconds, Instant createdAt) {
        this.name = name;
        this.status = status;
        this.maxAttempts = maxAttempts;
        this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        this.createdAt = createdAt;
    }

    /** Queue name. */
    public String name() { return name; }
    /** {@code active}, {@code paused}, or {@code deleting}. */
    public String status() { return status; }
    /** Maximum delivery attempts before a message moves to dead letters (1 to 50). */
    public int maxAttempts() { return maxAttempts; }
    /** How long a delivered message is hidden from other workers (1 to 43200). */
    public int visibilityTimeoutSeconds() { return visibilityTimeoutSeconds; }
    /** Creation timestamp. */
    public Instant createdAt() { return createdAt; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof QueueInfo)) return false;
        QueueInfo that = (QueueInfo) o;
        return maxAttempts == that.maxAttempts
                && visibilityTimeoutSeconds == that.visibilityTimeoutSeconds
                && Objects.equals(name, that.name)
                && Objects.equals(status, that.status)
                && Objects.equals(createdAt, that.createdAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, status, maxAttempts, visibilityTimeoutSeconds, createdAt);
    }

    @Override
    public String toString() {
        return "QueueInfo[name=" + name + ", status=" + status + ", maxAttempts=" + maxAttempts
                + ", visibilityTimeoutSeconds=" + visibilityTimeoutSeconds + ", createdAt=" + createdAt + "]";
    }
}
