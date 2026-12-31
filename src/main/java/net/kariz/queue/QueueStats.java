package net.kariz.queue;

import java.time.Instant;
import java.util.Objects;

/**
 * Queue configuration plus live message counts.
 */
public final class QueueStats {
    private final String name;
    private final String status;
    private final int maxAttempts;
    private final int visibilityTimeoutSeconds;
    private final Instant createdAt;
    private final long ready;
    private final long delayed;
    private final long inFlight;
    private final long deadLettered;

    public QueueStats(
            String name,
            String status,
            int maxAttempts,
            int visibilityTimeoutSeconds,
            Instant createdAt,
            long ready,
            long delayed,
            long inFlight,
            long deadLettered) {
        this.name = name;
        this.status = status;
        this.maxAttempts = maxAttempts;
        this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        this.createdAt = createdAt;
        this.ready = ready;
        this.delayed = delayed;
        this.inFlight = inFlight;
        this.deadLettered = deadLettered;
    }

    /** Queue name. */
    public String name() { return name; }
    /** {@code active}, {@code paused}, or {@code deleting}. */
    public String status() { return status; }
    /** Maximum delivery attempts before a message moves to dead letters. */
    public int maxAttempts() { return maxAttempts; }
    /** How long a delivered message is hidden from other workers. */
    public int visibilityTimeoutSeconds() { return visibilityTimeoutSeconds; }
    /** Creation timestamp. */
    public Instant createdAt() { return createdAt; }
    /** Messages ready to be delivered now. */
    public long ready() { return ready; }
    /** Messages waiting for a delay, a retry backoff or an earlier message of the same group. */
    public long delayed() { return delayed; }
    /** Messages currently delivered and not yet settled. */
    public long inFlight() { return inFlight; }
    /** Dead-lettered messages. */
    public long deadLettered() { return deadLettered; }

    /** Returns the configuration part of these stats. */
    public QueueInfo info() {
        return new QueueInfo(name, status, maxAttempts, visibilityTimeoutSeconds, createdAt);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof QueueStats)) return false;
        QueueStats that = (QueueStats) o;
        return maxAttempts == that.maxAttempts
                && visibilityTimeoutSeconds == that.visibilityTimeoutSeconds
                && ready == that.ready
                && delayed == that.delayed
                && inFlight == that.inFlight
                && deadLettered == that.deadLettered
                && Objects.equals(name, that.name)
                && Objects.equals(status, that.status)
                && Objects.equals(createdAt, that.createdAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, status, maxAttempts, visibilityTimeoutSeconds, createdAt, ready, delayed, inFlight, deadLettered);
    }

    @Override
    public String toString() {
        return "QueueStats[name=" + name + ", status=" + status + ", maxAttempts=" + maxAttempts
                + ", visibilityTimeoutSeconds=" + visibilityTimeoutSeconds + ", createdAt=" + createdAt
                + ", ready=" + ready + ", delayed=" + delayed + ", inFlight=" + inFlight
                + ", deadLettered=" + deadLettered + "]";
    }
}
