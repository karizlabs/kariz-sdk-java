package net.kariz.queue;

import java.time.Instant;

/**
 * Queue configuration plus live message counts.
 *
 * @param name queue name
 * @param status {@code active}, {@code paused}, or {@code deleting}
 * @param maxAttempts maximum delivery attempts before a message moves to dead letters
 * @param visibilityTimeoutSeconds how long a delivered message is hidden from other workers
 * @param createdAt creation timestamp
 * @param ready messages ready to be delivered now
 * @param delayed messages waiting for a delay, a retry backoff or an earlier message of the same group
 * @param inFlight messages currently delivered and not yet settled
 * @param deadLettered dead-lettered messages
 */
public record QueueStats(
        String name,
        String status,
        int maxAttempts,
        int visibilityTimeoutSeconds,
        Instant createdAt,
        long ready,
        long delayed,
        long inFlight,
        long deadLettered) {

    /** Returns the configuration part of these stats. */
    public QueueInfo info() {
        return new QueueInfo(name, status, maxAttempts, visibilityTimeoutSeconds, createdAt);
    }
}
