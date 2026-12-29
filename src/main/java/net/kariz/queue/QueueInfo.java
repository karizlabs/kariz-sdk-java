package net.kariz.queue;

import java.time.Instant;

/**
 * Queue configuration.
 *
 * @param name queue name
 * @param status {@code active}, {@code paused}, or {@code deleting}
 * @param maxAttempts maximum delivery attempts before a message moves to dead letters (1 to 50)
 * @param visibilityTimeoutSeconds how long a delivered message is hidden from other workers (1 to 43200)
 * @param createdAt creation timestamp
 */
public record QueueInfo(
        String name,
        String status,
        int maxAttempts,
        int visibilityTimeoutSeconds,
        Instant createdAt) {}
