package net.kariz.queue;

import java.time.Instant;
import java.util.Map;

/** Metadata of a dead-lettered message. */
public record DeadLetter(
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
        Instant createdAt) {}
