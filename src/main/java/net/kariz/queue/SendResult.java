package net.kariz.queue;

/**
 * Result of publishing a message.
 *
 * @param messageId the message ID, given or generated
 * @param duplicate true when this message ID was already sent before with the same content
 */
public record SendResult(String messageId, boolean duplicate) {}
