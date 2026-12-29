package net.kariz.queue;

/**
 * Processes one delivered message. Handlers run on a pool sized by
 * {@link ConsumeOptions#getPrefetch()}.
 *
 * <p>With {@code autoAck} (the default), returning normally acknowledges the message; throwing an
 * exception gives it back for retry (or dead-letters it when it is a
 * {@link net.kariz.NonRetryableError} or its cause chain contains one). With
 * {@link ConsumeOptions#setAutoAck(boolean) autoAck} set to {@code false}, settle the message
 * yourself with {@link Message#ack()} or {@link Message#nack()}.
 */
@FunctionalInterface
public interface Handler {
    void handle(Message message) throws Exception;
}
