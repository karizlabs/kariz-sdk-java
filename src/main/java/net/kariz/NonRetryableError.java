package net.kariz;

/**
 * Throw this from a handler to send the message to the dead-letter state without retries.
 *
 * <p>It is also thrown by {@link net.kariz.queue.Message#data(Class)} when the payload cannot be
 * converted to the requested type. Wrapping another exception as its cause is supported; the
 * consumer checks the whole cause chain.
 */
public class NonRetryableError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public NonRetryableError(String message) {
        super(message);
    }

    public NonRetryableError(String message, Throwable cause) {
        super(message, cause);
    }
}
