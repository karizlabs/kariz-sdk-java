package net.kariz;

/**
 * Thrown for failed SDK requests and invalid arguments.
 *
 * <p>Inspect {@link #code()} to handle errors programmatically, for example
 * {@code KarizErrorCode.ALREADY_EXISTS} or {@code KarizErrorCode.PERMISSION_DENIED}.
 */
public class KarizError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final KarizErrorCode code;

    public KarizError(KarizErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public KarizError(KarizErrorCode code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    /** Returns the machine-readable error code. */
    public KarizErrorCode code() {
        return code;
    }

    /** Returns the machine-readable error code (JavaBean-style alias for {@link #code()}). */
    public KarizErrorCode getCode() {
        return code;
    }
}
