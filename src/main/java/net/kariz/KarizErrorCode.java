package net.kariz;

/**
 * Stable, machine-readable error code carried by a {@link KarizError}.
 *
 * <p>The string values match the other KARIZ SDKs and can be read with {@link #value()}.
 */
public enum KarizErrorCode {
    UNAUTHENTICATED("unauthenticated"),
    PERMISSION_DENIED("permission_denied"),
    INVALID_ARGUMENT("invalid_argument"),
    NOT_FOUND("not_found"),
    ALREADY_EXISTS("already_exists"),
    FAILED_PRECONDITION("failed_precondition"),
    RESOURCE_EXHAUSTED("resource_exhausted"),
    UNAVAILABLE("unavailable"),
    TIMEOUT("timeout"),
    PAYLOAD_TOO_LARGE("payload_too_large"),
    CLOSED("closed"),
    UNKNOWN("unknown");

    private final String value;

    KarizErrorCode(String value) {
        this.value = value;
    }

    /** Returns the wire string value, such as {@code permission_denied}. */
    public String value() {
        return value;
    }

    @Override
    public String toString() {
        return value;
    }
}
