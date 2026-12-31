package net.kariz.internal;

import io.grpc.Status;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;
import net.kariz.NonRetryableError;

/** Internal error conversion and formatting helpers. Not part of the public API. */
public final class Errors {
    private Errors() {}

    /** Unwraps CompletionException / ExecutionException wrappers down to the real cause. */
    public static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    /** Converts a gRPC failure into a KarizError, preserving existing KarizError instances. */
    public static KarizError fromGrpc(Throwable error) {
        Throwable cause = unwrap(error);
        if (cause instanceof KarizError) {
            return (KarizError) cause;
        }
        Status status = Status.fromThrowable(cause);
        KarizErrorCode code;
        switch (status.getCode()) {
            case UNAUTHENTICATED:
                code = KarizErrorCode.UNAUTHENTICATED;
                break;
            case PERMISSION_DENIED:
                code = KarizErrorCode.PERMISSION_DENIED;
                break;
            case INVALID_ARGUMENT:
                code = KarizErrorCode.INVALID_ARGUMENT;
                break;
            case NOT_FOUND:
                code = KarizErrorCode.NOT_FOUND;
                break;
            case ALREADY_EXISTS:
                code = KarizErrorCode.ALREADY_EXISTS;
                break;
            case FAILED_PRECONDITION:
                code = KarizErrorCode.FAILED_PRECONDITION;
                break;
            case RESOURCE_EXHAUSTED:
                code = KarizErrorCode.RESOURCE_EXHAUSTED;
                break;
            case UNAVAILABLE:
                code = KarizErrorCode.UNAVAILABLE;
                break;
            case DEADLINE_EXCEEDED:
                code = KarizErrorCode.TIMEOUT;
                break;
            default:
                code = KarizErrorCode.UNKNOWN;
                break;
        }
        String description = status.getDescription();
        String message = (description != null && !description.isEmpty())
                ? description
                : (cause != null && cause.getMessage() != null ? cause.getMessage() : "request failed");
        return new KarizError(code, message, cause);
    }

    /** Reports whether error or any exception in its cause chain is a NonRetryableError. */
    public static boolean isNonRetryable(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof NonRetryableError) {
                return true;
            }
            Throwable next = current.getCause();
            current = next == current ? null : next;
        }
        return false;
    }

    /** Error code sent to the server when a handler fails. */
    public static String errorCode(Throwable error) {
        Throwable cause = unwrap(error);
        if (isNonRetryable(cause)) {
            return "NonRetryableError";
        }
        if (cause == null) {
            return "Error";
        }
        String simpleName = cause.getClass().getSimpleName();
        return limit(simpleName.isEmpty() ? "Error" : simpleName, 200);
    }

    /** Truncates to at most max UTF-16 code units without splitting a surrogate pair. */
    public static String limit(String value, int max) {
        if (value == null) {
            return "";
        }
        if (value.length() <= max) {
            return value;
        }
        int end = Math.max(0, max);
        if (end > 0 && Character.isHighSurrogate(value.charAt(end - 1))) {
            end--;
        }
        return value.substring(0, end);
    }

    public static KarizError invalid(String message) {
        return new KarizError(KarizErrorCode.INVALID_ARGUMENT, message);
    }
}
