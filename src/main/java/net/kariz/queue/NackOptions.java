package net.kariz.queue;

/** Failure details for rejecting (NACKing) a message. The default asks for a retry. */
public class NackOptions {
    private boolean retryable = true;
    private String errorCode = "";
    private String errorMessage = "";

    public NackOptions() {}

    public NackOptions(NackOptions other) {
        this.retryable = other.retryable;
        this.errorCode = other.errorCode;
        this.errorMessage = other.errorMessage;
    }

    /** When false the message goes straight to dead letters without more retries. Default true. */
    public boolean isRetryable() {
        return retryable;
    }

    public boolean getRetryable() {
        return retryable;
    }

    public NackOptions setRetryable(boolean retryable) {
        this.retryable = retryable;
        return this;
    }

    /** Error code recorded on the dead letter (truncated to 200 characters). */
    public String getErrorCode() {
        return errorCode;
    }

    public NackOptions setErrorCode(String errorCode) {
        this.errorCode = errorCode;
        return this;
    }

    /** Error message recorded on the dead letter (truncated to 1000 characters). */
    public String getErrorMessage() {
        return errorMessage;
    }

    public NackOptions setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
        return this;
    }
}
