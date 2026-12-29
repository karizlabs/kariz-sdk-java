package net.kariz.queue;

/**
 * Queue settings to change with {@link Queue#update(UpdateQueueOptions)}. Only non-null fields are changed.
 */
public class UpdateQueueOptions {
    private String status;
    private Integer maxAttempts;
    private Integer visibilityTimeoutSeconds;

    public UpdateQueueOptions() {}

    /** {@code "active"} or {@code "paused"}. */
    public String getStatus() {
        return status;
    }

    public UpdateQueueOptions setStatus(String status) {
        this.status = status;
        return this;
    }

    /** 1 to 50. Applies to messages sent after the change. */
    public Integer getMaxAttempts() {
        return maxAttempts;
    }

    public UpdateQueueOptions setMaxAttempts(Integer maxAttempts) {
        this.maxAttempts = maxAttempts;
        return this;
    }

    /** 1 to 43200 seconds. Applies to deliveries after the change. */
    public Integer getVisibilityTimeoutSeconds() {
        return visibilityTimeoutSeconds;
    }

    public UpdateQueueOptions setVisibilityTimeoutSeconds(Integer visibilityTimeoutSeconds) {
        this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        return this;
    }
}
