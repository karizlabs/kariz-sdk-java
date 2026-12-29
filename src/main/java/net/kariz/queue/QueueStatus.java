package net.kariz.queue;

/** Lifecycle status strings used by {@link QueueInfo#status()} and {@link UpdateQueueOptions#setStatus(String)}. */
public final class QueueStatus {
    public static final String ACTIVE = "active";
    public static final String PAUSED = "paused";
    public static final String DELETING = "deleting";

    private QueueStatus() {}
}
