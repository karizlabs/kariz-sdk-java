package net.kariz.queue;

import java.time.Duration;
import java.util.function.Consumer;

/** Options for {@link Queue#consume(Handler, ConsumeOptions)}. All fields are optional. */
public class ConsumeOptions {
    private int prefetch = 1;
    private long leaseDurationSeconds = 60;
    private boolean autoAck = true;
    private boolean autoExtendLease = false;
    private Duration shutdownTimeout = Duration.ofSeconds(30);
    private Consumer<Throwable> onError;

    public ConsumeOptions() {}

    /** How many messages are handled concurrently, 1 to 100. Default 1. */
    public int getPrefetch() {
        return prefetch;
    }

    public ConsumeOptions setPrefetch(int prefetch) {
        this.prefetch = prefetch;
        return this;
    }

    /**
     * Expected queue lease duration in seconds, used to schedule automatic lease renewals. Default 60.
     * Set it to the queue's {@code visibilityTimeoutSeconds} when that differs from 60.
     */
    public long getLeaseDurationSeconds() {
        return leaseDurationSeconds;
    }

    public ConsumeOptions setLeaseDurationSeconds(long leaseDurationSeconds) {
        this.leaseDurationSeconds = leaseDurationSeconds;
        return this;
    }

    /**
     * true (default): returning acknowledges the message and throwing gives it back.
     * false: the SDK never settles for you. Call {@link Message#ack()} or {@link Message#nack()},
     * or {@link Queue#ack(String)} from another process. A message left open keeps its slot in
     * prefetch and returns to the queue when its lease expires.
     */
    public boolean isAutoAck() {
        return autoAck;
    }

    public boolean getAutoAck() {
        return autoAck;
    }

    public ConsumeOptions setAutoAck(boolean autoAck) {
        this.autoAck = autoAck;
        return this;
    }

    /** Renews the lease of each message until it is settled. Default false. */
    public boolean isAutoExtendLease() {
        return autoExtendLease;
    }

    public boolean getAutoExtendLease() {
        return autoExtendLease;
    }

    public ConsumeOptions setAutoExtendLease(boolean autoExtendLease) {
        this.autoExtendLease = autoExtendLease;
        return this;
    }

    /** How long {@link Worker#close()} waits for running handlers. Default 30 seconds. */
    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    public ConsumeOptions setShutdownTimeout(Duration shutdownTimeout) {
        this.shutdownTimeout = shutdownTimeout;
        return this;
    }

    /** Receives connection problems and settlement warnings. Defaults to printing to stderr. */
    public Consumer<Throwable> getOnError() {
        return onError;
    }

    public ConsumeOptions setOnError(Consumer<Throwable> onError) {
        this.onError = onError;
        return this;
    }
}
