package net.kariz.internal;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;

/** Internal transient-failure retries and shared daemon timer. Not part of the public API. */
public final class Retry {
    /**
     * A key created a moment ago may not have reached Queue yet, and Queue answers
     * permission_denied for unknown keys.
     */
    public static final Set<KarizErrorCode> RETRYABLE = Collections.unmodifiableSet(
            new HashSet<KarizErrorCode>(Arrays.asList(
                    KarizErrorCode.UNAVAILABLE, KarizErrorCode.PERMISSION_DENIED)));

    private static final ScheduledThreadPoolExecutor SCHEDULER = createScheduler();

    private Retry() {}

    private static ScheduledThreadPoolExecutor createScheduler() {
        AtomicInteger sequence = new AtomicInteger();
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(2, runnable -> {
            Thread thread = new Thread(runnable, "kariz-timer-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        return executor;
    }

    /** Shared daemon timer used for retries, lease renewal and graceful close timeouts. */
    public static ScheduledExecutorService scheduler() {
        return SCHEDULER;
    }

    public static long jitter(long ms) {
        return (long) (ms * (0.75 + ThreadLocalRandom.current().nextDouble() * 0.5));
    }

    public static <T> CompletableFuture<T> withRetry(
            Supplier<CompletableFuture<T>> run, int maxAttempts, long baseDelayMs) {
        return withRetry(run, maxAttempts, baseDelayMs, () -> false);
    }

    /** Retries unavailable and permission_denied failures with jittered exponential backoff. */
    public static <T> CompletableFuture<T> withRetry(
            Supplier<CompletableFuture<T>> run,
            int maxAttempts,
            long baseDelayMs,
            BooleanSupplier cancelled) {
        CompletableFuture<T> result = new CompletableFuture<>();
        attempt(run, 1, maxAttempts, baseDelayMs, cancelled, result);
        return result;
    }

    private static <T> void attempt(
            Supplier<CompletableFuture<T>> run,
            int attempt,
            int maxAttempts,
            long baseDelayMs,
            BooleanSupplier cancelled,
            CompletableFuture<T> result) {
        if (result.isDone()) {
            return;
        }
        if (cancelled.getAsBoolean()) {
            result.completeExceptionally(new KarizError(KarizErrorCode.CLOSED, "operation was cancelled"));
            return;
        }
        CompletableFuture<T> current = Futures.run(run);
        current.whenComplete((value, error) -> {
            if (error == null) {
                result.complete(value);
                return;
            }
            if (result.isDone()) {
                return;
            }
            KarizError failure = Errors.fromGrpc(error);
            if (attempt >= maxAttempts || !RETRYABLE.contains(failure.code()) || cancelled.getAsBoolean()) {
                result.completeExceptionally(failure);
                return;
            }
            long shift = Math.min(attempt - 1, 10);
            long delay = jitter(baseDelayMs * (1L << shift));
            SCHEDULER.schedule(
                    () -> attempt(run, attempt + 1, maxAttempts, baseDelayMs, cancelled, result),
                    delay,
                    TimeUnit.MILLISECONDS);
        });
    }
}
