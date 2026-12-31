package net.kariz.internal;

import com.google.common.util.concurrent.ListenableFuture;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;
import net.kariz.NonRetryableError;

/** Internal CompletableFuture bridges. Not part of the public API. */
public final class Futures {
    private Futures() {}

    public static <T> CompletableFuture<T> failedFuture(Throwable error) {
        CompletableFuture<T> future = new CompletableFuture<T>();
        future.completeExceptionally(error);
        return future;
    }

    /** Runs an async body so synchronous validation failures are delivered on the returned future. */
    public static <T> CompletableFuture<T> run(Supplier<CompletableFuture<T>> body) {
        try {
            return body.get();
        } catch (Throwable error) {
            return failedFuture(error);
        }
    }

    /** Blocks for an async result, unwrapping exceptions and preserving interruption status. */
    public static <T> T await(CompletableFuture<T> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw new KarizError(KarizErrorCode.UNKNOWN, "interrupted while waiting for response", e);
        } catch (ExecutionException e) {
            throw propagate(e);
        } catch (CancellationException e) {
            throw new KarizError(KarizErrorCode.CLOSED, "operation was cancelled", e);
        }
    }

    public static RuntimeException propagate(Throwable error) {
        Throwable cause = Errors.unwrap(error);
        if (cause instanceof KarizError) {
            return (KarizError) cause;
        }
        if (cause instanceof NonRetryableError) {
            return (NonRetryableError) cause;
        }
        if (cause instanceof RuntimeException
                && !(cause instanceof java.util.concurrent.CompletionException)) {
            return (RuntimeException) cause;
        }
        return Errors.fromGrpc(cause);
    }

    /** Bridges a gRPC ListenableFuture to a CompletableFuture with cancellation propagation. */
    public static <T> CompletableFuture<T> fromListenable(ListenableFuture<T> future) {
        CompletableFuture<T> result = new CompletableFuture<T>() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                boolean cancelled = super.cancel(mayInterruptIfRunning);
                if (cancelled) {
                    future.cancel(mayInterruptIfRunning);
                }
                return cancelled;
            }
        };
        future.addListener(() -> {
            try {
                result.complete(future.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                result.completeExceptionally(e);
            } catch (CancellationException e) {
                result.completeExceptionally(e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                result.completeExceptionally(cause);
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        }, Runnable::run);
        return result;
    }
}
