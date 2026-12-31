package net.kariz.queue;

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;
import net.kariz.NonRetryableError;
import net.kariz.internal.Codec;
import net.kariz.internal.Errors;
import net.kariz.internal.Futures;
import net.kariz.internal.Retry;
import net.kariz.internal.Transport;
import net.kariz.queue.v1.ConsumeRequest;
import net.kariz.queue.v1.ConsumeResponse;
import net.kariz.queue.v1.Delivery;
import net.kariz.queue.v1.ExtendMessageLeaseRequest;
import net.kariz.queue.v1.ExtendMessageLeaseResponse;
import net.kariz.queue.v1.NackMessageRequest;
import net.kariz.queue.v1.QueueServiceGrpc;
import net.kariz.queue.v1.Subscribe;

/**
 * A running consumer started by {@link Queue#consume(Handler, ConsumeOptions)}.
 *
 * <p>Reconnects automatically after connection drops and consumes until closed. {@link #close()}
 * (or {@link #close(Duration)}) stops deliveries, waits for running handlers up to the timeout,
 * lets their settlements complete and closes the stream. It is safe to call {@code close} more than once.
 * Implements {@link AutoCloseable}, so {@code try (Worker w = queue.consume(...))} also works.
 */
public final class Worker implements AutoCloseable {
    private static final long ROUTINE_SESSION_MS = 10_000;
    private static final long INITIAL_RECONNECT_MS = 500;
    private static final long MAX_RECONNECT_MS = 15_000;
    private static final long STREAM_CLOSE_GRACE_MS = 2_000;
    private static final ThreadLocal<Boolean> IN_HANDLER = new ThreadLocal<>();

    private final String queueName;
    private final Handler handler;
    private final Transport transport;
    private final Consumer<Throwable> onError;
    private final int prefetch;
    private final boolean autoAck;
    private final boolean autoExtendLease;
    private final long leaseMs;
    private final long shutdownTimeoutMs;
    private final Runnable onStopped;

    private final ExecutorService executor;
    private final Thread loopThread;
    private final Object lock = new Object();
    private final Set<LeaseKeeper> keepers = new HashSet<>();
    private final CompletableFuture<Void> closedFuture = new CompletableFuture<>();

    private volatile boolean closing = false;
    private int inflight = 0;
    private ClientCall<ConsumeRequest, ConsumeResponse> currentCall;
    private CompletableFuture<Void> closeFuture;

    Worker(Transport transport, String queueName, Handler handler, ConsumeOptions options, Runnable onStopped) {
        if (handler == null) {
            throw Errors.invalid("handler is required");
        }
        ConsumeOptions opts = options == null ? new ConsumeOptions() : options;
        int prefetch = opts.getPrefetch();
        if (prefetch < 1 || prefetch > 100) {
            throw Errors.invalid("prefetch must be an integer from 1 to 100");
        }
        long leaseSeconds = opts.getLeaseDurationSeconds();
        if (leaseSeconds < 1 || leaseSeconds > Integer.MAX_VALUE / 2L) {
            throw Errors.invalid("leaseDurationSeconds must be at least 1");
        }
        Duration shutdownTimeout = opts.getShutdownTimeout() == null ? Duration.ofSeconds(30) : opts.getShutdownTimeout();
        if (shutdownTimeout.isNegative()) {
            throw Errors.invalid("shutdownTimeout must not be negative");
        }
        this.transport = transport;
        this.queueName = queueName;
        this.handler = handler;
        this.prefetch = prefetch;
        this.autoAck = opts.isAutoAck();
        this.autoExtendLease = opts.isAutoExtendLease();
        this.leaseMs = leaseSeconds * 1000L;
        this.shutdownTimeoutMs = shutdownTimeout.toMillis();
        this.onStopped = onStopped;
        this.onError = opts.getOnError() != null ? opts.getOnError() : error ->
                System.err.println("[kariz] " + (error.getMessage() != null ? error.getMessage() : error));

        AtomicInteger threadNumber = new AtomicInteger();
        ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "kariz-handler-" + queueName + "-" + threadNumber.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        this.executor = Executors.newFixedThreadPool(prefetch, factory);
        this.loopThread = new Thread(this::runLoop, "kariz-consumer-" + queueName);
        this.loopThread.setDaemon(true);
        this.loopThread.start();
    }

    /**
     * A connection that worked for at least 10 seconds and then dropped (idle timeout, proxy or
     * server restart) is reopened silently without calling {@code onError}.
     */
    public static boolean isRoutineDisconnect(KarizErrorCode code, long livedMillis) {
        return livedMillis >= ROUTINE_SESSION_MS
                && (code == KarizErrorCode.UNAVAILABLE
                        || code == KarizErrorCode.UNKNOWN
                        || code == KarizErrorCode.TIMEOUT);
    }

    public static boolean isRoutineDisconnect(KarizErrorCode code, Duration lived) {
        return isRoutineDisconnect(code, lived.toMillis());
    }

    /** Queue name this worker consumes from. */
    public String queueName() {
        return queueName;
    }

    /** True once shutdown or a fatal stream error has started. */
    public boolean isClosing() {
        return closing;
    }

    /** Completes when the consumer loop has fully stopped. */
    public CompletableFuture<Void> closed() {
        return closedFuture;
    }

    /** Waits for running handlers up to the configured {@link ConsumeOptions#getShutdownTimeout()} (default 30s), then disconnects. */
    @Override
    public void close() {
        close(Duration.ofMillis(shutdownTimeoutMs));
    }

    /** Like {@link #close()}, overriding how long to wait for running handlers. */
    public void close(Duration timeout) {
        Futures.await(closeAsync(timeout));
    }

    /** Millisecond convenience overload for {@link #close(Duration)}. */
    public void close(long timeoutMs) {
        close(Duration.ofMillis(timeoutMs));
    }

    public CompletableFuture<Void> closeAsync() {
        return closeAsync(Duration.ofMillis(shutdownTimeoutMs));
    }

    public CompletableFuture<Void> closeAsync(Duration timeout) {
        long timeoutMs = (timeout == null ? Duration.ofMillis(shutdownTimeoutMs) : timeout).toMillis();
        if (timeoutMs < 0) {
            return Futures.failedFuture(Errors.invalid("timeout must not be negative"));
        }
        final CompletableFuture<Void> result;
        synchronized (lock) {
            if (closeFuture != null) {
                return closeFuture;
            }
            closing = true;
            closeFuture = new CompletableFuture<>();
            result = closeFuture;
        }
        boolean fromHandler = Boolean.TRUE.equals(IN_HANDLER.get());
        Thread thread = new Thread(() -> {
            try {
                shutdown(timeoutMs, fromHandler);
                result.complete(null);
            } catch (Throwable error) {
                result.completeExceptionally(error);
            }
        }, "kariz-shutdown-" + queueName);
        thread.setDaemon(true);
        thread.start();
        return result;
    }

    private void shutdown(long timeoutMs, boolean calledFromHandler) {
        if (!calledFromHandler && timeoutMs > 0) {
            long deadline = System.currentTimeMillis() + timeoutMs;
            synchronized (lock) {
                while (inflight > 0) {
                    long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0) {
                        break;
                    }
                    try {
                        lock.wait(remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }

        stopKeepers();

        ClientCall<ConsumeRequest, ConsumeResponse> call;
        synchronized (lock) {
            call = currentCall;
        }
        if (call != null) {
            try {
                call.halfClose();
            } catch (Throwable ignored) {
                // already closed by the server or transport
            }
        }

        loopThread.interrupt();

        if (!calledFromHandler) {
            try {
                loopThread.join(STREAM_CLOSE_GRACE_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        synchronized (lock) {
            if (currentCall != null) {
                try {
                    currentCall.cancel("worker closed", null);
                } catch (Throwable ignored) {
                    // best effort
                }
            }
        }

        if (call != null) {
            try {
                call.cancel("worker closed", null);
            } catch (Throwable ignored) {
                // best effort
            }
        }

        if (!calledFromHandler) {
            try {
                loopThread.join(STREAM_CLOSE_GRACE_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (!loopThread.isAlive()) {
            closedFuture.complete(null);
        }
        notifyStopped();
    }

    private void runLoop() {
        long delayMs = INITIAL_RECONNECT_MS;
        try {
            while (!closing) {
                long startedAt = System.currentTimeMillis();
                SessionResult result;
                try {
                    result = runSession();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (closing) {
                    break;
                }
                Throwable error = result.error();
                if (error != null) {
                    KarizError failure = Errors.fromGrpc(error);
                    long livedMs = System.currentTimeMillis() - startedAt;
                    if (!isRoutineDisconnect(failure.code(), livedMs)) {
                        report(failure);
                    }
                    if (failure.code() == KarizErrorCode.INVALID_ARGUMENT) {
                        closing = true;
                        break;
                    }
                }
                if (result.received() || System.currentTimeMillis() - startedAt > ROUTINE_SESSION_MS) {
                    delayMs = INITIAL_RECONNECT_MS;
                }
                if (!sleepReconnect(delayMs)) {
                    break;
                }
                delayMs = Math.min(delayMs * 2, MAX_RECONNECT_MS);
            }
        } finally {
            closing = true;
            stopKeepers();
            synchronized (lock) {
                if (currentCall != null) {
                    try {
                        currentCall.cancel("consumer stopped", null);
                    } catch (Throwable ignored) {
                        // best effort
                    }
                    currentCall = null;
                }
            }
            executor.shutdown();
            closedFuture.complete(null);
            notifyStopped();
        }
    }

    private final java.util.concurrent.atomic.AtomicBoolean stoppedNotified =
            new java.util.concurrent.atomic.AtomicBoolean(false);

    private void notifyStopped() {
        if (onStopped != null && stoppedNotified.compareAndSet(false, true)) {
            try {
                onStopped.run();
            } catch (Throwable ignored) {
                // cleanup callback must not break shutdown
            }
        }
    }

    private boolean sleepReconnect(long delayMs) {
        try {
            Thread.sleep(Retry.jitter(delayMs));
            return !closing;
        } catch (InterruptedException e) {
            return false;
        }
    }

    private static final class SessionResult {
        final boolean received;
        final Throwable error;

        SessionResult(boolean received, Throwable error) {
            this.received = received;
            this.error = error;
        }

        boolean received() { return received; }
        Throwable error() { return error; }
    }

    private static final class SessionHandle {
        volatile boolean received;
        final CompletableFuture<SessionResult> done = new CompletableFuture<>();
    }

    private SessionResult runSession() throws InterruptedException {
        ClientCall<ConsumeRequest, ConsumeResponse> call = transport.channel().newCall(
                QueueServiceGrpc.getConsumeMethod(),
                CallOptions.DEFAULT
                        .withMaxInboundMessageSize(Transport.MAX_MESSAGE_BYTES)
                        .withMaxOutboundMessageSize(Transport.MAX_MESSAGE_BYTES));
        SessionHandle session = new SessionHandle();

        synchronized (lock) {
            if (closing) {
                call.cancel("worker closing", null);
                return new SessionResult(false, null);
            }
            currentCall = call;
        }

        try {
            call.start(new ClientCall.Listener<ConsumeResponse>() {
                @Override
                public void onMessage(ConsumeResponse message) {
                    session.received = true;
                    try {
                        onEvent(message);
                    } catch (Throwable error) {
                        report(error);
                    }
                }

                @Override
                public void onClose(Status status, Metadata trailers) {
                    clearCurrentCall(call);
                    if (status.isOk() || closing) {
                        session.done.complete(new SessionResult(session.received, null));
                    } else {
                        session.done.complete(new SessionResult(session.received, status.asRuntimeException()));
                    }
                }

                @Override
                public void onReady() {}
            }, new Metadata());
            call.request(Integer.MAX_VALUE);
            call.sendMessage(ConsumeRequest.newBuilder()
                    .setSubscribe(Subscribe.newBuilder().setQueue(queueName).setPrefetch(prefetch))
                    .build());
        } catch (Throwable error) {
            clearCurrentCall(call);
            try {
                call.cancel("subscribe failed", error);
            } catch (Throwable ignored) {
                // best effort
            }
            session.done.complete(new SessionResult(session.received, error));
        }

        try {
            return session.done.get();
        } catch (InterruptedException e) {
            try {
                call.cancel("consumer interrupted", null);
            } catch (Throwable ignored) {
                // best effort
            }
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = Errors.unwrap(e);
            return new SessionResult(session.received, cause);
        }
    }

    private void clearCurrentCall(ClientCall<ConsumeRequest, ConsumeResponse> call) {
        synchronized (lock) {
            if (currentCall == call) {
                currentCall = null;
            }
        }
    }

    private void onEvent(ConsumeResponse event) {
        switch (event.getEventCase()) {
            case DELIVERY:
                onDelivery(event.getDelivery());
                break;
            case ACK_RESULT:
                if (!event.getAckResult().getAccepted()) {
                    report(new KarizError(
                            KarizErrorCode.FAILED_PRECONDITION,
                            "the server did not accept the settlement: the message lease had expired"));
                }
                break;
            case NACK_RESULT:
                if (!event.getNackResult().getAccepted()) {
                    report(new KarizError(
                            KarizErrorCode.FAILED_PRECONDITION,
                            "the server did not accept the settlement: the message lease had expired"));
                }
                break;
            default:
                // extend_lease_result and unset events are informational only
                break;
        }
    }

    private void onDelivery(Delivery delivery) {
        synchronized (lock) {
            if (closing) {
                nackClosing(delivery.getMessageId());
                return;
            }
            inflight++;
        }
        try {
            executor.execute(() -> {
                try {
                    processOne(delivery);
                } finally {
                    synchronized (lock) {
                        inflight--;
                        if (inflight == 0) {
                            lock.notifyAll();
                        }
                    }
                }
            });
        } catch (RejectedExecutionException e) {
            synchronized (lock) {
                inflight--;
                if (inflight == 0) {
                    lock.notifyAll();
                }
            }
            nackClosing(delivery.getMessageId());
        }
    }

    private void processOne(Delivery delivery) {
        AtomicReference<LeaseKeeper> keeperRef = new AtomicReference<>();
        Runnable stopKeeper = () -> {
            LeaseKeeper keeper = keeperRef.getAndSet(null);
            if (keeper != null) {
                keeper.stop();
                synchronized (lock) {
                    keepers.remove(keeper);
                }
            }
        };

        byte[] body = delivery.getPayload().toByteArray();
        Object data = null;
        NonRetryableError decodeFailure = null;
        try {
            data = Codec.decode(body, delivery.getContentType());
        } catch (Exception error) {
            decodeFailure = new NonRetryableError("payload is not valid for its content type", error);
        }

        Message message = new Message(
                transport,
                queueName,
                delivery.getMessageId(),
                data,
                body,
                delivery.getContentType(),
                delivery.getHeadersMap(),
                delivery.getAttempt(),
                delivery.getGroupId(),
                stopKeeper);

        if (autoExtendLease && decodeFailure == null) {
            LeaseKeeper keeper = new LeaseKeeper(
                    () -> {
                        ExtendMessageLeaseRequest request = ExtendMessageLeaseRequest.newBuilder()
                                .setQueue(queueName)
                                .setMessageId(delivery.getMessageId())
                                .build();
                        return transport.unary(s -> s.extendMessageLease(request))
                                .thenApply(ExtendMessageLeaseResponse::getAccepted);
                    },
                    leaseMs,
                    this::report,
                    () -> {
                        if (message.isHandlerRunning()) {
                            report(new KarizError(
                                    KarizErrorCode.FAILED_PRECONDITION,
                                    "lease was lost; the message may be processed again"));
                        }
                        stopKeeper.run();
                    });
            synchronized (lock) {
                keeperRef.set(keeper);
                if (closing) {
                    keeper.stop();
                } else {
                    keepers.add(keeper);
                    keeper.schedule();
                }
            }
        }

        Throwable failure = decodeFailure;
        boolean succeeded = false;
        if (decodeFailure == null) {
            IN_HANDLER.set(Boolean.TRUE);
            message.setHandlerRunning(true);
            try {
                handler.handle(message);
                succeeded = true;
            } catch (Throwable error) {
                failure = error;
            } finally {
                message.setHandlerRunning(false);
                IN_HANDLER.remove();
            }
        } else {
            message.setHandlerRunning(false);
        }

        CompletableFuture<Void> pending = message.pendingFuture();
        if (pending != null) {
            try {
                pending.get();
            } catch (Throwable ignored) {
                // settlement errors are delivered to the caller of ack/nack; state is checked below
            }
        }

        if (!autoAck) {
            if (!succeeded) {
                stopKeeper.run();
                String text = failure.getMessage() != null ? failure.getMessage() : String.valueOf(failure);
                report(new RuntimeException(
                        "handler for message " + message.id() + " failed and autoAck is off, so the message stays open: " + text,
                        failure));
            }
            return;
        }

        stopKeeper.run();
        if (!message.state().equals(Message.OPEN)) {
            if (!succeeded) {
                report(failure);
            }
            return;
        }

        if (succeeded) {
            try {
                message.ack();
            } catch (Throwable error) {
                report(Errors.fromGrpc(error));
            }
            return;
        }

        NackOptions options = new NackOptions()
                .setRetryable(!Errors.isNonRetryable(failure))
                .setErrorCode(Errors.errorCode(failure))
                .setErrorMessage(Errors.limit(failure.getMessage() != null ? failure.getMessage() : "", 1000));
        try {
            message.nack(options);
        } catch (Throwable error) {
            report(Errors.fromGrpc(error));
        }
    }

    private void nackClosing(String messageId) {
        NackMessageRequest request = NackMessageRequest.newBuilder()
                .setQueue(queueName)
                .setMessageId(messageId)
                .setRetryable(true)
                .setErrorCode("worker_closing")
                .setErrorMessage("worker is shutting down")
                .build();
        Retry.withRetry(() -> transport.unary(s -> s.nackMessage(request)), 5, 300, transport::isClosed)
                .whenComplete((response, error) -> {
                    if (error != null) {
                        report(Errors.fromGrpc(error));
                    }
                });
    }

    private void report(Throwable error) {
        Throwable cause = Errors.unwrap(error);
        if (closing && cause instanceof KarizError) {
            KarizError ke = (KarizError) cause;
            if (ke.code() == KarizErrorCode.UNKNOWN) {
                return;
            }
        }
        if (closing && cause != null && io.grpc.Status.fromThrowable(cause).getCode() == io.grpc.Status.Code.CANCELLED) {
            return;
        }
        try {
            onError.accept(cause != null ? cause : new RuntimeException("unknown consumer error"));
        } catch (Throwable ignored) {
            // a failing error handler must not stop the worker
        }
    }

    private void stopKeepers() {
        List<LeaseKeeper> snapshot;
        synchronized (lock) {
            snapshot = new ArrayList<>(keepers);
            keepers.clear();
        }
        for (LeaseKeeper keeper : snapshot) {
            keeper.stop();
        }
    }

    /** Renews a message lease periodically until stopped, settled, or lost by the server. */
    static final class LeaseKeeper {
        private final long leaseMs;
        private final Supplier<CompletableFuture<Boolean>> extend;
        private final Consumer<Throwable> onError;
        private final Runnable onLost;
        private final Object lock = new Object();
        private long expiresAtMs;
        private boolean stopped;
        private ScheduledFuture<?> timer;

        LeaseKeeper(
                Supplier<CompletableFuture<Boolean>> extend,
                long leaseMs,
                Consumer<Throwable> onError,
                Runnable onLost) {
            this.extend = extend;
            this.leaseMs = leaseMs;
            this.onError = onError;
            this.onLost = onLost;
            this.expiresAtMs = System.currentTimeMillis() + leaseMs;
        }

        void schedule() {
            synchronized (lock) {
                if (stopped) {
                    return;
                }
                long waitMs = Math.max(500, expiresAtMs - leaseMs / 3 - System.currentTimeMillis());
                timer = Retry.scheduler().schedule(this::tick, waitMs, TimeUnit.MILLISECONDS);
            }
        }

        private void tick() {
            synchronized (lock) {
                if (stopped) {
                    return;
                }
            }
            CompletableFuture<Boolean> future;
            try {
                future = extend.get();
            } catch (Throwable error) {
                future = Futures.failedFuture(error);
            }
            future.whenComplete((accepted, error) -> {
                synchronized (lock) {
                    if (stopped) {
                        return;
                    }
                }
                if (error != null) {
                    onError.accept(Errors.fromGrpc(error));
                    schedule();
                    return;
                }
                if (!Boolean.TRUE.equals(accepted)) {
                    stop();
                    onLost.run();
                    return;
                }
                synchronized (lock) {
                    if (stopped) {
                        return;
                    }
                    expiresAtMs += leaseMs;
                }
                schedule();
            });
        }

        void stop() {
            synchronized (lock) {
                stopped = true;
                if (timer != null) {
                    timer.cancel(false);
                }
            }
        }
    }
}
