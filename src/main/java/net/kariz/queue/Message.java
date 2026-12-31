package net.kariz.queue;

import com.fasterxml.jackson.core.type.TypeReference;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;
import net.kariz.internal.Codec;
import net.kariz.internal.Errors;
import net.kariz.internal.Futures;
import net.kariz.internal.Retry;
import net.kariz.internal.Transport;
import net.kariz.queue.v1.AckMessageRequest;
import net.kariz.queue.v1.ExtendMessageLeaseRequest;
import net.kariz.queue.v1.NackMessageRequest;

/**
 * One message delivery.
 *
 * <p>Metadata is immutable. Settlement methods are safe to call from inside or after a handler:
 * calling {@link #ack()} twice is a no-op, calling {@link #nack()} after a successful {@link #ack()}
 * (or the reverse) fails with {@link KarizErrorCode#FAILED_PRECONDITION}, and a failed settlement
 * resets the message back to open so it can be settled again.
 */
public final class Message {
    static final String OPEN = "open";
    static final String ACKED = "acked";
    static final String NACKED = "nacked";

    private final String id;
    private final Object data;
    private final byte[] body;
    private final String contentType;
    private final Map<String, String> headers;
    private final int attempt;
    private final String groupId;

    private final Transport transport;
    private final String queueName;
    private final Runnable stopKeeper;
    private final Object stateLock = new Object();
    private String state = OPEN;
    private CompletableFuture<Void> pending;
    private volatile boolean handlerRunning;

    Message(
            Transport transport,
            String queueName,
            String id,
            Object data,
            byte[] body,
            String contentType,
            Map<String, String> headers,
            int attempt,
            String groupId,
            Runnable stopKeeper) {
        this.transport = transport;
        this.queueName = queueName;
        this.id = id;
        this.data = data;
        this.body = body == null ? new byte[0] : body.clone();
        this.contentType = contentType;
        this.headers = headers == null ? Collections.<String, String>emptyMap() : Collections.unmodifiableMap(new HashMap<String, String>(headers));
        this.attempt = attempt;
        this.groupId = groupId == null ? "" : groupId;
        this.stopKeeper = stopKeeper;
    }

    /** Message ID. Use it for idempotency in your application and for {@link Queue#ack(String)}. */
    public String id() {
        return id;
    }

    public String getId() {
        return id;
    }

    /** Decoded body: JSON becomes a Map, List, String, Number or Boolean; {@code text/*} becomes a String; otherwise {@code byte[]}. */
    public Object data() {
        return data;
    }

    public Object getData() {
        return data;
    }

    /**
     * Converts the body to a specific Java type (for example a POJO) with Jackson.
     * Throws {@link net.kariz.NonRetryableError} when the payload cannot be converted, so with
     * auto-ack enabled the message goes straight to dead letters instead of being retried.
     */
    public <T> T data(Class<T> type) {
        return Codec.toType(data, body, type);
    }

    /** Converts the body to a parameterized type such as {@code new TypeReference<List<Order>>() {}}. */
    public <T> T data(TypeReference<T> type) {
        return Codec.toType(data, body, type);
    }

    /** Raw payload bytes. */
    public byte[] body() {
        return body.clone();
    }

    public byte[] getBody() {
        return body();
    }

    /** Content type sent by the publisher, such as {@code application/json} or {@code text/plain; charset=utf-8}. */
    public String contentType() {
        return contentType;
    }

    public String getContentType() {
        return contentType;
    }

    /** Immutable headers map. */
    public Map<String, String> headers() {
        return headers;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    /** Delivery attempt number; 1 on the first delivery. */
    public int attempt() {
        return attempt;
    }

    public int getAttempt() {
        return attempt;
    }

    /** Group ID, or empty string when the message was published without one. */
    public String groupId() {
        return groupId;
    }

    public String getGroupId() {
        return groupId;
    }

    /** Acknowledges the message. Calling it again after a successful ack is a no-op. */
    public void ack() {
        Futures.await(ackAsync());
    }

    public CompletableFuture<Void> ackAsync() {
        return settle(ACKED, () -> {
            AckMessageRequest request = AckMessageRequest.newBuilder()
                    .setQueue(queueName)
                    .setMessageId(id)
                    .build();
            return settlementCall(() -> transport.unary(s -> s.ackMessage(request))).thenApply(r -> (Void) null);
        });
    }

    /** Gives the message back: retried by default, or sent to dead letters with {@link NackOptions#setRetryable(boolean)} false. */
    public void nack() {
        nack(new NackOptions());
    }

    public void nack(NackOptions options) {
        Futures.await(nackAsync(options));
    }

    public CompletableFuture<Void> nackAsync() {
        return nackAsync(new NackOptions());
    }

    public CompletableFuture<Void> nackAsync(NackOptions options) {
        NackOptions opts = options == null ? new NackOptions() : new NackOptions(options);
        String errorCode = Errors.limit(opts.getErrorCode(), 200);
        String errorMessage = Errors.limit(opts.getErrorMessage(), 1000);
        boolean retryable = opts.isRetryable();
        return settle(NACKED, () -> {
            NackMessageRequest request = NackMessageRequest.newBuilder()
                    .setQueue(queueName)
                    .setMessageId(id)
                    .setRetryable(retryable)
                    .setErrorCode(errorCode)
                    .setErrorMessage(errorMessage)
                    .build();
            return settlementCall(() -> transport.unary(s -> s.nackMessage(request)))
                    .thenCompose(response -> {
                        if (!response.getAccepted()) {
                            return Futures.failedFuture(new KarizError(
                                    KarizErrorCode.FAILED_PRECONDITION, "the message is not in flight"));
                        }
                        return CompletableFuture.completedFuture(null);
                    });
        });
    }

    /** Adds the queue's visibility timeout to this message's lease once. Fails if the message is already settled or lease expired. */
    public void extendLease() {
        Futures.await(extendLeaseAsync());
    }

    public CompletableFuture<Void> extendLeaseAsync() {
        synchronized (stateLock) {
            if (!state.equals(OPEN)) {
                return Futures.failedFuture(new KarizError(
                        KarizErrorCode.FAILED_PRECONDITION, "the message was already " + state));
            }
        }
        ExtendMessageLeaseRequest request = ExtendMessageLeaseRequest.newBuilder()
                .setQueue(queueName)
                .setMessageId(id)
                .build();
        return settlementCall(() -> transport.unary(s -> s.extendMessageLease(request)))
                .thenCompose(response -> {
                    if (!response.getAccepted()) {
                        return Futures.failedFuture(new KarizError(
                                KarizErrorCode.FAILED_PRECONDITION, "the message is not in flight or its lease has expired"));
                    }
                    return CompletableFuture.completedFuture(null);
                });
    }

    private <T> CompletableFuture<T> settlementCall(Supplier<CompletableFuture<T>> call) {
        return Retry.withRetry(call, 5, 300, transport::isClosed)
                .handle((value, error) -> {
                    if (error != null) {
                        throw new java.util.concurrent.CompletionException(Errors.fromGrpc(error));
                    }
                    return value;
                });
    }

    private CompletableFuture<Void> settle(String target, Supplier<CompletableFuture<Void>> run) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        synchronized (stateLock) {
            if (state.equals(target)) {
                return pending != null ? pending : CompletableFuture.completedFuture(null);
            }
            if (!state.equals(OPEN)) {
                return Futures.failedFuture(new KarizError(
                        KarizErrorCode.FAILED_PRECONDITION, "the message was already " + state));
            }
            state = target;
            pending = result;
        }
        stopKeeper();
        CompletableFuture<Void> operation;
        try {
            operation = Objects.requireNonNull(run.get(), "settlement future");
        } catch (Throwable error) {
            operation = Futures.failedFuture(error);
        }
        operation.whenComplete((value, error) -> {
            if (error != null) {
                synchronized (stateLock) {
                    state = OPEN;
                    pending = null;
                }
                result.completeExceptionally(Futures.propagate(error));
            } else {
                result.complete(null);
            }
        });
        return result;
    }

    void stopKeeper() {
        if (stopKeeper != null) {
            try {
                stopKeeper.run();
            } catch (Throwable ignored) {
                // keeper cleanup must never break settlement
            }
        }
    }

    String state() {
        synchronized (stateLock) {
            return state;
        }
    }

    CompletableFuture<Void> pendingFuture() {
        synchronized (stateLock) {
            return pending;
        }
    }

    boolean isHandlerRunning() {
        return handlerRunning;
    }

    void setHandlerRunning(boolean running) {
        this.handlerRunning = running;
    }
}
