package net.kariz.queue;

import com.google.protobuf.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import net.kariz.internal.Codec;
import net.kariz.internal.Errors;
import net.kariz.internal.Futures;
import net.kariz.internal.Retry;
import net.kariz.internal.Transport;
import net.kariz.queue.v1.AckMessageRequest;
import net.kariz.queue.v1.CreateQueueRequest;
import net.kariz.queue.v1.DeadLetterOrBuilder;
import net.kariz.queue.v1.DeleteQueueRequest;
import net.kariz.queue.v1.ExtendMessageLeaseRequest;
import net.kariz.queue.v1.GetDeadLetterRequest;
import net.kariz.queue.v1.GetQueueRequest;
import net.kariz.queue.v1.ListDeadLettersRequest;
import net.kariz.queue.v1.NackMessageRequest;
import net.kariz.queue.v1.PublishRequest;
import net.kariz.queue.v1.QueueInfoOrBuilder;
import net.kariz.queue.v1.RedriveDeadLettersRequest;
import net.kariz.queue.v1.UpdateQueueRequest;

/**
 * A handle to one KARIZ queue. Obtaining a handle with {@code kariz.queue(name)} validates the name
 * and performs no network calls; queues themselves are created implicitly on first publish/consume
 * (with the {@code queue:create} scope) or explicitly with {@link #create()}.
 *
 * <p>Every method has a synchronous form (blocking the calling thread, with transient-error retries)
 * and an asynchronous form suffixed with {@code Async} returning {@link CompletableFuture}.
 * Instances are safe for concurrent use.
 */
public final class Queue {
    /** State returned by {@link #ack(String)} when the message was acknowledged now. */
    public static final String ACKED = "acked";
    /** State returned by {@link #ack(String)} when the message was already acknowledged. */
    public static final String ALREADY_ACKED = "already_acked";

    private static final Pattern QUEUE_NAME = Pattern.compile("^[A-Za-z0-9._-]{1,80}$");
    private static final String QUEUE_NAME_ERROR =
            "queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen";
    private static final int MAX_DELAY_SECONDS = 94_608_000; // 1095 days
    private static final int REDRIVE_CHUNK = 100;

    private final Transport transport;
    private final String name;
    private final Consumer<Worker> trackWorker;

    /** Internal constructor; obtain queue handles via {@link net.kariz.Kariz#queue(String)}. */
    public Queue(Transport transport, String name, Consumer<Worker> trackWorker) {
        validateQueueName(name);
        this.transport = transport;
        this.name = name;
        this.trackWorker = trackWorker;
    }

    /** Queue name. */
    public String name() {
        return name;
    }

    public String getName() {
        return name;
    }

    // ------------------------------------------------------------------
    // Publishing
    // ------------------------------------------------------------------

    /** Publishes a message: Strings as UTF-8 text, byte[]/ByteBuffer as raw bytes, anything else as JSON. */
    public SendResult send(Object data) {
        return send(data, new SendOptions());
    }

    /**
     * Publishes a message with options such as a stable {@code messageId} (makes retries idempotent),
     * {@code groupId}, delay/schedule or {@code maxAttempts}. Retries transient failures up to 4 attempts.
     */
    public SendResult send(Object data, SendOptions options) {
        return Futures.await(sendAsync(data, options));
    }

    public CompletableFuture<SendResult> sendAsync(Object data) {
        return sendAsync(data, new SendOptions());
    }

    public CompletableFuture<SendResult> sendAsync(Object data, SendOptions options) {
        return Futures.run(() -> {
            transport.ensureOpen();
            SendOptions opts = options == null ? new SendOptions() : options;
            Integer delay = opts.getDelaySeconds();
            Instant scheduledAt = opts.getScheduledAt();
            if (delay != null && (delay < 0 || delay > MAX_DELAY_SECONDS)) {
                throw Errors.invalid("delaySeconds must be between 0 and " + MAX_DELAY_SECONDS);
            }
            if (delay != null && scheduledAt != null) {
                throw Errors.invalid("use delaySeconds or scheduledAt, not both");
            }
            Integer maxAttempts = opts.getMaxAttempts();
            if (maxAttempts != null && (maxAttempts < 1 || maxAttempts > 50)) {
                throw Errors.invalid("maxAttempts must be between 1 and 50");
            }
            String messageId = opts.getMessageId();
            if (messageId == null) {
                messageId = UUID.randomUUID().toString();
            } else {
                requireMessageId(messageId);
            }
            Codec.Encoded encoded = Codec.encode(data);

            PublishRequest.Builder builder = PublishRequest.newBuilder()
                    .setQueue(name)
                    .setPayload(com.google.protobuf.ByteString.copyFrom(encoded.payload()))
                    .setContentType(encoded.contentType())
                    .setMessageId(messageId)
                    .setGroupId(opts.getGroupId() != null ? opts.getGroupId() : "")
                    .setDelaySeconds(delay != null ? delay : 0)
                    .putAllHeaders(opts.getHeaders() != null ? opts.getHeaders() : Collections.<String, String>emptyMap());
            if (maxAttempts != null) {
                builder.setMaxAttempts(maxAttempts);
            }
            if (scheduledAt != null) {
                builder.setScheduledAt(Timestamp.newBuilder()
                        .setSeconds(scheduledAt.getEpochSecond())
                        .setNanos(scheduledAt.getNano())
                        .build());
            }
            PublishRequest request = builder.build();
            return callWithRetry(() -> transport.unary(s -> s.publish(request)))
                    .thenApply(response -> new SendResult(response.getMessageId(), response.getDuplicate()));
        });
    }

    // ------------------------------------------------------------------
    // Consuming
    // ------------------------------------------------------------------

    /** Starts a background consumer worker with default options (prefetch 1, autoAck on). */
    public Worker consume(Handler handler) {
        return consume(handler, new ConsumeOptions());
    }

    /**
     * Starts a background consumer worker and returns immediately. Handlers run on a pool sized by
     * {@link ConsumeOptions#getPrefetch()}. Stops automatically when {@link net.kariz.Kariz#close()} is called.
     */
    public Worker consume(Handler handler, ConsumeOptions options) {
        transport.ensureOpen();
        Worker worker = new Worker(transport, name, handler, options, null);
        if (trackWorker != null) {
            try {
                trackWorker.accept(worker);
            } catch (Throwable error) {
                worker.close(Duration.ZERO);
                throw error;
            }
        }
        return worker;
    }

    // ------------------------------------------------------------------
    // Management
    // ------------------------------------------------------------------

    /** Creates the queue explicitly. Fails with {@code already_exists} when the name is taken. Needs {@code queue:create}. */
    public void create() {
        Futures.await(createAsync());
    }

    public CompletableFuture<Void> createAsync() {
        return Futures.run(() -> {
            transport.ensureOpen();
            CreateQueueRequest request = CreateQueueRequest.newBuilder().setName(name).build();
            return callWithRetry(() -> transport.unary(s -> s.createQueue(request))).thenApply(r -> null);
        });
    }

    /** Returns queue settings and message counts. Needs {@code queue:manage}. */
    public QueueStats info() {
        return Futures.await(infoAsync());
    }

    public CompletableFuture<QueueStats> infoAsync() {
        return Futures.run(() -> {
            transport.ensureOpen();
            GetQueueRequest request = GetQueueRequest.newBuilder().setQueue(name).build();
            return callWithRetry(() -> transport.unary(s -> s.getQueue(request))).thenApply(response -> {
                QueueInfoOrBuilder q = response.getQueue();
                return new QueueStats(
                        q.getName(),
                        q.getStatus(),
                        q.getMaxAttempts(),
                        q.getVisibilityTimeoutSeconds(),
                        Instant.ofEpochMilli(q.getCreatedAtUnixMs()),
                        response.getReady(),
                        response.getDelayed(),
                        response.getInFlight(),
                        response.getDeadLettered());
            });
        });
    }

    /** Updates queue settings (only non-null fields) and returns updated info. Needs {@code queue:manage}. */
    public QueueInfo update(UpdateQueueOptions options) {
        return Futures.await(updateAsync(options));
    }

    public CompletableFuture<QueueInfo> updateAsync(UpdateQueueOptions options) {
        return Futures.run(() -> {
            transport.ensureOpen();
            UpdateQueueRequest.Builder builder = UpdateQueueRequest.newBuilder().setQueue(name);
            UpdateQueueOptions opts = options != null ? options : new UpdateQueueOptions();
            if (opts.getStatus() != null) {
                if (!QueueStatus.ACTIVE.equals(opts.getStatus()) && !QueueStatus.PAUSED.equals(opts.getStatus())) {
                    throw Errors.invalid("status must be \"active\" or \"paused\"");
                }
                builder.setStatus(opts.getStatus());
            }
            if (opts.getMaxAttempts() != null) {
                int maxAttempts = opts.getMaxAttempts();
                if (maxAttempts < 1 || maxAttempts > 50) {
                    throw Errors.invalid("maxAttempts must be an integer from 1 to 50");
                }
                builder.setMaxAttempts(maxAttempts);
            }
            if (opts.getVisibilityTimeoutSeconds() != null) {
                int seconds = opts.getVisibilityTimeoutSeconds();
                if (seconds < 1 || seconds > 43_200) {
                    throw Errors.invalid("visibilityTimeoutSeconds must be an integer from 1 to 43200");
                }
                builder.setVisibilityTimeoutSeconds(seconds);
            }
            if (opts.getStatus() == null && opts.getMaxAttempts() == null && opts.getVisibilityTimeoutSeconds() == null) {
                throw Errors.invalid("update needs at least one option");
            }
            UpdateQueueRequest request = builder.build();
            return callWithRetry(() -> transport.unary(s -> s.updateQueue(request))).thenApply(Queue::toInfo);
        });
    }

    /** Pauses the queue: nothing is delivered and publishing fails while paused. Messages stay in the queue. Needs {@code queue:manage}. */
    public void pause() {
        Futures.await(pauseAsync());
    }

    public CompletableFuture<Void> pauseAsync() {
        return updateAsync(new UpdateQueueOptions().setStatus(QueueStatus.PAUSED)).thenApply(r -> null);
    }

    /** Resumes a paused queue. Needs {@code queue:manage}. */
    public void resume() {
        Futures.await(resumeAsync());
    }

    public CompletableFuture<Void> resumeAsync() {
        return updateAsync(new UpdateQueueOptions().setStatus(QueueStatus.ACTIVE)).thenApply(r -> null);
    }

    /** Starts deletion of the queue and all its messages; completes in the background. Needs {@code queue:manage}. */
    public void delete() {
        Futures.await(deleteAsync());
    }

    public CompletableFuture<Void> deleteAsync() {
        return Futures.run(() -> {
            transport.ensureOpen();
            DeleteQueueRequest request = DeleteQueueRequest.newBuilder().setQueue(name).build();
            return callWithRetry(() -> transport.unary(s -> s.deleteQueue(request))).thenApply(r -> null);
        });
    }

    /** Lists all dead-lettered messages across all pages. Needs {@code queue:manage}. */
    public List<DeadLetter> deadLetters() {
        return deadLetters(new ListOptions());
    }

    public List<DeadLetter> deadLetters(ListOptions options) {
        return Futures.await(deadLettersAsync(options));
    }

    public CompletableFuture<List<DeadLetter>> deadLettersAsync() {
        return deadLettersAsync(new ListOptions());
    }

    public CompletableFuture<List<DeadLetter>> deadLettersAsync(ListOptions options) {
        return Futures.run(() -> {
            transport.ensureOpen();
            int size = validatePageSize(options);
            List<DeadLetter> all = new ArrayList<>();
            return fetchDeadLetterPages(size, "", all).thenApply(ignored -> Collections.unmodifiableList(new ArrayList<DeadLetter>(all)));
        });
    }

    private CompletableFuture<Void> fetchDeadLetterPages(int pageSize, String pageToken, List<DeadLetter> sink) {
        ListDeadLettersRequest.Builder builder = ListDeadLettersRequest.newBuilder().setQueue(name).setPageSize(pageSize);
        if (!pageToken.isEmpty()) {
            builder.setPageToken(pageToken);
        }
        ListDeadLettersRequest request = builder.build();
        return callWithRetry(() -> transport.unary(s -> s.listDeadLetters(request))).thenCompose(response -> {
            for (DeadLetterOrBuilder raw : response.getMessagesList()) {
                sink.add(toDeadLetter(raw));
            }
            String next = response.getNextPageToken();
            if (next == null || next.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            return fetchDeadLetterPages(pageSize, next, sink);
        });
    }

    /** Returns one dead-lettered message with its decoded payload. Needs {@code queue:manage}. */
    public DeadLetterWithData deadLetter(String messageId) {
        return Futures.await(deadLetterAsync(messageId));
    }

    public CompletableFuture<DeadLetterWithData> deadLetterAsync(String messageId) {
        return Futures.run(() -> {
            transport.ensureOpen();
            requireMessageId(messageId);
            GetDeadLetterRequest request = GetDeadLetterRequest.newBuilder()
                    .setQueue(name)
                    .setMessageId(messageId)
                    .build();
            return callWithRetry(() -> transport.unary(s -> s.getDeadLetter(request))).thenApply(response -> {
                DeadLetter letter = toDeadLetter(response.getMessage());
                byte[] body = response.getPayload().toByteArray();
                Object data;
                try {
                    data = Codec.decode(body, letter.contentType());
                } catch (Exception error) {
                    data = body.clone();
                }
                return new DeadLetterWithData(letter, data, body);
            });
        });
    }

    /**
     * Redrives dead-lettered messages for a new set of delivery attempts. Select either specific IDs
     * (sent to the server in chunks of 100) or {@link RedriveOptions#all()}. Returns how many were redriven.
     * Needs {@code queue:manage}.
     */
    public int redrive(RedriveOptions options) {
        return Futures.await(redriveAsync(options));
    }

    public CompletableFuture<Integer> redriveAsync(RedriveOptions options) {
        return Futures.run(() -> {
            transport.ensureOpen();
            RedriveOptions opts = options != null ? options : new RedriveOptions();
            if (opts.isAll()) {
                if (opts.getMessageIds() != null && !opts.getMessageIds().isEmpty()) {
                    throw Errors.invalid("redrive needs messageIds or all: true, not both");
                }
                return redriveAllPages();
            }
            List<String> ids = opts.getMessageIds();
            if (ids == null || ids.isEmpty()) {
                throw Errors.invalid("redrive needs at least one message ID");
            }
            for (String id : ids) {
                requireMessageId(id);
            }
            return redriveChunks(ids, 0).thenApply(total -> total);
        });
    }

    private CompletableFuture<Integer> redriveAllPages() {
        return redriveAllLoop(0);
    }

    private CompletableFuture<Integer> redriveAllLoop(int total) {
        RedriveDeadLettersRequest request = RedriveDeadLettersRequest.newBuilder()
                .setQueue(name)
                .setAll(true)
                .build();
        return callWithRetry(() -> transport.unary(s -> s.redriveDeadLetters(request))).thenCompose(response -> {
            int nextTotal = total + response.getRedriven();
            if (!response.getHasMore() || response.getRedriven() == 0) {
                return CompletableFuture.completedFuture(nextTotal);
            }
            return redriveAllLoop(nextTotal);
        });
    }

    private CompletableFuture<Integer> redriveChunks(List<String> ids, int index) {
        if (index >= ids.size()) {
            return CompletableFuture.completedFuture(0);
        }
        List<String> chunk = ids.subList(index, Math.min(index + REDRIVE_CHUNK, ids.size()));
        RedriveDeadLettersRequest request = RedriveDeadLettersRequest.newBuilder()
                .setQueue(name)
                .addAllMessageIds(chunk)
                .build();
        return callWithRetry(() -> transport.unary(s -> s.redriveDeadLetters(request)))
                .thenCompose(response -> redriveChunks(ids, index + REDRIVE_CHUNK)
                        .thenApply(rest -> response.getRedriven() + rest));
    }

    // ------------------------------------------------------------------
    // Settlement by message ID (from any process)
    // ------------------------------------------------------------------

    /**
     * Acknowledges a message by ID from any process, with no Consume stream. Needs {@code queue:consume}.
     * Returns {@code "acked"} or {@code "already_acked"} if it was acknowledged before.
     */
    public String ack(String messageId) {
        return Futures.await(ackAsync(messageId));
    }

    public CompletableFuture<String> ackAsync(String messageId) {
        return Futures.run(() -> {
            transport.ensureOpen();
            requireMessageId(messageId);
            AckMessageRequest request = AckMessageRequest.newBuilder()
                    .setQueue(name)
                    .setMessageId(messageId)
                    .build();
            return callWithRetry(() -> transport.unary(s -> s.ackMessage(request))).thenApply(r -> r.getState());
        });
    }

    /** Rejects a message by ID with retryable=true. Returns false when the message is not in flight. Needs {@code queue:consume}. */
    public boolean nack(String messageId) {
        return nack(messageId, new NackOptions());
    }

    public boolean nack(String messageId, NackOptions options) {
        return Futures.await(nackAsync(messageId, options));
    }

    public CompletableFuture<Boolean> nackAsync(String messageId) {
        return nackAsync(messageId, new NackOptions());
    }

    public CompletableFuture<Boolean> nackAsync(String messageId, NackOptions options) {
        return Futures.run(() -> {
            transport.ensureOpen();
            requireMessageId(messageId);
            NackOptions opts = options == null ? new NackOptions() : options;
            NackMessageRequest request = NackMessageRequest.newBuilder()
                    .setQueue(name)
                    .setMessageId(messageId)
                    .setRetryable(opts.isRetryable())
                    .setErrorCode(Errors.limit(opts.getErrorCode(), 200))
                    .setErrorMessage(Errors.limit(opts.getErrorMessage(), 1000))
                    .build();
            return callWithRetry(() -> transport.unary(s -> s.nackMessage(request))).thenApply(r -> r.getAccepted());
        });
    }

    /** Extends a message's lease once by ID. Returns whether the extension was accepted and the new lease time. */
    public LeaseResult extendLease(String messageId) {
        return Futures.await(extendLeaseAsync(messageId));
    }

    public CompletableFuture<LeaseResult> extendLeaseAsync(String messageId) {
        return Futures.run(() -> {
            transport.ensureOpen();
            requireMessageId(messageId);
            ExtendMessageLeaseRequest request = ExtendMessageLeaseRequest.newBuilder()
                    .setQueue(name)
                    .setMessageId(messageId)
                    .build();
            return callWithRetry(() -> transport.unary(s -> s.extendMessageLease(request)))
                    .thenApply(r -> new LeaseResult(r.getAccepted(), Instant.ofEpochMilli(r.getLeaseUntilUnixMs())));
        });
    }

    // ------------------------------------------------------------------
    // Shared helpers (also used by Kariz)
    // ------------------------------------------------------------------

    <T> CompletableFuture<T> callWithRetry(java.util.function.Supplier<CompletableFuture<T>> call) {
        return Retry.withRetry(call, 4, 200, transport::isClosed);
    }

    static QueueInfo toInfo(QueueInfoOrBuilder raw) {
        return new QueueInfo(
                raw.getName(),
                raw.getStatus(),
                raw.getMaxAttempts(),
                raw.getVisibilityTimeoutSeconds(),
                Instant.ofEpochMilli(raw.getCreatedAtUnixMs()));
    }

    static DeadLetter toDeadLetter(DeadLetterOrBuilder raw) {
        return new DeadLetter(
                raw.getMessageId(),
                raw.getGroupId(),
                raw.getContentType(),
                raw.getPayloadSize(),
                Collections.unmodifiableMap(new HashMap<String, String>(raw.getHeadersMap())),
                raw.getAttemptCount(),
                raw.getRedriveCount(),
                raw.getLastErrorCode(),
                raw.getLastErrorMessage(),
                Instant.ofEpochMilli(raw.getDeadLetteredAtUnixMs()),
                Instant.ofEpochMilli(raw.getCreatedAtUnixMs()));
    }

    static void validateQueueName(String name) {
        if (name == null || !QUEUE_NAME.matcher(name).matches()) {
            throw Errors.invalid(QUEUE_NAME_ERROR);
        }
    }

    static void requireMessageId(String messageId) {
        if (messageId == null || messageId.length() < 1 || messageId.length() > 255) {
            throw Errors.invalid("messageId must be 1 to 255 characters");
        }
    }

    /** Validates and normalizes a page size; internal helper exposed for the client class. */
    public static int validatePageSize(ListOptions options) {
        Integer size = options != null ? options.getPageSize() : null;
        if (size == null) {
            return 0;
        }
        if (size < 0 || size > 100) {
            throw Errors.invalid("pageSize must be an integer from 1 to 100");
        }
        return size;
    }
}
