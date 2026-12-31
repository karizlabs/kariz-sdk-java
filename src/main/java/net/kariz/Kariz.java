package net.kariz;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import net.kariz.internal.Futures;
import net.kariz.internal.Retry;
import net.kariz.internal.Transport;
import net.kariz.queue.ListOptions;
import net.kariz.queue.Queue;
import net.kariz.queue.QueueInfo;
import net.kariz.queue.Worker;
import net.kariz.queue.v1.ListQueuesRequest;

/**
 * Entry point of the KARIZ SDK. Safe for concurrent use: create one instance and reuse it,
 * then close it (or use try-with-resources) when your application shuts down.
 *
 * <pre>{@code
 * try (Kariz kariz = new Kariz(new KarizOptions().setApiKey("YOUR_KARIZ_API_KEY"))) {
 *     Queue queue = kariz.queue("welcome-emails");
 *     queue.send(java.util.Collections.singletonMap("to", "user@example.com"));
 *     try (Worker worker = queue.consume(message -> {
 *         System.out.println(message.data());
 *     }, new ConsumeOptions().setPrefetch(10))) {
 *         Thread.sleep(10_000);
 *     }
 * }
 * }</pre>
 */
public final class Kariz implements AutoCloseable {
    /** Default gRPC endpoint when neither url option nor environment variables are set. */
    public static final String DEFAULT_URL = "kariz.net:443";

    private final String apiKey;
    private final String url;
    private final Duration timeout;
    private final Transport transport;
    private final Set<Worker> workers = ConcurrentHashMap.newKeySet();
    private final Object closeLock = new Object();
    private CompletableFuture<Void> closeFuture;

    /** Creates a client from options and environment variables (see {@link KarizOptions}). */
    public Kariz(KarizOptions options) {
        this(options, System.getenv());
    }

    /** Creates a client with the given API key, environment URL (or default), and default 30s timeout. */
    public Kariz(String apiKey) {
        this(new KarizOptions().setApiKey(apiKey));
    }

    Kariz(KarizOptions options, Map<String, String> env) {
        KarizOptions opts = options != null ? options : new KarizOptions();
        this.apiKey = opts.resolveApiKey(env);
        this.url = opts.resolveUrl(env);
        this.timeout = opts.resolveTimeout();
        this.transport = new Transport(this.url, this.apiKey, this.timeout);
    }

    /**
     * Returns a handle to a queue and validates its name (1 to 80 characters: letters, digits,
     * dot, underscore, hyphen) without making an RPC.
     */
    public Queue queue(String name) {
        ensureOpen();
        return new Queue(transport, name, this::track);
    }

    /** Lists all queues of the project across all pages. Needs {@code queue:manage}. */
    public List<QueueInfo> queues() {
        return queues(new ListOptions());
    }

    /** Lists all queues of the project across all pages, fetching {@code pageSize} per request. */
    public List<QueueInfo> queues(ListOptions options) {
        return Futures.await(queuesAsync(options));
    }

    public CompletableFuture<List<QueueInfo>> queuesAsync() {
        return queuesAsync(new ListOptions());
    }

    public CompletableFuture<List<QueueInfo>> queuesAsync(ListOptions options) {
        return Futures.run(() -> {
            ensureOpen();
            int size = Queue.validatePageSize(options);
            List<QueueInfo> all = new ArrayList<>();
            return fetchQueuePages(size, "", all).thenApply(ignored -> Collections.unmodifiableList(new ArrayList<QueueInfo>(all)));
        });
    }

    private CompletableFuture<Void> fetchQueuePages(int pageSize, String pageToken, List<QueueInfo> sink) {
        ListQueuesRequest.Builder builder = ListQueuesRequest.newBuilder().setPageSize(pageSize);
        if (!pageToken.isEmpty()) {
            builder.setPageToken(pageToken);
        }
        ListQueuesRequest request = builder.build();
        return Retry.withRetry(() -> transport.unary(s -> s.listQueues(request)), 4, 200, transport::isClosed)
                .thenCompose(response -> {
                    response.getQueuesList().forEach(raw -> sink.add(new QueueInfo(
                            raw.getName(),
                            raw.getStatus(),
                            raw.getMaxAttempts(),
                            raw.getVisibilityTimeoutSeconds(),
                            java.time.Instant.ofEpochMilli(raw.getCreatedAtUnixMs()))));
                    String next = response.getNextPageToken();
                    if (next == null || next.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return fetchQueuePages(pageSize, next, sink);
                });
    }

    /**
     * Stops all workers of this client, waits for their running handlers (up to each worker's
     * configured shutdown timeout, default 30s), then closes the gRPC connection. Safe to call twice.
     */
    @Override
    public void close() {
        Futures.await(closeAsync());
    }

    /** Like {@link #close()}, overriding the handler wait timeout of every worker. */
    public void close(Duration timeout) {
        Futures.await(closeAsync(timeout));
    }

    public CompletableFuture<Void> closeAsync() {
        return closeAsync(null);
    }

    public CompletableFuture<Void> closeAsync(Duration timeoutOverride) {
        final CompletableFuture<Void> result;
        List<Worker> snapshot;
        synchronized (closeLock) {
            if (closeFuture != null) {
                return closeFuture;
            }
            closeFuture = new CompletableFuture<>();
            result = closeFuture;
            snapshot = new ArrayList<>(workers);
        }
        List<CompletableFuture<Void>> closing = new ArrayList<>();
        for (Worker worker : snapshot) {
            closing.add(timeoutOverride != null ? worker.closeAsync(timeoutOverride) : worker.closeAsync());
        }
        CompletableFuture.allOf(closing.toArray(new CompletableFuture<?>[0]))
                .whenComplete((ignored, error) -> {
                    transport.close();
                    result.complete(null);
                });
        return result;
    }

    /** True once {@link #close()} has started. */
    public boolean isClosed() {
        synchronized (closeLock) {
            return closeFuture != null;
        }
    }

    private void track(Worker worker) {
        workers.add(worker);
        worker.closed().whenComplete((v, e) -> workers.remove(worker));
    }

    private void ensureOpen() {
        transport.ensureOpen();
    }

    String resolvedApiKey() {
        return apiKey;
    }

    String resolvedUrl() {
        return url;
    }

    Duration resolvedTimeout() {
        return timeout;
    }
}
