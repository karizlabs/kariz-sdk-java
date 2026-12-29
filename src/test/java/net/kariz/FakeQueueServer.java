package net.kariz;

import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.kariz.queue.v1.Ack;
import net.kariz.queue.v1.AckMessageRequest;
import net.kariz.queue.v1.AckMessageResponse;
import net.kariz.queue.v1.AckResult;
import net.kariz.queue.v1.ConsumeRequest;
import net.kariz.queue.v1.ConsumeResponse;
import net.kariz.queue.v1.CreateQueueRequest;
import net.kariz.queue.v1.CreateQueueResponse;
import net.kariz.queue.v1.DeadLetter;
import net.kariz.queue.v1.DeleteQueueRequest;
import net.kariz.queue.v1.DeleteQueueResponse;
import net.kariz.queue.v1.Delivery;
import net.kariz.queue.v1.ExtendLease;
import net.kariz.queue.v1.ExtendLeaseResult;
import net.kariz.queue.v1.ExtendMessageLeaseRequest;
import net.kariz.queue.v1.ExtendMessageLeaseResponse;
import net.kariz.queue.v1.GetDeadLetterRequest;
import net.kariz.queue.v1.GetDeadLetterResponse;
import net.kariz.queue.v1.GetQueueRequest;
import net.kariz.queue.v1.GetQueueResponse;
import net.kariz.queue.v1.ListDeadLettersRequest;
import net.kariz.queue.v1.ListDeadLettersResponse;
import net.kariz.queue.v1.ListQueuesRequest;
import net.kariz.queue.v1.ListQueuesResponse;
import net.kariz.queue.v1.Nack;
import net.kariz.queue.v1.NackMessageRequest;
import net.kariz.queue.v1.NackMessageResponse;
import net.kariz.queue.v1.NackResult;
import net.kariz.queue.v1.PublishRequest;
import net.kariz.queue.v1.PublishResponse;
import net.kariz.queue.v1.QueueInfo;
import net.kariz.queue.v1.QueueServiceGrpc;
import net.kariz.queue.v1.RedriveDeadLettersRequest;
import net.kariz.queue.v1.RedriveDeadLettersResponse;
import net.kariz.queue.v1.Subscribe;
import net.kariz.queue.v1.UpdateQueueRequest;

/**
 * In-memory implementation of QueueService for self-contained SDK tests.
 * Runs on a real localhost TCP socket on an ephemeral port.
 */
final class FakeQueueServer {
    private final Object lock = new Object();
    private final Map<String, FakeQueue> queues = new HashMap<>();
    private final Set<FakeSub> subs = new HashSet<>();
    private final Map<String, List<Status>> failures = new HashMap<>();
    private final ScheduledExecutorService ticker;

    private io.grpc.Server server;
    private int tokenSeq;
    private volatile boolean running = true;

    // Test observability counters
    final AtomicInteger publishRpcAttempts = new AtomicInteger();
    final java.util.Queue<String> publishMessageIds = new ConcurrentLinkedQueue<>();
    final java.util.Queue<Integer> redriveBatchSizes = new ConcurrentLinkedQueue<>();
    final AtomicInteger consumeStreamsOpened = new AtomicInteger();
    volatile int redriveAllPageLimit = 1000;

    FakeQueueServer() {
        this.ticker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "fake-queue-ticker");
            t.setDaemon(true);
            return t;
        });
    }

    void start() throws IOException {
        server = NettyServerBuilder.forPort(0).addService(new Service()).build().start();
        ScheduledFuture<?> ignored = ticker.scheduleWithFixedDelay(this::safeTick, 0, 35, TimeUnit.MILLISECONDS);
        ignored.getClass(); // keep reference semantics clear
    }

    int port() {
        return server.getPort();
    }

    String url() {
        return "http://127.0.0.1:" + port();
    }

    void stop() {
        running = false;
        ticker.shutdownNow();
        synchronized (lock) {
            for (FakeSub sub : new ArrayList<>(subs)) {
                closeSub(sub);
                try {
                    sub.observer.onError(Status.CANCELLED.asRuntimeException());
                } catch (Throwable ignored) {
                    // already closed
                }
            }
            subs.clear();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    void failNext(String method, Status status, int times) {
        synchronized (lock) {
            List<Status> list = failures.computeIfAbsent(method, k -> new ArrayList<>());
            for (int i = 0; i < times; i++) {
                list.add(status);
            }
        }
    }

    void clearFailures() {
        synchronized (lock) {
            failures.clear();
        }
    }

    private boolean consumeFailure(String method, StreamObserver<?> observer) {
        synchronized (lock) {
            List<Status> list = failures.get(method);
            if (list != null && !list.isEmpty()) {
                Status status = list.remove(0);
                observer.onError(status.asRuntimeException());
                return true;
            }
        }
        return false;
    }

    void dropStreams() {
        dropStreams(Status.UNAVAILABLE.withDescription("connection dropped"));
    }

    void dropStreams(Status status) {
        synchronized (lock) {
            for (FakeSub sub : new ArrayList<>(subs)) {
                closeSub(sub);
                try {
                    sub.observer.onError(status.asRuntimeException());
                } catch (Throwable ignored) {
                    // already closed
                }
            }
        }
    }

    void pushToQueue(String queueName, ConsumeResponse response) {
        synchronized (lock) {
            for (FakeSub sub : new ArrayList<>(subs)) {
                if (sub.queue.equals(queueName) && !sub.closed) {
                    send(sub, response);
                }
            }
        }
    }

    /** Publishes a message with a specific content type directly, bypassing client codec rules. */
    void publishRaw(String queue, String messageId, String contentType, byte[] payload) {
        PublishRequest.Builder b = PublishRequest.newBuilder()
                .setQueue(queue)
                .setMessageId(messageId)
                .setContentType(contentType)
                .setPayload(com.google.protobuf.ByteString.copyFrom(payload));
        Service s = new Service();
        s.publish(b.build(), new NoopObserver<>());
    }

    private void safeTick() {
        if (!running) {
            return;
        }
        try {
            List<FakeSub> snapshot;
            synchronized (lock) {
                long now = System.currentTimeMillis();
                for (FakeQueue q : queues.values()) {
                    for (FakeMessage m : q.messages.values()) {
                        if (m.state.equals("in_flight") && m.leaseUntil <= now) {
                            removeFromAllSubs(m.id);
                            if (m.attempt >= m.maxAttempts) {
                                deadLetterLocked(q, m, "lease_expired", "lease expired");
                            } else {
                                m.state = "ready";
                                m.availableAt = now;
                            }
                        }
                    }
                }
                snapshot = new ArrayList<>(subs);
            }
            for (FakeSub sub : snapshot) {
                tickSub(sub);
            }
        } catch (Throwable ignored) {
            // ticker must survive errors
        }
    }

    private void tickSub(FakeSub sub) {
        List<ConsumeResponse> outgoing = new ArrayList<>();
        synchronized (lock) {
            if (sub.closed) {
                return;
            }
            FakeQueue q = queues.get(sub.queue);
            if (q == null || !q.info.getStatus().equals("active")) {
                return;
            }
            // Release tokens that are no longer in flight for this subscription.
            sub.sent.entrySet().removeIf(e -> {
                FakeMessage m = q.messages.get(e.getKey());
                return m == null || !m.state.equals("in_flight") || !m.token.equals(e.getValue());
            });
            long now = System.currentTimeMillis();
            for (String id : q.order) {
                if (sub.sent.size() >= sub.prefetch) {
                    break;
                }
                if (sub.sent.containsKey(id)) {
                    continue;
                }
                FakeMessage m = q.messages.get(id);
                if (m == null || m.state.equals("acked") || m.state.equals("dead")) {
                    continue;
                }
                if (m.state.equals("in_flight")) {
                    continue;
                }
                if (m.availableAt > now) {
                    continue;
                }
                if (groupBlocked(q, m, now)) {
                    continue;
                }
                m.attempt++;
                m.state = "in_flight";
                m.leaseUntil = now + TimeUnit.SECONDS.toMillis(q.info.getVisibilityTimeoutSeconds());
                tokenSeq++;
                m.token = "tok-" + tokenSeq;
                sub.sent.put(id, m.token);
                Delivery delivery = Delivery.newBuilder()
                        .setMessageId(m.id)
                        .setDeliveryToken(m.token)
                        .setPayload(com.google.protobuf.ByteString.copyFrom(m.payload))
                        .setContentType(m.contentType)
                        .putAllHeaders(m.headers)
                        .setAttempt(m.attempt)
                        .setGroupId(m.groupId == null ? "" : m.groupId)
                        .build();
                outgoing.add(ConsumeResponse.newBuilder().setDelivery(delivery).build());
            }
        }
        for (ConsumeResponse response : outgoing) {
            synchronized (sub.outLock) {
                if (!sub.closed) {
                    try {
                        sub.observer.onNext(response);
                    } catch (Throwable ignored) {
                        // stream went away
                    }
                }
            }
        }
    }

    private boolean groupBlocked(FakeQueue q, FakeMessage target, long now) {
        if (target.groupId == null || target.groupId.isEmpty()) {
            return false;
        }
        for (String id : q.order) {
            if (id.equals(target.id)) {
                return false;
            }
            FakeMessage other = q.messages.get(id);
            if (other == null || !target.groupId.equals(other.groupId)) {
                continue;
            }
            if (other.state.equals("in_flight") && other.leaseUntil > now) {
                return true;
            }
            if (other.state.equals("ready") || other.state.equals("delayed")) {
                return true;
            }
        }
        return false;
    }

    private void removeFromAllSubs(String messageId) {
        for (FakeSub s : subs) {
            s.sent.remove(messageId);
        }
    }

    private void closeSub(FakeSub sub) {
        sub.closed = true;
        subs.remove(sub);
    }

    private FakeQueue queueLocked(String name, boolean create) {
        FakeQueue q = queues.get(name);
        if (q == null && create) {
            q = new FakeQueue(QueueInfo.newBuilder()
                    .setName(name)
                    .setStatus("active")
                    .setMaxAttempts(5)
                    .setVisibilityTimeoutSeconds(60)
                    .setCreatedAtUnixMs(System.currentTimeMillis())
                    .build());
            queues.put(name, q);
        }
        return q;
    }

    private static void deadLetterLocked(FakeQueue q, FakeMessage m, String code, String text) {
        m.state = "dead";
        m.lastErrorCode = code == null ? "" : code;
        m.lastErrorMessage = text == null ? "" : text;
        m.deadLetteredAtMs = System.currentTimeMillis();
        if (!q.dead.contains(m.id)) {
            q.dead.add(m.id);
        }
    }

    private void nackMessageLocked(FakeQueue q, FakeMessage m, boolean retryable, String code, String text) {
        removeFromAllSubs(m.id);
        if (retryable && m.attempt < m.maxAttempts) {
            m.state = "ready";
            m.availableAt = System.currentTimeMillis();
        } else {
            deadLetterLocked(q, m, code, text);
        }
    }

    private static final class FakeQueue {
        QueueInfo info;
        final Map<String, FakeMessage> messages = new LinkedHashMap<>();
        final List<String> order = new ArrayList<>();
        final List<String> dead = new ArrayList<>();

        FakeQueue(QueueInfo info) {
            this.info = info;
        }
    }

    private static final class FakeMessage {
        String id;
        String groupId = "";
        String contentType;
        byte[] payload;
        Map<String, String> headers = new HashMap<>();
        int maxAttempts;
        int attempt;
        int redriveCount;
        String state = "ready"; // ready, delayed, in_flight, dead, acked
        long availableAt;
        long leaseUntil;
        String token = "";
        String lastErrorCode = "";
        String lastErrorMessage = "";
        long createdAtMs = System.currentTimeMillis();
        long deadLetteredAtMs;
    }

    private static final class FakeSub {
        String queue;
        int prefetch;
        boolean closed;
        final Object outLock = new Object();
        StreamObserver<ConsumeResponse> observer;
        final Map<String, String> sent = new HashMap<>();
    }

    private static void send(FakeSub sub, ConsumeResponse response) {
        synchronized (sub.outLock) {
            if (!sub.closed) {
                try {
                    sub.observer.onNext(response);
                } catch (Throwable ignored) {
                    // ignore closed stream
                }
            }
        }
    }

    private final class Service extends QueueServiceGrpc.QueueServiceImplBase {

        @Override
        public void createQueue(CreateQueueRequest req, StreamObserver<CreateQueueResponse> observer) {
            if (consumeFailure("createQueue", observer)) return;
            synchronized (lock) {
                FakeQueue existing = queues.get(req.getName());
                if (existing != null) {
                    observer.onError(Status.ALREADY_EXISTS.withDescription("queue already exists").asRuntimeException());
                    return;
                }
                FakeQueue q = queueLocked(req.getName(), true);
                observer.onNext(CreateQueueResponse.newBuilder()
                        .setName(q.info.getName())
                        .setQueueId("id-" + q.info.getName())
                        .build());
                observer.onCompleted();
            }
        }

        @Override
        public void publish(PublishRequest req, StreamObserver<PublishResponse> observer) {
            publishRpcAttempts.incrementAndGet();
            publishMessageIds.add(req.getMessageId());
            if (consumeFailure("publish", observer)) return;
            synchronized (lock) {
                FakeQueue q = queueLocked(req.getQueue(), true);
                if (!q.info.getStatus().equals("active")) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("queue is paused").asRuntimeException());
                    return;
                }
                String id = req.getMessageId();
                FakeMessage old = q.messages.get(id);
                if (old != null) {
                    if (Arrays.equals(old.payload, req.getPayload().toByteArray())
                            && old.contentType.equals(req.getContentType())) {
                        observer.onNext(PublishResponse.newBuilder().setMessageId(id).setDuplicate(true).build());
                        observer.onCompleted();
                    } else {
                        observer.onError(Status.ALREADY_EXISTS.withDescription("message ID already used").asRuntimeException());
                    }
                    return;
                }
                long available = System.currentTimeMillis();
                if (req.getDelaySeconds() > 0) {
                    available += TimeUnit.SECONDS.toMillis(req.getDelaySeconds());
                }
                if (req.hasScheduledAt()) {
                    available = req.getScheduledAt().getSeconds() * 1000L + req.getScheduledAt().getNanos() / 1_000_000L;
                }
                FakeMessage m = new FakeMessage();
                m.id = id;
                m.groupId = req.getGroupId();
                m.contentType = req.getContentType();
                m.payload = req.getPayload().toByteArray();
                m.headers = new HashMap<>(req.getHeadersMap());
                m.maxAttempts = req.hasMaxAttempts() ? req.getMaxAttempts() : q.info.getMaxAttempts();
                m.availableAt = available;
                m.state = available > System.currentTimeMillis() ? "delayed" : "ready";
                m.createdAtMs = System.currentTimeMillis();
                q.messages.put(id, m);
                q.order.add(id);
                observer.onNext(PublishResponse.newBuilder().setMessageId(id).setDuplicate(false).build());
                observer.onCompleted();
            }
        }

        @Override
        public StreamObserver<ConsumeRequest> consume(StreamObserver<ConsumeResponse> responseObserver) {
            consumeStreamsOpened.incrementAndGet();
            return new StreamObserver<ConsumeRequest>() {
                private FakeSub sub;

                @Override
                public void onNext(ConsumeRequest req) {
                    synchronized (lock) {
                        if (sub == null) {
                            if (req.getCommandCase() != ConsumeRequest.CommandCase.SUBSCRIBE) {
                                responseObserver.onError(Status.INVALID_ARGUMENT
                                        .withDescription("first message must be subscribe").asRuntimeException());
                                return;
                            }
                            if (consumeFailure("consume", responseObserver)) {
                                sub = new FakeSub();
                                sub.closed = true;
                                return;
                            }
                            Subscribe s = req.getSubscribe();
                            if (queues.get(s.getQueue()) == null) {
                                responseObserver.onError(Status.NOT_FOUND
                                        .withDescription("queue not found").asRuntimeException());
                                return;
                            }
                            sub = new FakeSub();
                            sub.queue = s.getQueue();
                            sub.prefetch = s.getPrefetch() == 0 ? 1 : s.getPrefetch();
                            sub.observer = responseObserver;
                            subs.add(sub);
                            return;
                        }
                        if (sub.closed) {
                            return;
                        }
                        switch (req.getCommandCase()) {
                            case ACK -> {
                                Ack a = req.getAck();
                                boolean accepted = ackTokenLocked(sub, a.getDeliveryToken());
                                send(sub, ConsumeResponse.newBuilder()
                                        .setAckResult(AckResult.newBuilder()
                                                .setDeliveryToken(a.getDeliveryToken()).setAccepted(accepted))
                                        .build());
                            }
                            case NACK -> {
                                Nack n = req.getNack();
                                boolean accepted = nackTokenLocked(sub, n.getDeliveryToken(), n.getRetryable(), n.getErrorCode(), n.getErrorMessage());
                                send(sub, ConsumeResponse.newBuilder()
                                        .setNackResult(NackResult.newBuilder()
                                                .setDeliveryToken(n.getDeliveryToken()).setAccepted(accepted))
                                        .build());
                            }
                            case EXTEND_LEASE -> {
                                ExtendLease e = req.getExtendLease();
                                long[] r = extendTokenLocked(sub, e.getDeliveryToken());
                                send(sub, ConsumeResponse.newBuilder()
                                        .setExtendLeaseResult(ExtendLeaseResult.newBuilder()
                                                .setDeliveryToken(e.getDeliveryToken())
                                                .setAccepted(r[0] == 1)
                                                .setLeaseUntilUnixMs(r[1]))
                                        .build());
                            }
                            default -> { }
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    synchronized (lock) {
                        if (sub != null) {
                            closeSub(sub);
                        }
                    }
                }

                @Override
                public void onCompleted() {
                    synchronized (lock) {
                        if (sub != null) {
                            closeSub(sub);
                        }
                        try {
                            responseObserver.onCompleted();
                        } catch (Throwable ignored) {
                            // already closed
                        }
                    }
                }
            };
        }

        private boolean ackTokenLocked(FakeSub sub, String token) {
            for (FakeQueue q : queues.values()) {
                for (FakeMessage m : q.messages.values()) {
                    if (m.token.equals(token)) {
                        if (!q.info.getName().equals(sub.queue) || !m.state.equals("in_flight")
                                || m.leaseUntil <= System.currentTimeMillis()) {
                            return false;
                        }
                        m.state = "acked";
                        removeFromAllSubs(m.id);
                        return true;
                    }
                }
            }
            return false;
        }

        private boolean nackTokenLocked(FakeSub sub, String token, boolean retryable, String code, String text) {
            for (FakeQueue q : queues.values()) {
                for (FakeMessage m : q.messages.values()) {
                    if (m.token.equals(token)) {
                        if (!q.info.getName().equals(sub.queue) || !m.state.equals("in_flight")
                                || m.leaseUntil <= System.currentTimeMillis()) {
                            return false;
                        }
                        nackMessageLocked(q, m, retryable, code, text);
                        return true;
                    }
                }
            }
            return false;
        }

        private long[] extendTokenLocked(FakeSub sub, String token) {
            for (FakeQueue q : queues.values()) {
                for (FakeMessage m : q.messages.values()) {
                    if (m.token.equals(token)) {
                        if (!q.info.getName().equals(sub.queue) || !m.state.equals("in_flight")
                                || m.leaseUntil <= System.currentTimeMillis()) {
                            return new long[]{0, 0};
                        }
                        long base = Math.max(System.currentTimeMillis(), m.leaseUntil);
                        m.leaseUntil = base + TimeUnit.SECONDS.toMillis(q.info.getVisibilityTimeoutSeconds());
                        return new long[]{1, m.leaseUntil};
                    }
                }
            }
            return new long[]{0, 0};
        }

        @Override
        public void ackMessage(AckMessageRequest req, StreamObserver<AckMessageResponse> observer) {
            if (consumeFailure("ackMessage", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                FakeMessage m = q.messages.get(req.getMessageId());
                if (m == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("message not found").asRuntimeException());
                    return;
                }
                if (m.state.equals("dead")) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("message is dead-lettered").asRuntimeException());
                    return;
                }
                String state = m.state.equals("acked") ? "already_acked" : "acked";
                m.state = "acked";
                removeFromAllSubs(m.id);
                observer.onNext(AckMessageResponse.newBuilder().setState(state).build());
                observer.onCompleted();
            }
        }

        @Override
        public void nackMessage(NackMessageRequest req, StreamObserver<NackMessageResponse> observer) {
            if (consumeFailure("nackMessage", observer)) return;
            if (req.getErrorCode().length() > 200 || req.getErrorMessage().length() > 1000) {
                observer.onError(Status.INVALID_ARGUMENT
                        .withDescription("SDK failed to truncate nack fields to 200/1000 chars")
                        .asRuntimeException());
                return;
            }
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                FakeMessage m = q.messages.get(req.getMessageId());
                if (m == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("message not found").asRuntimeException());
                    return;
                }
                boolean accepted = m.state.equals("in_flight");
                if (accepted) {
                    nackMessageLocked(q, m, req.getRetryable(), req.getErrorCode(), req.getErrorMessage());
                }
                observer.onNext(NackMessageResponse.newBuilder().setAccepted(accepted).build());
                observer.onCompleted();
            }
        }

        @Override
        public void extendMessageLease(ExtendMessageLeaseRequest req, StreamObserver<ExtendMessageLeaseResponse> observer) {
            if (consumeFailure("extendMessageLease", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                FakeMessage m = q.messages.get(req.getMessageId());
                if (m == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("message not found").asRuntimeException());
                    return;
                }
                if (!m.state.equals("in_flight") || m.leaseUntil <= System.currentTimeMillis()) {
                    observer.onNext(ExtendMessageLeaseResponse.newBuilder().setAccepted(false).build());
                } else {
                    long base = Math.max(System.currentTimeMillis(), m.leaseUntil);
                    m.leaseUntil = base + TimeUnit.SECONDS.toMillis(q.info.getVisibilityTimeoutSeconds());
                    observer.onNext(ExtendMessageLeaseResponse.newBuilder()
                            .setAccepted(true).setLeaseUntilUnixMs(m.leaseUntil).build());
                }
                observer.onCompleted();
            }
        }

        @Override
        public void getQueue(GetQueueRequest req, StreamObserver<GetQueueResponse> observer) {
            if (consumeFailure("getQueue", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                GetQueueResponse.Builder b = GetQueueResponse.newBuilder().setQueue(q.info);
                long now = System.currentTimeMillis();
                for (FakeMessage m : q.messages.values()) {
                    if (m.state.equals("acked")) continue;
                    if (m.state.equals("dead")) { b.setDeadLettered(b.getDeadLettered() + 1); continue; }
                    if (m.state.equals("in_flight") && m.leaseUntil >= now) { b.setInFlight(b.getInFlight() + 1); continue; }
                    if (m.availableAt > now || m.state.equals("delayed")) { b.setDelayed(b.getDelayed() + 1); continue; }
                    b.setReady(b.getReady() + 1);
                }
                observer.onNext(b.build());
                observer.onCompleted();
            }
        }

        @Override
        public void listQueues(ListQueuesRequest req, StreamObserver<ListQueuesResponse> observer) {
            if (consumeFailure("listQueues", observer)) return;
            synchronized (lock) {
                List<String> names = new ArrayList<>();
                for (Map.Entry<String, FakeQueue> e : queues.entrySet()) {
                    if (!e.getValue().info.getStatus().equals("deleting")) {
                        names.add(e.getKey());
                    }
                }
                names.sort(Comparator.naturalOrder());
                int start = parseToken(req.getPageToken(), "queues-");
                int size = req.getPageSize() == 0 ? 50 : req.getPageSize();
                int end = Math.min(start + size, names.size());
                ListQueuesResponse.Builder b = ListQueuesResponse.newBuilder();
                for (int i = Math.min(start, names.size()); i < end; i++) {
                    b.addQueues(queues.get(names.get(i)).info);
                }
                if (end < names.size()) {
                    b.setNextPageToken("queues-" + end);
                }
                observer.onNext(b.build());
                observer.onCompleted();
            }
        }

        @Override
        public void updateQueue(UpdateQueueRequest req, StreamObserver<QueueInfo> observer) {
            if (consumeFailure("updateQueue", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                QueueInfo.Builder b = q.info.toBuilder();
                if (req.hasStatus()) b.setStatus(req.getStatus());
                if (req.hasMaxAttempts()) b.setMaxAttempts(req.getMaxAttempts());
                if (req.hasVisibilityTimeoutSeconds()) b.setVisibilityTimeoutSeconds(req.getVisibilityTimeoutSeconds());
                q.info = b.build();
                observer.onNext(q.info);
                observer.onCompleted();
            }
        }

        @Override
        public void deleteQueue(DeleteQueueRequest req, StreamObserver<DeleteQueueResponse> observer) {
            if (consumeFailure("deleteQueue", observer)) return;
            synchronized (lock) {
                if (queues.remove(req.getQueue()) == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                observer.onNext(DeleteQueueResponse.newBuilder().build());
                observer.onCompleted();
            }
        }

        @Override
        public void listDeadLetters(ListDeadLettersRequest req, StreamObserver<ListDeadLettersResponse> observer) {
            if (consumeFailure("listDeadLetters", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                int start = parseToken(req.getPageToken(), "dead-");
                int size = req.getPageSize() == 0 ? 50 : req.getPageSize();
                int end = Math.min(start + size, q.dead.size());
                ListDeadLettersResponse.Builder b = ListDeadLettersResponse.newBuilder();
                for (int i = Math.min(start, q.dead.size()); i < end; i++) {
                    b.addMessages(deadProto(q.messages.get(q.dead.get(i))));
                }
                if (end < q.dead.size()) {
                    b.setNextPageToken("dead-" + end);
                }
                observer.onNext(b.build());
                observer.onCompleted();
            }
        }

        @Override
        public void getDeadLetter(GetDeadLetterRequest req, StreamObserver<GetDeadLetterResponse> observer) {
            if (consumeFailure("getDeadLetter", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                FakeMessage m = q == null ? null : q.messages.get(req.getMessageId());
                if (m == null || !m.state.equals("dead")) {
                    observer.onError(Status.NOT_FOUND.withDescription("dead letter not found").asRuntimeException());
                    return;
                }
                observer.onNext(GetDeadLetterResponse.newBuilder()
                        .setMessage(deadProto(m))
                        .setPayload(com.google.protobuf.ByteString.copyFrom(m.payload))
                        .build());
                observer.onCompleted();
            }
        }

        @Override
        public void redriveDeadLetters(RedriveDeadLettersRequest req, StreamObserver<RedriveDeadLettersResponse> observer) {
            if (consumeFailure("redriveDeadLetters", observer)) return;
            synchronized (lock) {
                FakeQueue q = queues.get(req.getQueue());
                if (q == null) {
                    observer.onError(Status.NOT_FOUND.withDescription("queue not found").asRuntimeException());
                    return;
                }
                redriveBatchSizes.add(req.getMessageIdsCount());
                int count = 0;
                if (req.getAll()) {
                    int limit = redriveAllPageLimit;
                    List<String> batch = new ArrayList<>();
                    for (String id : q.dead) {
                        if (count >= limit) break;
                        batch.add(id);
                        count++;
                    }
                    for (String id : batch) redriveLocked(q.messages.get(id));
                    q.dead.removeAll(batch);
                    observer.onNext(RedriveDeadLettersResponse.newBuilder()
                            .setRedriven(count).setHasMore(!q.dead.isEmpty()).build());
                } else {
                    Set<String> wanted = new HashSet<>(req.getMessageIdsList());
                    List<String> remaining = new ArrayList<>();
                    for (String id : q.dead) {
                        if (!wanted.contains(id)) {
                            remaining.add(id);
                            continue;
                        }
                        if (count >= 100) {
                            remaining.add(id);
                            continue;
                        }
                        redriveLocked(q.messages.get(id));
                        count++;
                    }
                    q.dead.clear();
                    q.dead.addAll(remaining);
                    observer.onNext(RedriveDeadLettersResponse.newBuilder()
                            .setRedriven(count).setHasMore(!q.dead.isEmpty()).build());
                }
                observer.onCompleted();
            }
        }

        private void redriveLocked(FakeMessage m) {
            m.state = "ready";
            m.attempt = 0;
            m.redriveCount++;
            m.availableAt = System.currentTimeMillis();
            m.lastErrorCode = "";
            m.lastErrorMessage = "";
            removeFromAllSubs(m.id);
        }

        private DeadLetter deadProto(FakeMessage m) {
            return DeadLetter.newBuilder()
                    .setMessageId(m.id)
                    .setGroupId(m.groupId == null ? "" : m.groupId)
                    .setContentType(m.contentType)
                    .setPayloadSize(m.payload.length)
                    .putAllHeaders(m.headers)
                    .setAttemptCount(m.attempt)
                    .setRedriveCount(m.redriveCount)
                    .setLastErrorCode(m.lastErrorCode)
                    .setLastErrorMessage(m.lastErrorMessage)
                    .setDeadLetteredAtUnixMs(m.deadLetteredAtMs)
                    .setCreatedAtUnixMs(m.createdAtMs)
                    .build();
        }
    }

    private static int parseToken(String token, String prefix) {
        if (token == null || token.isEmpty() || !token.startsWith(prefix)) {
            return 0;
        }
        try {
            return Integer.parseInt(token.substring(prefix.length()));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static final class NoopObserver<T> implements StreamObserver<T> {
        @Override public void onNext(T value) {}
        @Override public void onError(Throwable t) {}
        @Override public void onCompleted() {}
    }
}
