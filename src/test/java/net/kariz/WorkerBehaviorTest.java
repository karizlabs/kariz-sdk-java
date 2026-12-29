package net.kariz;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.DeadLetter;
import net.kariz.queue.DeadLetterWithData;
import net.kariz.queue.LeaseResult;
import net.kariz.queue.ListOptions;
import net.kariz.queue.Message;
import net.kariz.queue.NackOptions;
import net.kariz.queue.Queue;
import net.kariz.queue.QueueInfo;
import net.kariz.queue.QueueStats;
import net.kariz.queue.QueueStatus;
import net.kariz.queue.RedriveOptions;
import net.kariz.queue.SendOptions;
import net.kariz.queue.SendResult;
import net.kariz.queue.UpdateQueueOptions;
import net.kariz.queue.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class WorkerBehaviorTest {
    private FakeQueueServer server;
    private Kariz kariz;

    public record OrderPayload(String to, int order) {}

    @BeforeEach
    void setUp() throws Exception {
        server = new FakeQueueServer();
        server.start();
        kariz = new Kariz(new KarizOptions().setApiKey("krz_test").setUrl(server.url()));
    }

    @AfterEach
    void tearDown() {
        try {
            kariz.close(Duration.ofSeconds(3));
        } finally {
            server.stop();
        }
    }

    private Queue makeQueue(String suffix) {
        Queue q = kariz.queue("test-" + suffix);
        q.create();
        return q;
    }

    private static void waitFor(Duration timeout, BooleanSupplier check) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (check.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        if (!check.getAsBoolean()) {
            fail("timed out waiting for condition after " + timeout);
        }
    }

    private static long settledCount(QueueStats info) {
        return info.ready() + info.inFlight() + info.delayed() + info.deadLettered();
    }

    private static final ConsumeOptions QUIET = new ConsumeOptions().setOnError(e -> {});

    @Test
    void sendDuplicateDeliveryAndTypedData() throws Exception {
        Queue q = makeQueue("delivery");

        SendResult sent = q.send(
                Map.of("to", "user@example.com"),
                new SendOptions()
                        .setMessageId("order-42")
                        .setGroupId("customer-7")
                        .setHeaders(Map.of("source", "test")));
        assertEquals("order-42", sent.messageId());
        assertFalse(sent.duplicate());

        SendResult again = q.send(Map.of("to", "user@example.com"), new SendOptions().setMessageId("order-42"));
        assertTrue(again.duplicate());

        KarizError conflict = assertThrows(
                KarizError.class, () -> q.send("different", new SendOptions().setMessageId("order-42")));
        assertEquals(KarizErrorCode.ALREADY_EXISTS, conflict.code());

        ConcurrentLinkedQueue<Message> seen = new ConcurrentLinkedQueue<>();
        try (Worker worker = q.consume(m -> {
            assertNotNull(m.body());
            assertNotNull(m.getBody());
            assertEquals(m.data(), m.getData());
            assertEquals(m.contentType(), m.getContentType());
            assertEquals(m.groupId(), m.getGroupId());
            assertEquals(m.attempt(), m.getAttempt());
            assertEquals(m.id(), m.getId());
            assertEquals(m.headers(), m.getHeaders());
            seen.add(m);
        })) {
            waitFor(Duration.ofSeconds(5), () -> !seen.isEmpty());
            Message message = seen.poll();
            assertNotNull(message);
            assertEquals(Map.of("to", "user@example.com"), message.data());
            assertEquals("order-42", message.id());
            assertEquals(1, message.attempt());
            assertEquals("test", message.headers().get("source"));
            assertEquals("customer-7", message.groupId());
            assertEquals("application/json", message.contentType());
            assertEquals(new String(message.body(), StandardCharsets.UTF_8), "{\"to\":\"user@example.com\"}");

            OrderPayload typed = message.data(OrderPayload.class);
            assertEquals("user@example.com", typed.to());
            assertThrows(NonRetryableError.class, () -> message.data(Integer.class));

            Map<String, String> asMap = message.data(new TypeReference<Map<String, String>>() {});
            assertEquals(Map.of("to", "user@example.com"), asMap);
        }

        waitFor(Duration.ofSeconds(5), () -> {
            try {
                return settledCount(q.info()) == 0;
            } catch (Exception e) {
                return false;
            }
        });
        assertEquals(0, settledCount(q.info()));

        // Async variant and generated UUID when messageId omitted
        SendResult asyncSent = q.sendAsync(Map.of("n", 1)).get(5, TimeUnit.SECONDS);
        assertNotNull(asyncSent.messageId());
        assertFalse(asyncSent.duplicate());
    }

    @Test
    void textBytesAndManagementLifecycle() {
        Queue q = makeQueue("manage");

        KarizError dupCreate = assertThrows(KarizError.class, q::create);
        assertEquals(KarizErrorCode.ALREADY_EXISTS, dupCreate.code());

        var updated = q.update(new UpdateQueueOptions().setMaxAttempts(7).setVisibilityTimeoutSeconds(120));
        assertEquals(7, updated.maxAttempts());
        assertEquals(120, updated.visibilityTimeoutSeconds());
        assertEquals(q.name(), updated.name());
        assertEquals(QueueStatus.ACTIVE, updated.status());
        assertNotNull(updated.createdAt());

        List<String> seen = new CopyOnWriteArrayList<>();
        Worker worker = q.consume(m -> {
            String value = m.data() instanceof byte[] b ? "bytes:" + b.length : String.valueOf(m.data());
            seen.add(m.contentType() + ":" + value);
        }, QUIET);

        q.send("plain text", new SendOptions().setMessageId("m-text"));
        q.send(new byte[]{1, 2, 3}, new SendOptions().setMessageId("m-bytes"));
        try {
            waitFor(Duration.ofSeconds(5), () -> seen.size() == 2);
        } catch (InterruptedException e) {
            fail(e);
        }
        assertTrue(seen.contains("text/plain; charset=utf-8:plain text"), () -> "seen=" + seen);
        assertTrue(seen.stream().anyMatch(s -> s.endsWith(":bytes:3")), () -> "seen=" + seen);
        worker.close(Duration.ofSeconds(2));

        q.pause();
        assertEquals(QueueStatus.PAUSED, q.info().status());
        KarizError pausedSend = assertThrows(KarizError.class, () -> q.send("blocked"));
        assertEquals(KarizErrorCode.FAILED_PRECONDITION, pausedSend.code());

        q.resume();
        assertEquals(QueueStatus.ACTIVE, q.info().status());

        List<QueueInfo> listed = kariz.queues(new ListOptions(2));
        assertTrue(listed.stream().anyMatch(info -> info.name().equals(q.name())));

        q.delete();
        KarizError gone = assertThrows(KarizError.class, q::info);
        assertEquals(KarizErrorCode.NOT_FOUND, gone.code());
    }

    @Test
    void retryNonRetryableDeadLettersAndRedrive() throws Exception {
        Queue q = makeQueue("dead");
        List<Integer> attempts = new CopyOnWriteArrayList<>();

        Worker worker = q.consume(m -> {
            attempts.add(m.attempt());
            if (m.attempt() == 1) {
                throw new IllegalStateException("try again");
            }
            throw new NonRetryableError("bad input");
        }, QUIET);

        q.send(Map.of("order", 1), new SendOptions().setMessageId("order-1"));
        q.send("plain text", new SendOptions().setMessageId("order-2").setMaxAttempts(1));

        waitFor(Duration.ofSeconds(10), () -> attempts.size() >= 3);
        worker.close(Duration.ofSeconds(2));

        List<DeadLetter> letters = q.deadLetters(new ListOptions(1)); // pageSize=1 forces 2 pages
        assertEquals(2, letters.size());
        assertEquals(Set.of("order-1", "order-2"),
                Set.copyOf(letters.stream().map(DeadLetter::messageId).toList()));

        DeadLetterWithData one = q.deadLetter("order-1");
        assertEquals("NonRetryableError", one.lastErrorCode());
        assertEquals("bad input", one.lastErrorMessage());
        assertEquals("order-1", one.messageId());
        assertEquals("order-1", one.deadLetter().messageId());
        assertEquals(Map.of("order", 1), one.data());
        assertEquals(Map.of("order", 1), one.data(new TypeReference<Map<String, Integer>>() {}));
        assertTrue(one.createdAt() != null && one.deadLetteredAt() != null);

        DeadLetterWithData two = q.deadLetter("order-2");
        assertEquals("plain text", two.data());
        assertEquals("plain text", new String(two.body(), StandardCharsets.UTF_8));

        assertEquals(1, q.redrive(RedriveOptions.ids("order-1")));
        assertEquals(1, q.redrive(RedriveOptions.all()));
        assertEquals(0, q.deadLetters().size());
    }

    @Test
    void manualAckSettleByIdAndStateMachine() throws Exception {
        Queue q = makeQueue("manual");
        List<Message> kept = new CopyOnWriteArrayList<>();

        Worker worker = q.consume(kept::add, new ConsumeOptions().setAutoAck(false).setOnError(e -> {}));
        q.send("a", new SendOptions().setMessageId("first"));
        waitFor(Duration.ofSeconds(5), () -> !kept.isEmpty());
        Message msg = kept.get(0);

        LeaseResult lease = q.extendLease("first");
        assertTrue(lease.accepted());
        assertTrue(lease.leaseUntil().isAfter(java.time.Instant.now().minusSeconds(1)));

        msg.extendLease();
        msg.ack();
        msg.ack(); // no-op
        msg.ackAsync().get(2, TimeUnit.SECONDS); // async double ack is also a no-op

        KarizError nackAfterAck = assertThrows(KarizError.class, msg::nack);
        assertEquals(KarizErrorCode.FAILED_PRECONDITION, nackAfterAck.code());
        assertEquals("the message was already acked", nackAfterAck.getMessage());

        KarizError extendAfterAck = assertThrows(KarizError.class, msg::extendLease);
        assertEquals("the message was already acked", extendAfterAck.getMessage());

        QueueStats info = q.info();
        assertEquals(0, info.inFlight());
        assertEquals(0, info.ready());
        worker.close(Duration.ofSeconds(2));

        // Settle by ID from outside the worker: ack twice, nack returns false
        q.send("b", new SendOptions().setMessageId("m-ack-out"));
        List<Message> held = new CopyOnWriteArrayList<>();
        Worker worker2 = q.consume(held::add, new ConsumeOptions().setAutoAck(false).setPrefetch(2).setOnError(e -> {}));
        waitFor(Duration.ofSeconds(5), () -> !held.isEmpty());
        assertEquals("acked", q.ack("m-ack-out"));
        assertEquals("already_acked", q.ack("m-ack-out"));
        assertFalse(q.nack("m-ack-out"));

        q.send("c", new SendOptions().setMessageId("m-nack"));
        waitFor(Duration.ofSeconds(5), () -> held.size() >= 2 || q.info().inFlight() >= 1);
        assertTrue(q.nack("m-nack", new NackOptions()
                .setRetryable(false).setErrorCode("manual").setErrorMessage("stopped by hand")));
        assertEquals("manual", q.deadLetter("m-nack").lastErrorCode());
        worker2.close(Duration.ofSeconds(2));
    }

    @Test
    void failedSettlementResetsToOpenAndRetriesTransientCodes() throws Exception {
        Queue q = makeQueue("settle-reset");
        List<Message> kept = new CopyOnWriteArrayList<>();
        try (Worker worker = q.consume(kept::add, new ConsumeOptions().setAutoAck(false).setOnError(e -> {})) ) {
            q.send("a", new SendOptions().setMessageId("s-1"));
            waitFor(Duration.ofSeconds(5), () -> !kept.isEmpty());
            Message m = kept.get(0);

            // Non-retryable code fails fast and resets state back to open
            server.failNext("ackMessage", Status.FAILED_PRECONDITION.withDescription("transient glitch"), 1);
            KarizError failed = assertThrows(KarizError.class, m::ack);
            assertEquals(KarizErrorCode.FAILED_PRECONDITION, failed.code());

            // Now ack succeeds (state was reset to open)
            m.ack();
            assertEquals("already_acked", q.ack("s-1"));

            // Transient UNAVAILABLE is retried on settlements
            q.send("b", new SendOptions().setMessageId("s-2"));
            int before = kept.size();
            waitFor(Duration.ofSeconds(5), () -> kept.size() > before);
            Message m2 = kept.get(1);
            server.failNext("ackMessage", Status.UNAVAILABLE.withDescription("blip"), 2);
            m2.ack(); // 3 attempts total, succeeds
            assertEquals("already_acked", q.ack("s-2"));

            // extendLease by ID returns accepted=false for a non-in-flight message
            q.send("c", new SendOptions().setMessageId("s-3"));
            assertEquals("acked", q.ack("s-3"));
            assertFalse(q.extendLease("s-3").accepted());
        }
    }

    @Test
    void messageExtendLeaseRejectedReportsSpecificError() throws Exception {
        Queue q = makeQueue("lease-rejected");
        List<Message> kept = new CopyOnWriteArrayList<>();
        try (Worker worker = q.consume(kept::add, new ConsumeOptions().setAutoAck(false).setOnError(e -> {}))) {
            q.send("a", new SendOptions().setMessageId("exp-1"));
            waitFor(Duration.ofSeconds(5), () -> !kept.isEmpty());
            Message m = kept.get(0);
            // Settle externally by nacking with no retry -> dead letter
            assertTrue(q.nack("exp-1", new NackOptions().setRetryable(false)));
            KarizError e = assertThrows(KarizError.class, m::extendLease);
            assertEquals(KarizErrorCode.FAILED_PRECONDITION, e.code());
            assertEquals("the message is not in flight or its lease has expired", e.getMessage());

            // nack on a message that is not in flight reports "the message is not in flight"
            KarizError nackErr = assertThrows(KarizError.class, m::nack);
            assertEquals(KarizErrorCode.FAILED_PRECONDITION, nackErr.code());
            assertEquals("the message is not in flight", nackErr.getMessage());
        }
    }

    @Test
    void autoExtendKeepsLongHandlerLeaseAlive() throws Exception {
        Queue q = makeQueue("lease");
        q.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(2));
        q.send("slow", new SendOptions().setMessageId("slow"));

        AtomicInteger calls = new AtomicInteger();
        List<String> errors = new CopyOnWriteArrayList<>();
        try (Worker worker = q.consume(m -> {
            calls.incrementAndGet();
            Thread.sleep(4500);
        }, new ConsumeOptions()
                .setAutoExtendLease(true)
                .setLeaseDurationSeconds(2)
                .setOnError(e -> errors.add(e.getMessage())))) {
            waitFor(Duration.ofSeconds(8), () -> {
                QueueStats info = q.info();
                return settledCount(info) == 0 && info.deadLettered() == 0;
            });
            Thread.sleep(500); // ensure no extra delivery arrives afterwards
            assertEquals(1, calls.get());
            assertTrue(errors.isEmpty(), () -> "unexpected keeper errors: " + errors);
        }
    }

    @Test
    void leaseIsNotRenewedByDefault() throws Exception {
        Queue q = makeQueue("no-renew");
        q.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(2));
        q.send("slow", new SendOptions().setMessageId("slow"));

        List<Integer> attempts = new CopyOnWriteArrayList<>();
        try (Worker worker = q.consume(m -> {
            attempts.add(m.attempt());
            if (m.attempt() == 2) {
                m.ack();
            }
        }, new ConsumeOptions().setAutoAck(false).setLeaseDurationSeconds(2).setOnError(e -> {}))) {
            waitFor(Duration.ofSeconds(8), () -> attempts.size() >= 2);
            assertEquals(List.of(1, 2), attempts.subList(0, 2));
        }
    }

    @Test
    void closeWaitsForHandlersAndKarizCloseStopsWorkers() throws Exception {
        Queue q = makeQueue("shutdown");
        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicBoolean started = new AtomicBoolean(false);

        Worker worker = q.consume(m -> {
            started.set(true);
            try {
                Thread.sleep(300);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            finished.set(true);
        }, QUIET);

        q.send("job");
        waitFor(Duration.ofSeconds(5), started::get);
        worker.close(Duration.ofSeconds(2));
        assertTrue(finished.get(), "close() must wait for running handlers");
        assertTrue(worker.closed().isDone(), "worker.closed() must complete after close()");
        assertEquals(0, settledCount(q.info()));

        AtomicInteger seen = new AtomicInteger();
        Worker other = q.consume(m -> seen.incrementAndGet(), QUIET);
        q.send("job2");
        waitFor(Duration.ofSeconds(5), () -> seen.get() == 1);

        kariz.close();
        kariz.close(); // idempotent
        assertTrue(other.closed().isDone() || other.isClosing());
        assertTrue(kariz.isClosed());

        KarizError afterClose = assertThrows(KarizError.class, () -> q.send("after"));
        assertEquals(KarizErrorCode.CLOSED, afterClose.code());
        assertThrows(KarizError.class, () -> kariz.queue("anything"));
    }

    @Test
    void reconnectsAfterStreamDrop() throws Exception {
        Queue q = makeQueue("reconnect");
        List<String> seen = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        AtomicBoolean dropped = new AtomicBoolean(false);

        try (Worker worker = q.consume(m -> {
            seen.add(m.id());
            if (dropped.compareAndSet(false, true)) {
                // Drop the TCP/gRPC stream from the server side while handler is running
                server.dropStreams();
            }
        }, new ConsumeOptions().setOnError(errors::add))) {
            q.send("first", new SendOptions().setMessageId("first"));
            waitFor(Duration.ofSeconds(5), () -> seen.size() == 1);
            waitFor(Duration.ofSeconds(5), () -> server.consumeStreamsOpened.get() >= 2);
            q.send("second", new SendOptions().setMessageId("second"));
            waitFor(Duration.ofSeconds(10), () -> seen.contains("second"));
        }

        assertEquals(Set.of("first", "second"), Set.copyOf(seen));
        QueueStats info = q.info();
        assertEquals(0, info.inFlight());
        assertEquals(0, info.ready());
        // First session lived < 10s so non-routine drop is reported via onError
        assertFalse(errors.isEmpty());
    }

    @Test
    void handlerExceptionAndInvalidPayloadGoToDeadLetters() throws Exception {
        Queue q = makeQueue("panic");
        AtomicBoolean calledForBadJson = new AtomicBoolean(false);

        try (Worker worker = q.consume(m -> {
            if (m.id().equals("throwing")) {
                throw new IllegalArgumentException("boom");
            }
            if (m.id().equals("typed-mismatch")) {
                m.data(OrderPayload.class); // wrong shape -> NonRetryableError
                return;
            }
            calledForBadJson.set(true);
        }, QUIET)) {
            q.send("x", new SendOptions().setMessageId("throwing").setMaxAttempts(1));
            server.publishRaw(q.name(), "bad-json", "application/json", "not-json".getBytes(StandardCharsets.UTF_8));
            q.send("this is plain text, not JSON", new SendOptions().setMessageId("typed-mismatch").setMaxAttempts(1));

            waitFor(Duration.ofSeconds(6), () -> q.deadLetters().size() == 3);

            DeadLetter t = q.deadLetters().stream().filter(d -> d.messageId().equals("throwing")).findFirst().orElseThrow();
            assertEquals("IllegalArgumentException", t.lastErrorCode());
            assertEquals("boom", t.lastErrorMessage());

            DeadLetterWithData bad = q.deadLetter("bad-json");
            assertEquals("NonRetryableError", bad.lastErrorCode());
            assertTrue(bad.lastErrorMessage().contains("payload is not valid for its content type"));

            DeadLetterWithData typed = q.deadLetter("typed-mismatch");
            assertEquals("NonRetryableError", typed.lastErrorCode());

            assertFalse(calledForBadJson.get(), "handler must not run for invalid JSON payload");
        }
    }

    @Test
    void nackFieldsAreTruncatedTo200And1000() throws Exception {
        Queue q = makeQueue("truncate");
        try (Worker ignored = q.consume(m -> {
            throw new RuntimeException("m".repeat(3000));
        }, QUIET)) {
            q.send("x", new SendOptions().setMessageId("long-msg").setMaxAttempts(1));
            waitFor(Duration.ofSeconds(5), () -> {
                try {
                    return !q.deadLetters().isEmpty();
                } catch (Exception e) {
                    return false;
                }
            });
        }
        DeadLetterWithData dead = q.deadLetter("long-msg");
        assertEquals(1000, dead.lastErrorMessage().length());
        assertEquals("RuntimeException", dead.lastErrorCode());

        // Explicit nack via Queue.nack and Message.nack with >200 char code
        List<Message> kept = new CopyOnWriteArrayList<>();
        try (Worker worker = q.consume(kept::add, new ConsumeOptions().setAutoAck(false).setOnError(e -> {}))) {
            q.send("x", new SendOptions().setMessageId("long-code-1").setMaxAttempts(1));
            waitFor(Duration.ofSeconds(5), () -> !kept.isEmpty());
            kept.get(0).nack(new NackOptions()
                    .setRetryable(false)
                    .setErrorCode("e".repeat(400))
                    .setErrorMessage("m".repeat(2500)));
            assertEquals(200, q.deadLetter("long-code-1").lastErrorCode().length());
            assertEquals(1000, q.deadLetter("long-code-1").lastErrorMessage().length());

            q.send("x", new SendOptions().setMessageId("long-code-2").setMaxAttempts(1));
            int expected = 2;
            waitFor(Duration.ofSeconds(5), () -> kept.size() >= expected);
            assertTrue(q.nack("long-code-2", new NackOptions()
                    .setRetryable(false)
                    .setErrorCode("c".repeat(300))
                    .setErrorMessage("x".repeat(1500))));
            assertEquals(200, q.deadLetter("long-code-2").lastErrorCode().length());
            assertEquals(1000, q.deadLetter("long-code-2").lastErrorMessage().length());
        }
    }

    @Test
    void autoAckOffFailureReportsAndLeavesMessageOpen() throws Exception {
        Queue q = makeQueue("manual-fail");
        q.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(2));
        List<Integer> attempts = new CopyOnWriteArrayList<>();
        List<String> errors = new CopyOnWriteArrayList<>();

        try (Worker worker = q.consume(m -> {
            attempts.add(m.attempt());
            if (m.attempt() == 1) {
                throw new RuntimeException("boom");
            }
            m.ack();
        }, new ConsumeOptions()
                .setAutoAck(false)
                .setLeaseDurationSeconds(2)
                .setPrefetch(2)
                .setOnError(e -> errors.add(String.valueOf(e.getMessage()))))) {
            q.send("a");
            waitFor(Duration.ofSeconds(5), () -> !attempts.isEmpty());
            assertEquals(1, q.info().inFlight());
            assertTrue(errors.stream().anyMatch(t -> t.contains("autoAck is off, so the message stays open")),
                    () -> "errors=" + errors);

            waitFor(Duration.ofSeconds(8), () -> attempts.size() >= 2);
            assertEquals(List.of(1, 2), attempts.subList(0, 2));
        }
    }

    @Test
    void manualAckInsideAutoAckHandlerIsRespected() throws Exception {
        Queue q = makeQueue("manual-in-auto");
        List<String> errors = new CopyOnWriteArrayList<>();
        AtomicInteger calls = new AtomicInteger();

        try (Worker worker = q.consume(m -> {
            calls.incrementAndGet();
            if (m.data().equals("reject")) {
                m.nack(new NackOptions().setRetryable(false).setErrorCode("mine"));
            } else {
                m.ack();
                throw new RuntimeException("late failure");
            }
        }, new ConsumeOptions().setOnError(e -> errors.add(String.valueOf(e.getMessage()))))) {
            q.send("reject", new SendOptions().setMessageId("r"));
            q.send("accept", new SendOptions().setMessageId("a"));
            waitFor(Duration.ofSeconds(5), () -> calls.get() == 2);
            Thread.sleep(500);

            assertEquals("mine", q.deadLetter("r").lastErrorCode());
            QueueStats info = q.info();
            assertEquals(1, info.deadLettered());
            assertEquals(0, info.ready() + info.inFlight());
            assertEquals(2, calls.get());
            assertTrue(errors.contains("late failure"), () -> "errors=" + errors);
        }
    }

    @Test
    void redriveChunksAllHasMoreAndQueuePagination() throws Exception {
        List<String> created = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Queue q = makeQueue("page-" + i);
            created.add(q.name());
        }
        List<QueueInfo> queues = kariz.queues(new ListOptions(2));
        assertTrue(queues.containsAll(created.stream().map(n -> queues.stream()
                .filter(q -> q.name().equals(n)).findFirst().orElse(null)).toList()));
        assertEquals(5, queues.size());

        Queue q = makeQueue("chunks");
        for (int i = 0; i < 105; i++) {
            q.send(i, new SendOptions().setMessageId(String.format("m-%03d", i)).setMaxAttempts(1));
        }
        try (Worker worker = q.consume(m -> {
            throw new NonRetryableError("dead");
        }, new ConsumeOptions().setPrefetch(20).setOnError(e -> {}))) {
            waitFor(Duration.ofSeconds(15), () -> q.deadLetters().size() == 105);
        }

        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 105; i++) {
            ids.add(String.format("m-%03d", i));
        }
        assertEquals(105, q.redrive(RedriveOptions.ids(ids)));
        assertEquals(List.of(100, 5), new ArrayList<>(server.redriveBatchSizes));
        assertEquals(0, q.deadLetters().size());

        // Re-dead-letter them and test redrive(all) looping over hasMore pages
        try (Worker worker = q.consume(m -> {
            throw new NonRetryableError("dead again");
        }, new ConsumeOptions().setPrefetch(20).setOnError(e -> {}))) {
            waitFor(Duration.ofSeconds(15), () -> q.deadLetters().size() == 105);
        }
        server.redriveAllPageLimit = 30;
        server.redriveBatchSizes.clear();
        assertEquals(105, q.redrive(RedriveOptions.all()));
        assertEquals(List.of(0, 0, 0, 0), new ArrayList<>(server.redriveBatchSizes)); // 30+30+30+15 across 4 calls
        assertEquals(0, q.deadLetters().size());
    }

    @Test
    void unaryPublishRetriesPermissionDeniedAndUnavailable() throws Exception {
        Queue q = kariz.queue("retry-publish");

        server.failNext("publish", Status.PERMISSION_DENIED.withDescription("key not synced yet"), 2);
        SendResult sent = q.send("a", new SendOptions().setMessageId("p-retry"));
        assertEquals("p-retry", sent.messageId());
        assertEquals(3, server.publishRpcAttempts.get());

        // Exhausts 4 attempts on repeated UNAVAILABLE
        server.failNext("publish", Status.UNAVAILABLE.withDescription("down"), 10);
        int before = server.publishRpcAttempts.get();
        KarizError err = assertThrows(KarizError.class, () -> q.send("b"));
        assertEquals(KarizErrorCode.UNAVAILABLE, err.code());
        assertEquals(4, server.publishRpcAttempts.get() - before);

        // Non-retryable server code is not retried
        server.clearFailures();
        server.failNext("publish", Status.INVALID_ARGUMENT.withDescription("bad"), 5);
        before = server.publishRpcAttempts.get();
        assertThrows(KarizError.class, () -> q.send("c"));
        assertEquals(1, server.publishRpcAttempts.get() - before);
    }

    @Test
    void invalidArgumentOnStreamStopsWorkerAndReportsError() throws Exception {
        Queue q = makeQueue("bad-stream");
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        Worker worker = q.consume(m -> {}, new ConsumeOptions().setOnError(errors::add));
        server.failNext("consume", Status.INVALID_ARGUMENT.withDescription("bad subscription"), 1);
        worker.closed().get(5, TimeUnit.SECONDS);
        assertTrue(worker.isClosing());
        assertFalse(errors.isEmpty());
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, ((KarizError) errors.get(0)).code());
        worker.close(Duration.ofSeconds(1));
    }

    @Test
    void groupIdDeliversSameGroupOneAtATimeInOrder() throws Exception {
        Queue q = makeQueue("groups");
        List<String> order = new CopyOnWriteArrayList<>();
        AtomicInteger activeInGroup = new AtomicInteger();
        AtomicInteger maxConcurrentInGroup = new AtomicInteger();

        try (Worker worker = q.consume(m -> {
            if (m.groupId().equals("g1")) {
                int now = activeInGroup.incrementAndGet();
                maxConcurrentInGroup.accumulateAndGet(now, Math::max);
                try {
                    Thread.sleep(40);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    activeInGroup.decrementAndGet();
                }
            }
            order.add(m.id());
        }, new ConsumeOptions().setPrefetch(5).setOnError(e -> {}))) {
            for (int i = 0; i < 6; i++) {
                q.send("x", new SendOptions().setMessageId("g1-" + i).setGroupId("g1"));
            }
            for (int i = 0; i < 4; i++) {
                q.send("y", new SendOptions().setMessageId("other-" + i));
            }
            waitFor(Duration.ofSeconds(10), () -> order.size() == 10);
        }

        assertEquals(1, maxConcurrentInGroup.get(), "messages of one group must never run concurrently");
        List<String> groupOrder = order.stream().filter(id -> id.startsWith("g1-")).toList();
        assertEquals(List.of("g1-0", "g1-1", "g1-2", "g1-3", "g1-4", "g1-5"), groupOrder);
    }
}
