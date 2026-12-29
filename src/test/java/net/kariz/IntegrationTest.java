package net.kariz;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * End-to-end tests against a running KARIZ Queue server. Skipped automatically unless both
 * KARIZ_TEST_URL (e.g. localhost:3002) and KARIZ_TEST_KEY are set in the environment.
 */
@EnabledIfEnvironmentVariable(named = "KARIZ_TEST_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "KARIZ_TEST_KEY", matches = ".+")
@Timeout(60)
class IntegrationTest {
    private static Kariz kariz;
    private static String url;

    private static final ConsumeOptions QUIET = new ConsumeOptions().setOnError(e -> {});

    @BeforeAll
    static void startClient() {
        url = System.getenv("KARIZ_TEST_URL");
        kariz = new Kariz(new KarizOptions().setApiKey(System.getenv("KARIZ_TEST_KEY")).setUrl(url));
    }

    @AfterAll
    static void stopClient() {
        if (kariz != null) {
            kariz.close(Duration.ofSeconds(2));
        }
    }

    private static String name() {
        return "sdk-j-" + java.util.UUID.randomUUID().toString().substring(0, 8);
    }

    private static void waitFor(Duration timeout, BooleanSupplier check) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (check.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        if (!check.getAsBoolean()) {
            fail("timed out after " + timeout);
        }
    }

    private static long settled(Queue q) {
        QueueStats info = q.info();
        return info.ready() + info.inFlight() + info.delayed() + info.deadLettered();
    }

    private static ConsumeOptions quietOptions() {
        return new ConsumeOptions().setOnError(e -> {});
    }

    @Test
    void sendsJsonDeliversAndAcknowledges() throws Exception {
        Queue queue = kariz.queue(name());
        ConcurrentLinkedQueue<Message> seen = new ConcurrentLinkedQueue<>();
        try (Worker worker = queue.consume(m -> seen.add(m), quietOptions())) {
            SendResult sent = queue.send(Map.of("to", "user@example.com"), new SendOptions().setHeaders(Map.of("source", "test")));
            assertFalse(sent.duplicate());
            waitFor(Duration.ofSeconds(15), () -> !seen.isEmpty());
            Message message = seen.peek();
            assertEquals(Map.of("to", "user@example.com"), message.data());
            assertEquals(sent.messageId(), message.id());
            assertEquals(1, message.attempt());
            assertEquals("test", message.headers().get("source"));
        }
        assertEquals(0, settled(queue));
    }

    @Test
    void sameMessageIdIsDuplicateAndDifferentContentConflicts() {
        Queue queue = kariz.queue(name());
        SendResult first = queue.send("a", new SendOptions().setMessageId("order-42"));
        SendResult again = queue.send("a", new SendOptions().setMessageId("order-42"));
        assertFalse(first.duplicate());
        assertEquals(new SendResult("order-42", true), again);

        KarizError e = assertThrows(KarizError.class,
                () -> queue.send("different", new SendOptions().setMessageId("order-42")));
        assertEquals(KarizErrorCode.ALREADY_EXISTS, e.code());
    }

    @Test
    void retriesWhenHandlerThrows() throws Exception {
        Queue queue = kariz.queue(name());
        queue.create();
        List<Integer> attempts = new CopyOnWriteArrayList<>();
        try (Worker worker = queue.consume(m -> {
            attempts.add(m.attempt());
            if (m.attempt() == 1) {
                throw new RuntimeException("boom");
            }
        }, quietOptions())) {
            queue.send(Map.of("n", 1));
            waitFor(Duration.ofSeconds(30), () -> attempts.size() >= 2);
            assertEquals(List.of(1, 2), attempts.subList(0, 2));
        }
        assertEquals(0, settled(queue));
    }

    @Test
    void nonRetryableErrorGoesStraightToDeadLetters() throws Exception {
        Queue queue = kariz.queue(name());
        AtomicInteger calls = new AtomicInteger();
        try (Worker worker = queue.consume(m -> {
            calls.incrementAndGet();
            throw new NonRetryableError("bad input");
        }, quietOptions())) {
            String id = queue.send(Map.of("n", 1)).messageId();
            waitFor(Duration.ofSeconds(15), () -> calls.get() > 0);
            DeadLetterWithData dead = null;
            for (int i = 0; i < 100 && dead == null; i++) {
                try {
                    dead = queue.deadLetter(id);
                } catch (KarizError e) {
                    assertEquals(KarizErrorCode.NOT_FOUND, e.code());
                    Thread.sleep(100);
                }
            }
            assertNotNull(dead);
            assertEquals("NonRetryableError", dead.lastErrorCode());
            assertEquals("bad input", dead.lastErrorMessage());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void keepsLeaseForSlowHandlerWhenAutoExtendEnabled() throws Exception {
        Queue queue = kariz.queue(name());
        queue.create();
        queue.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(3));
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean done = new AtomicBoolean(false);
        try (Worker worker = queue.consume(m -> {
            calls.incrementAndGet();
            try {
                Thread.sleep(9000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            done.set(true);
        }, quietOptions()
                .setLeaseDurationSeconds(3)
                .setAutoExtendLease(true))) {
            queue.send(Map.of("slow", true));
            waitFor(Duration.ofSeconds(20), done::get);
            Thread.sleep(4000);
            assertEquals(1, calls.get());
        }
        assertEquals(0, settled(queue));
    }

    @Test
    void closeWaitsForRunningHandlers() throws Exception {
        Queue queue = kariz.queue(name());
        AtomicBoolean finished = new AtomicBoolean(false);
        AtomicBoolean started = new AtomicBoolean(false);
        Worker worker = queue.consume(m -> {
            started.set(true);
            try {
                Thread.sleep(1000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            finished.set(true);
        }, quietOptions());
        queue.send(Map.of("n", 1));
        waitFor(Duration.ofSeconds(15), started::get);
        worker.close();
        assertTrue(finished.get());
        QueueStats info = queue.info();
        assertEquals(0, info.ready() + info.inFlight());
    }

    @Test
    void wrongApiKeyFailsWithPermissionDenied() {
        try (Kariz wrong = new Kariz(new KarizOptions().setApiKey("krz_test_wrong").setUrl(url))) {
            KarizError e = assertThrows(KarizError.class, () -> wrong.queue(name()).send("x"));
            assertEquals(KarizErrorCode.PERMISSION_DENIED, e.code());
        }
    }

    @Test
    void managementCreateInspectUpdatePauseResume() {
        Queue queue = kariz.queue(name());
        queue.create();
        KarizError exists = assertThrows(KarizError.class, queue::create);
        assertEquals(KarizErrorCode.ALREADY_EXISTS, exists.code());

        QueueStats info = queue.info();
        assertEquals(queue.name(), info.name());
        assertEquals(QueueStatus.ACTIVE, info.status());
        assertEquals(0, info.ready());
        assertEquals(0, info.inFlight());
        assertTrue(info.createdAt().isAfter(Instant.now().minusSeconds(60)));

        QueueInfo updated = queue.update(new UpdateQueueOptions().setMaxAttempts(5).setVisibilityTimeoutSeconds(120));
        assertEquals(5, updated.maxAttempts());
        assertEquals(120, updated.visibilityTimeoutSeconds());

        queue.pause();
        assertEquals(QueueStatus.PAUSED, queue.info().status());
        KarizError paused = assertThrows(KarizError.class, () -> queue.send("x"));
        assertEquals(KarizErrorCode.FAILED_PRECONDITION, paused.code());
        queue.resume();
        assertEquals(QueueStatus.ACTIVE, queue.info().status());
        queue.send("x");
        assertEquals(1, queue.info().ready());

        assertEquals(KarizErrorCode.INVALID_ARGUMENT,
                assertThrows(KarizError.class, () -> queue.update(new UpdateQueueOptions())).code());
        assertEquals(KarizErrorCode.INVALID_ARGUMENT,
                assertThrows(KarizError.class, () -> queue.update(new UpdateQueueOptions().setMaxAttempts(99))).code());
    }

    @Test
    void listsQueuesAcrossPages() {
        String prefix = name();
        for (String suffix : List.of("a", "b", "c")) {
            kariz.queue(prefix + "-" + suffix).create();
        }
        List<String> found = kariz.queuesAsync(new ListOptions(2))
                .join()
                .stream()
                .map(QueueInfo::name)
                .filter(n -> n.startsWith(prefix))
                .sorted()
                .toList();
        assertEquals(List.of(prefix + "-a", prefix + "-b", prefix + "-c"), found);
    }

    @Test
    void listsReadsAndRedrivesDeadLetters() throws Exception {
        Queue queue = kariz.queue(name());
        AtomicBoolean failing = new AtomicBoolean(true);
        List<String> handled = new CopyOnWriteArrayList<>();
        try (Worker worker = queue.consume(m -> {
            handled.add(m.id());
            if (failing.get()) {
                throw new NonRetryableError("cannot handle this");
            }
        }, quietOptions())) {
            queue.send(Map.of("order", 1), new SendOptions().setMessageId("order-1"));
            queue.send("plain text", new SendOptions().setMessageId("order-2"));
            waitFor(Duration.ofSeconds(15), () -> handled.size() >= 2);
            waitFor(Duration.ofSeconds(10), () -> {
                try {
                    return queue.deadLetters().size() == 2;
                } catch (Exception e) {
                    return false;
                }
            });

            List<String> ids = queue.deadLetters(new ListOptions(1)).stream().map(DeadLetter::messageId).sorted().toList();
            assertEquals(List.of("order-1", "order-2"), ids);

            DeadLetterWithData one = queue.deadLetter("order-1");
            assertEquals(Map.of("order", 1), one.data());
            assertEquals("NonRetryableError", one.lastErrorCode());
            assertEquals("cannot handle this", one.lastErrorMessage());
            assertEquals(1, one.attemptCount());
            assertEquals("plain text", queue.deadLetter("order-2").data());

            KarizError missing = assertThrows(KarizError.class, () -> queue.deadLetter("missing"));
            assertEquals(KarizErrorCode.NOT_FOUND, missing.code());

            failing.set(false);
            assertEquals(1, queue.redrive(RedriveOptions.ids("order-1")));
            assertEquals(1, queue.redrive(RedriveOptions.all()));
            waitFor(Duration.ofSeconds(15), () -> handled.size() >= 4);
            waitFor(Duration.ofSeconds(10), () -> settled(queue) == 0);
        }
    }

    private static final class Gate {
        volatile boolean open;
        synchronized void await() throws InterruptedException {
            while (!open) wait();
        }
        synchronized void release() {
            open = true;
            notifyAll();
        }
    }

    @Test
    void settlesMessagesByIdAndMessageReference() throws Exception {
        Queue queue = kariz.queue(name());
        queue.create();
        Gate g1 = new Gate();
        Gate g2 = new Gate();
        AtomicInteger started = new AtomicInteger();
        try (Worker worker = queue.consume(m -> {
            int idx = started.getAndIncrement();
            try {
                (idx == 0 ? g1 : g2).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, quietOptions())) {
            queue.send("a", new SendOptions().setMessageId("m-ack"));
            waitFor(Duration.ofSeconds(15), () -> started.get() == 1);

            LeaseResult lease = queue.extendLease("m-ack");
            assertTrue(lease.accepted());
            assertTrue(lease.leaseUntil().isAfter(Instant.now()));
            assertEquals("acked", queue.ack("m-ack"));
            assertEquals("already_acked", queue.ack("m-ack"));
            assertFalse(queue.nack("m-ack"));
            g1.release();

            queue.send("b", new SendOptions().setMessageId("m-nack"));
            waitFor(Duration.ofSeconds(15), () -> started.get() == 2);
            assertTrue(queue.nack("m-nack", new NackOptions()
                    .setRetryable(false).setErrorCode("manual").setErrorMessage("stopped by hand")));
            assertEquals("manual", queue.deadLetter("m-nack").lastErrorCode());
            g2.release();

            KarizError missing = assertThrows(KarizError.class, () -> queue.ack("missing"));
            assertEquals(KarizErrorCode.NOT_FOUND, missing.code());
        }

        // message.ack() kept outside handler + idempotent double ack
        Queue q2 = kariz.queue(name());
        List<Message> kept = new CopyOnWriteArrayList<>();
        try (Worker worker = q2.consume(kept::add, quietOptions().setAutoAck(false))) {
            q2.send("a");
            waitFor(Duration.ofSeconds(15), () -> !kept.isEmpty());
            Message m = kept.get(0);
            m.extendLease();
            m.ack();
            m.ack();
            KarizError e = assertThrows(KarizError.class, m::nack);
            assertEquals(KarizErrorCode.FAILED_PRECONDITION, e.code());
        }
        assertEquals(0, settled(q2));
    }

    @Test
    void deletesQueueAsynchronously() throws Exception {
        Queue queue = kariz.queue(name());
        queue.create();
        queue.delete();
        long start = System.currentTimeMillis();
        boolean gone = false;
        while (System.currentTimeMillis() - start < 20_000) {
            try {
                QueueStats info = queue.info();
                if (!QueueStatus.DELETING.equals(info.status())) {
                    // still settling or re-checking
                }
            } catch (KarizError e) {
                if (e.code() == KarizErrorCode.NOT_FOUND) {
                    gone = true;
                    break;
                }
            }
            Thread.sleep(300);
        }
        assertTrue(gone, "queue should be deleted within 20 seconds");
    }

    @Test
    void autoAckOffKeepsOpenWithKeeperUntilExternalAck() throws Exception {
        Queue queue = kariz.queue(name());
        queue.create();
        queue.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(2));
        List<String> seen = new CopyOnWriteArrayList<>();
        try (Worker worker = queue.consume(m -> seen.add(m.id()), quietOptions()
                .setAutoAck(false)
                .setAutoExtendLease(true)
                .setLeaseDurationSeconds(2))) {
            queue.send("one", new SendOptions().setMessageId("first"));
            waitFor(Duration.ofSeconds(15), () -> seen.size() == 1);
            Thread.sleep(5500);
            assertEquals(List.of("first"), seen);
            assertEquals(1, queue.info().inFlight());

            assertEquals("acked", queue.ack("first"));
            queue.send("two", new SendOptions().setMessageId("second"));
            waitFor(Duration.ofSeconds(15), () -> seen.size() == 2);
            assertEquals(List.of("first", "second"), seen);
            queue.ack("second");
        }
        assertEquals(0, queue.info().inFlight());
    }

    @Test
    void autoAckOffHandlerFailureLeavesMessageOpenForRetryAfterLeaseExpiry() throws Exception {
        Queue queue = kariz.queue(name());
        queue.create();
        queue.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(2));
        List<Integer> attempts = new CopyOnWriteArrayList<>();
        List<String> errors = new CopyOnWriteArrayList<>();
        try (Worker worker = queue.consume(m -> {
            attempts.add(m.attempt());
            if (m.attempt() == 1) throw new RuntimeException("boom");
            m.ack();
        }, quietOptions()
                .setAutoAck(false)
                .setLeaseDurationSeconds(2)
                .setPrefetch(2)
                .setOnError(e -> errors.add(String.valueOf(e.getMessage()))))) {
            queue.send("a");
            waitFor(Duration.ofSeconds(15), () -> attempts.size() == 1);
            assertEquals(1, queue.info().inFlight());
            assertTrue(errors.stream().anyMatch(t -> t.contains("stays open")), () -> "errors=" + errors);
            waitFor(Duration.ofSeconds(20), () -> attempts.size() >= 2);
            assertEquals(List.of(1, 2), attempts.subList(0, 2));
        }
    }

    @Test
    void messageNackAndAckInsideAutoAckHandlerAreHonoured() throws Exception {
        Queue queue = kariz.queue(name());
        List<String> errors = new CopyOnWriteArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        try (Worker worker = queue.consume(m -> {
            calls.incrementAndGet();
            if ("reject".equals(m.data())) {
                m.nack(new NackOptions().setRetryable(false).setErrorCode("mine"));
            } else {
                m.ack();
                throw new RuntimeException("late failure");
            }
        }, quietOptions().setOnError(e -> errors.add(String.valueOf(e.getMessage()))))) {
            queue.send("reject", new SendOptions().setMessageId("r"));
            queue.send("accept", new SendOptions().setMessageId("a"));
            waitFor(Duration.ofSeconds(15), () -> calls.get() == 2);
            Thread.sleep(600);
            assertEquals("mine", queue.deadLetter("r").lastErrorCode());
            QueueStats info = queue.info();
            assertEquals(1, info.deadLettered());
            assertEquals(0, info.ready() + info.inFlight());
            assertEquals(2, calls.get());
            assertTrue(errors.contains("late failure"), () -> "errors=" + errors);
        }
    }
}
