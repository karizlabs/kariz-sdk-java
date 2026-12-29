package net.kariz;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.grpc.Status;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import net.kariz.internal.Codec;
import net.kariz.internal.Errors;
import net.kariz.internal.Target;
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.ListOptions;
import net.kariz.queue.RedriveOptions;
import net.kariz.queue.SendOptions;
import net.kariz.queue.UpdateQueueOptions;
import net.kariz.queue.Worker;
import org.junit.jupiter.api.Test;

class UnitTest {
    public record Email(String to, int count) {}

    @Test
    void parseTargetTable() {
        record Case(String url, String address, boolean secure) {}
        List<Case> cases = List.of(
                new Case("kariz.net:443", "kariz.net:443", true),
                new Case("kariz.net", "kariz.net:443", true),
                new Case("localhost:3002", "localhost:3002", false),
                new Case("localhost", "localhost:80", false),
                new Case("https://localhost:3002/", "localhost:3002", true),
                new Case("http://example.com", "example.com:80", false),
                new Case("[::1]:5000", "[::1]:5000", false),
                new Case("  https://kariz.net:8443/  ", "kariz.net:8443", true),
                new Case("127.0.0.1", "127.0.0.1:80", false),
                new Case("::1", "[::1]:80", false),
                new Case("HTTP://localhost:8080/", "localhost:8080", false),
                new Case("https://kariz.net", "kariz.net:443", true));
        for (Case c : cases) {
            Target t = Target.parse(c.url());
            assertEquals(c.address(), t.address(), "address for " + c.url());
            assertEquals(c.secure(), t.secure(), "secure for " + c.url());
        }

        KarizError blank = assertThrows(KarizError.class, () -> Target.parse("   "));
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, blank.code());
        assertEquals("url is empty", blank.getMessage());
    }

    @Test
    void karizOptionsEnvironmentAndOverrides() {
        Map<String, String> empty = new HashMap<>();
        KarizError missing = assertThrows(
                KarizError.class, () -> new Kariz(new KarizOptions(), empty));
        assertEquals(KarizErrorCode.UNAUTHENTICATED, missing.code());
        assertEquals("apiKey is missing: pass it or set KARIZ_API_KEY", missing.getMessage());

        Map<String, String> env = new HashMap<>();
        env.put("KARIZ_API_KEY", "krz_env");
        env.put("KARIZ_QUEUE_URL", "localhost:3002");
        try (Kariz kariz = new Kariz(new KarizOptions(), env)) {
            assertEquals("krz_env", kariz.resolvedApiKey());
            assertEquals("localhost:3002", kariz.resolvedUrl());
            assertEquals(Duration.ofSeconds(30), kariz.resolvedTimeout());
        }

        env.put("KARIZ_URL", "https://localhost:9443");
        try (Kariz fromQueueUrlFallback = new Kariz(new KarizOptions(), env)) {
            assertEquals("https://localhost:9443", fromQueueUrlFallback.resolvedUrl());
        }

        env.remove("KARIZ_QUEUE_URL");
        env.remove("KARIZ_URL");
        try (Kariz defaults = new Kariz(new KarizOptions(), env)) {
            assertEquals("kariz.net:443", defaults.resolvedUrl());
        }

        try (Kariz explicit = new Kariz(
                new KarizOptions()
                        .setApiKey("krz_explicit")
                        .setUrl("http://127.0.0.1:1")
                        .setTimeout(Duration.ofSeconds(5)),
                env)) {
            assertEquals("krz_explicit", explicit.resolvedApiKey());
            assertEquals("http://127.0.0.1:1", explicit.resolvedUrl());
            assertEquals(Duration.ofSeconds(5), explicit.resolvedTimeout());
        }

        KarizError blankUrl = assertThrows(
                KarizError.class,
                () -> new Kariz(new KarizOptions().setApiKey("krz_x").setUrl(" "), env));
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, blankUrl.code());

        KarizError negTimeout = assertThrows(
                KarizError.class,
                () -> new Kariz(new KarizOptions().setApiKey("krz_x").setTimeout(Duration.ofSeconds(-1)), env));
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, negTimeout.code());
    }

    @Test
    void codecRoundTripsAndLimits() throws Exception {
        Codec.Encoded json = Codec.encode(Map.of("to", "a@b.c"));
        assertEquals("application/json", json.contentType());
        assertEquals(Map.of("to", "a@b.c"), Codec.decode(json.payload(), json.contentType()));

        Codec.Encoded text = Codec.encode("hello");
        assertEquals("text/plain; charset=utf-8", text.contentType());
        assertEquals("hello", Codec.decode(text.payload(), text.contentType()));
        assertEquals("hello", Codec.decode(text.payload(), "TEXT/PLAIN; charset=utf-8"));

        byte[] raw = {1, 2, 3};
        assertEquals("application/octet-stream", Codec.encode(raw).contentType());
        assertArrayEquals(raw, (byte[]) Codec.decode(raw, "application/octet-stream"));
        assertEquals("application/octet-stream", Codec.encode(ByteBuffer.wrap(raw)).contentType());

        Map<String, Object> cyclic = new HashMap<>();
        cyclic.put("self", cyclic);
        KarizError cyclicError = assertThrows(KarizError.class, () -> Codec.encode(cyclic));
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, cyclicError.code());
        assertEquals("data cannot be converted to JSON", cyclicError.getMessage());

        byte[] tooBig = new byte[Codec.MAX_PAYLOAD_BYTES + 1];
        KarizError sizeError = assertThrows(KarizError.class, () -> Codec.encode(tooBig));
        assertEquals(KarizErrorCode.PAYLOAD_TOO_LARGE, sizeError.code());
        assertEquals("payload is 5000001 bytes, the limit is 5000000", sizeError.getMessage());

        assertThrows(IllegalArgumentException.class, () -> Codec.decode("not json".getBytes(), "application/json"));
        assertThrows(IllegalArgumentException.class,
                () -> Codec.decode("hi".getBytes(), "application/problem+json; charset=utf-8"));

        // Typed decoding helpers
        Codec.Encoded emailJson = Codec.encode(Map.of("to", "x@y.z", "count", 3, "extra", true));
        Object decoded = Codec.decode(emailJson.payload(), emailJson.contentType());
        Email email = Codec.toType(decoded, emailJson.payload(), Email.class);
        assertEquals(new Email("x@y.z", 3), email);

        List<Email> list = Codec.toType(
                null,
                Codec.encode(List.of(Map.of("to", "x@y.z", "count", 1))).payload(),
                new TypeReference<List<Email>>() {});
        assertEquals(List.of(new Email("x@y.z", 1)), list);

        NonRetryableError typeError = assertThrows(
                NonRetryableError.class,
                () -> Codec.toType(null, "{\"to\": 12".getBytes(), Email.class));
        assertEquals("payload is not valid for its content type", typeError.getMessage());
    }

    @Test
    void errorMappingAndNonRetryableCauseChain() {
        KarizError permission = Errors.fromGrpc(Status.PERMISSION_DENIED.withDescription("no scope").asRuntimeException());
        assertEquals(KarizErrorCode.PERMISSION_DENIED, permission.code());
        assertEquals("no scope", permission.getMessage());
        assertEquals("permission_denied", permission.code().value());
        assertEquals("permission_denied", permission.getCode().toString());

        assertEquals(KarizErrorCode.UNKNOWN, Errors.fromGrpc(Status.UNKNOWN.withDescription("oops").asRuntimeException()).code());
        assertEquals(KarizErrorCode.TIMEOUT, Errors.fromGrpc(Status.DEADLINE_EXCEEDED.asRuntimeException()).code());
        assertEquals(KarizErrorCode.RESOURCE_EXHAUSTED, Errors.fromGrpc(Status.RESOURCE_EXHAUSTED.asRuntimeException()).code());
        assertEquals(KarizErrorCode.ALREADY_EXISTS, Errors.fromGrpc(Status.ALREADY_EXISTS.asRuntimeException()).code());
        assertEquals(KarizErrorCode.FAILED_PRECONDITION, Errors.fromGrpc(Status.FAILED_PRECONDITION.asRuntimeException()).code());
        assertEquals(KarizErrorCode.NOT_FOUND, Errors.fromGrpc(Status.NOT_FOUND.asRuntimeException()).code());
        assertEquals(KarizErrorCode.UNAVAILABLE, Errors.fromGrpc(Status.UNAVAILABLE.asRuntimeException()).code());

        NonRetryableError cause = new NonRetryableError("bad input");
        RuntimeException wrapped = new RuntimeException("outer", new IllegalStateException("mid", cause));
        assertTrue(Errors.isNonRetryable(wrapped));
        assertEquals("NonRetryableError", Errors.errorCode(wrapped));
        assertFalse(Errors.isNonRetryable(new RuntimeException("plain")));
        assertEquals("IllegalStateException", Errors.errorCode(new IllegalStateException("x")));
        assertEquals("Error", Errors.errorCode(new RuntimeException() {})); // anonymous class has empty simple name

        // Surrogate-safe truncation
        String emoji = "\uD83D\uDE00"; // length 2 in UTF-16
        String value = "ab" + emoji + "cd";
        assertEquals("ab", Errors.limit(value, 3)); // would split surrogate at index 3
        assertEquals("ab" + emoji, Errors.limit(value, 4));
        assertEquals(1000, Errors.limit("x".repeat(5000), 1000).length());
        assertEquals("", Errors.limit(null, 10));

        assertEquals(KarizErrorCode.UNKNOWN, Errors.fromGrpc(Status.INTERNAL.asRuntimeException()).code());
    }

    @Test
    void routineDisconnectRules() {
        assertTrue(Worker.isRoutineDisconnect(KarizErrorCode.UNAVAILABLE, Duration.ofHours(1)));
        assertTrue(Worker.isRoutineDisconnect(KarizErrorCode.UNKNOWN, 20_000));
        assertTrue(Worker.isRoutineDisconnect(KarizErrorCode.TIMEOUT, 10_000));
        assertFalse(Worker.isRoutineDisconnect(KarizErrorCode.UNAVAILABLE, 500));
        assertFalse(Worker.isRoutineDisconnect(KarizErrorCode.PERMISSION_DENIED, 3_600_000));
        assertFalse(Worker.isRoutineDisconnect(KarizErrorCode.INVALID_ARGUMENT, 3_600_000));
    }

    @Test
    void validationHappensBeforeAnyRpc() throws Exception {
        FakeQueueServer server = new FakeQueueServer();
        server.start();
        try (Kariz kariz = new Kariz(new KarizOptions().setApiKey("krz_test").setUrl(server.url()))) {
            for (String badName : new String[] {"", "bad name", "a".repeat(81), "a/b"}) {
                KarizError e = assertThrows(KarizError.class, () -> kariz.queue(badName));
                assertEquals(KarizErrorCode.INVALID_ARGUMENT, e.code());
                assertEquals(
                        "queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen",
                        e.getMessage());
            }

            var q = kariz.queue("welcome-emails");

            expectInvalid("messageId must be 1 to 255 characters",
                    () -> q.send("a", new SendOptions().setMessageId("x".repeat(256))),
                    () -> q.sendAsync("a", new SendOptions().setMessageId("")) );
            expectInvalid("messageId must be 1 to 255 characters",
                    () -> q.ack(""), () -> q.ackAsync(""));
            expectInvalid("messageId must be 1 to 255 characters",
                    () -> q.nack("x".repeat(256)), () -> q.nackAsync("x".repeat(256)));
            expectInvalid("messageId must be 1 to 255 characters",
                    () -> q.extendLease(""), () -> q.extendLeaseAsync(""));
            expectInvalid("messageId must be 1 to 255 characters",
                    () -> q.deadLetter("x".repeat(256)), () -> q.deadLetterAsync("x".repeat(256)));

            expectInvalid("delaySeconds must be between 0 and 94608000",
                    () -> q.send("a", new SendOptions().setDelaySeconds(-1)),
                    () -> q.sendAsync("a", new SendOptions().setDelaySeconds(94_608_001)));
            expectInvalid("use delaySeconds or scheduledAt, not both",
                    () -> q.send("a", new SendOptions()
                            .setDelaySeconds(1).setScheduledAt(Instant.now().plusSeconds(60))),
                    () -> q.sendAsync("a", new SendOptions()
                            .setDelaySeconds(0).setScheduledAt(Instant.now().plusSeconds(60))));
            expectInvalid("maxAttempts must be between 1 and 50",
                    () -> q.send("a", new SendOptions().setMaxAttempts(51)),
                    () -> q.sendAsync("a", new SendOptions().setMaxAttempts(0)));

            expectInvalid("update needs at least one option",
                    () -> q.update(new UpdateQueueOptions()), () -> q.updateAsync(new UpdateQueueOptions()));
            expectInvalid("maxAttempts must be an integer from 1 to 50",
                    () -> q.update(new UpdateQueueOptions().setMaxAttempts(0)),
                    () -> q.updateAsync(new UpdateQueueOptions().setMaxAttempts(51)));
            expectInvalid("visibilityTimeoutSeconds must be an integer from 1 to 43200",
                    () -> q.update(new UpdateQueueOptions().setVisibilityTimeoutSeconds(43_201)),
                    () -> q.updateAsync(new UpdateQueueOptions().setVisibilityTimeoutSeconds(0)));
            expectInvalid("status must be \"active\" or \"paused\"",
                    () -> q.update(new UpdateQueueOptions().setStatus("deleting")),
                    () -> q.updateAsync(new UpdateQueueOptions().setStatus("PAUSED")));

            expectInvalid("redrive needs at least one message ID",
                    () -> q.redrive(new RedriveOptions()), () -> q.redriveAsync(new RedriveOptions()));
            expectInvalid("redrive needs messageIds or all: true, not both",
                    () -> q.redrive(new RedriveOptions().setAll(true).setMessageIds(List.of("a"))),
                    () -> q.redriveAsync(new RedriveOptions().setAll(true).setMessageIds(List.of("a"))));

            expectInvalid("pageSize must be an integer from 1 to 100",
                    () -> kariz.queues(new ListOptions(101)), () -> kariz.queuesAsync(new ListOptions(101)));
            expectInvalid("pageSize must be an integer from 1 to 100",
                    () -> q.deadLetters(new ListOptions(101)), () -> q.deadLettersAsync(new ListOptions(-1)));

            KarizError prefetchLow = assertThrows(KarizError.class,
                    () -> q.consume(m -> {}, new ConsumeOptions().setPrefetch(0)));
            assertEquals("prefetch must be an integer from 1 to 100", prefetchLow.getMessage());
            KarizError prefetchHigh = assertThrows(KarizError.class,
                    () -> q.consume(m -> {}, new ConsumeOptions().setPrefetch(101)));
            assertEquals("prefetch must be an integer from 1 to 100", prefetchHigh.getMessage());
            KarizError leaseBad = assertThrows(KarizError.class,
                    () -> q.consume(m -> {}, new ConsumeOptions().setLeaseDurationSeconds(0)));
            assertEquals("leaseDurationSeconds must be at least 1", leaseBad.getMessage());

            assertEquals(0, server.publishRpcAttempts.get(), "no Publish RPC should have been sent");
            assertEquals(0, server.consumeStreamsOpened.get(), "no Consume stream should have been opened");

            // Valid boundary values do pass local validation (generate UUID when messageId omitted)
            var sent = q.send("a", new SendOptions().setDelaySeconds(0).setMaxAttempts(50));
            assertNotNull(sent.messageId());
            assertFalse(sent.duplicate());
            assertEquals(1, server.publishRpcAttempts.get());
        } finally {
            server.stop();
        }
    }

    private static void expectInvalid(String message, Runnable sync, SupplierFuture async) {
        KarizError syncError = assertThrows(KarizError.class, sync::run);
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, syncError.code());
        assertEquals(message, syncError.getMessage());

        CompletableFuture<?> future;
        try {
            future = async.get();
        } catch (Throwable t) {
            fail("Async variant must not throw synchronously, got: " + t);
            return;
        }
        ExecutionException ee = assertThrows(ExecutionException.class, future::get);
        assertInstanceOf(KarizError.class, ee.getCause());
        KarizError asyncError = (KarizError) ee.getCause();
        assertEquals(KarizErrorCode.INVALID_ARGUMENT, asyncError.code());
        assertEquals(message, asyncError.getMessage());
    }

    @FunctionalInterface
    private interface SupplierFuture {
        CompletableFuture<?> get() throws Exception;
    }

    @Test
    void limitEdgeCases() {
        // 999 'a' + emoji (2 units) + 'b' = 1002 code units
        String s = "a".repeat(999) + "\uD83D\uDE00" + "b";
        assertEquals(999, Errors.limit(s, 1000).length());
        assertEquals(1001, Errors.limit(s, 1001).length());
        assertEquals(1002, Errors.limit(s, 1002).length());
        assertEquals("abc", Errors.limit("abc", 10));
        assertEquals(0, Errors.limit("é", 0).length());
    }
}
