# kariz-sdk-java

The official KARIZ Queue client for Java. Publish messages, run workers, manage queues, and inspect or redrive dead letters.

- **Java:** 17 or newer
- **Transport:** gRPC with TLS; local endpoints use insecure gRPC
- **Delivery:** at least once, with retries and dead-letter support

## Install

Gradle (Kotlin DSL):

```kotlin
dependencies {
    implementation("net.kariz:kariz-sdk:0.1.0")
}
```

Gradle (Groovy DSL):

```groovy
dependencies {
    implementation 'net.kariz:kariz-sdk:0.1.0'
}
```

Maven:

```xml
<dependency>
  <groupId>net.kariz</groupId>
  <artifactId>kariz-sdk</artifactId>
  <version>0.1.0</version>
</dependency>
```

## Quick start

Create a queue in KARIZ or with `queue.create()` (requires the `queue:create` scope), then publish and consume:

```java
import java.util.Map;
import net.kariz.Kariz;
import net.kariz.KarizOptions;
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.Queue;
import net.kariz.queue.Worker;

public class Example {
    public static void main(String[] args) throws Exception {
        try (Kariz kariz = new Kariz(new KarizOptions().setApiKey("YOUR_KARIZ_API_KEY"))) {
            Queue queue = kariz.queue("welcome-emails");
            queue.create(); // Skip if the queue already exists; fails with already_exists

            queue.send(Map.of(
                    "to", "user@example.com",
                    "template", "welcome"));

            try (Worker worker = queue.consume(message -> {
                sendEmail(message.data());
            }, new ConsumeOptions().setPrefetch(10))) {
                Thread.currentThread().join();
            }
            // Leaving both try blocks closes worker first, then kariz, waiting for running handlers.
        }
    }

    private static void sendEmail(Object data) {
        // Your application code
    }
}
```

In normal server applications, keep a single `Kariz` instance open for the lifetime of the process and close workers during shutdown rather than blocking the main thread as above. Both `Kariz` and `Worker` implement `AutoCloseable`.

Replace the placeholder with your API key; never commit a real key to source control. Set the `KARIZ_API_KEY` environment variable instead of calling `setApiKey` if you prefer not to pass the key in code. By default the SDK connects to `kariz.net:443`; override the endpoint with `setUrl(...)` or the `KARIZ_URL` environment variable (then `KARIZ_QUEUE_URL`). TLS is used for all hosts except `localhost`, `127.0.0.1` and `::1`, unless you specify an explicit `http://` or `https://` scheme.

## Authentication

Create an API key and configure its permissions in the KARIZ platform, then pass that key to the SDK. The SDK does not create API keys or configure permissions. Assign the scopes your application needs:

| Operation | Scope |
| --- | --- |
| Publish messages | `queue:publish` |
| Consume messages and settle by ID | `queue:consume` |
| Create a queue | `queue:create` |
| Manage queues and dead letters | `queue:manage` |

If a key also has the `queue:create` scope, publishing or consuming on a queue name that does not exist yet creates it automatically. Without that scope, the queue must already exist or `not_found` is returned.

## Publishing messages

`send` accepts JSON values (Maps, Lists, records, POJOs, numbers, booleans), `String`s, or `byte[]`/`ByteBuffer`s:

```java
import java.time.Instant;
import java.util.Map;
import net.kariz.queue.SendOptions;
import net.kariz.queue.SendResult;

SendResult result = queue.send(
        Map.of("orderId", "order-42"),
        new SendOptions()
                .setMessageId("order-42")          // Stable ID makes application-level retries idempotent
                .setGroupId("customer-7")          // Messages in a group are delivered one at a time, in order
                .setDelaySeconds(60)               // Or use .setScheduledAt(Instant.now().plusSeconds(60)), not both
                .setMaxAttempts(5)
                .setHeaders(Map.of("source", "web")));

System.out.println(result.messageId() + " duplicate=" + result.duplicate());
```

`String` values are sent as `text/plain; charset=utf-8`, `byte[]` and `ByteBuffer` as `application/octet-stream`, and everything else is serialized as JSON (`application/json`). Payloads are limited to 5,000,000 bytes.

If omitted, `messageId` is generated automatically (a UUID). Sending the same `messageId` and body again returns `duplicate() == true`; sending a different body with the same `messageId` fails with `already_exists`. The SDK also retries transient publish failures using the same ID.

## Consuming messages

`consume` starts a background worker and returns a `Worker` immediately. Returning normally from a handler acknowledges the message. Throwing (or failing to decode a JSON payload) retries it; after the queue's maximum attempts, it moves to dead letters. Throw `NonRetryableError` to skip retries:

```java
import net.kariz.NonRetryableError;
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.Worker;

Worker worker = queue.consume(message -> {
    Object data = message.data();
    if (!(data instanceof java.util.Map<?, ?> map) || map.get("email") == null) {
        throw new NonRetryableError("email is required");
    }

    sendEmail(data);
}, new ConsumeOptions()
        .setPrefetch(10)
        .setOnError(error -> System.err.println(error.getMessage())));
```

Handlers run on a fixed pool of `prefetch` daemon threads, so blocking calls such as HTTP or database clients work naturally. `NonRetryableError` is recognized anywhere in the cause chain of a thrown exception.

`message.data()` decodes JSON content types (`application/json` and `*+json`) into `Map`, `List`, `String`, `Number` or `Boolean`, `text/*` into `String`, and everything else into `byte[]` (`message.body()` also returns the raw bytes). To convert directly to your own Java type with Jackson, use `message.data(MyType.class)` or `message.data(new TypeReference<List<MyType>>() {})` — if the payload does not fit that type, `data(...)` throws `NonRetryableError` so the message is dead-lettered rather than retried forever.

Delivery is **at least once**: a message can be delivered more than once, so make handlers safe to repeat. Use `message.id()` and `message.attempt()` to help identify deliveries.

### Lease renewal

Automatic lease renewal is **off by default**. Enable it for handlers that can run longer than the queue's configured visibility timeout:

```java
Worker worker = queue.consume(message -> {
    sendEmail(message.data());
}, new ConsumeOptions()
        .setAutoExtendLease(true)
        .setLeaseDurationSeconds(60));
```

`leaseDurationSeconds` tells the consumer when to schedule renewals; it should match the queue's `visibilityTimeoutSeconds`. Set it to the queue's actual value when that value is not 60 seconds. Without renewal, a long-running handler may still be running when its message is delivered again. You can also call `message.extendLease()` to renew a lease once.

### Manual acknowledgement

Set `autoAck` to `false` to settle messages yourself. Neither a successful nor a failed handler run settles the message automatically:

```java
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.NackOptions;
import net.kariz.queue.Worker;

Worker worker = queue.consume(message -> {
    doWork(message.data());
    message.ack();
    // Or: message.nack(new NackOptions().setRetryable(false).setErrorCode("bad_input"));
}, new ConsumeOptions().setAutoAck(false));
```

To renew an unsettled message's lease automatically while you process it, also set `autoExtendLease(true)`. If a handler throws with `autoAck` off, the message stays open, the error is reported to `onError`, and the message becomes deliverable again once its lease expires (unless another worker settles it first). An unsettled message holds a `prefetch` slot and is not counted as in-flight work that `worker.close()` waits for. `message.ack()` is idempotent — calling it twice is harmless — and calling `message.nack()` after an ack (or the reverse) throws `KarizError` with `FAILED_PRECONDITION`.

Settlement methods work inside `autoAck` handlers too, and settlements are sent as unary RPCs by message ID, so they survive reconnects. If settlement is performed from another process (or another thread after the handler returned), use the queue methods by message ID:

```java
String state = queue.ack(messageId); // "acked" or "already_acked" (Queue.ACKED / Queue.ALREADY_ACKED)
boolean nacked = queue.nack(messageId,
        new NackOptions().setRetryable(false).setErrorCode("invalid_message"));
LeaseResult lease = queue.extendLease(messageId); // lease.accepted(), lease.leaseUntil()
```

Acknowledging by ID can settle a message even after its lease expires and it is delivered elsewhere. Make processing idempotent to avoid unwanted effects.

## Queue management

Queue information, updates, pause/resume, deletion, and dead-letter operations require `queue:manage`. Creating a queue requires `queue:create`.

```java
import java.util.List;
import net.kariz.queue.ListOptions;
import net.kariz.queue.Queue;
import net.kariz.queue.QueueInfo;
import net.kariz.queue.QueueStats;
import net.kariz.queue.UpdateQueueOptions;

Queue queue = kariz.queue("welcome-emails");

queue.create(); // Fails with already_exists if the queue exists
QueueStats stats = queue.info(); // name(), status(), maxAttempts(), visibilityTimeoutSeconds(), ready(), delayed(), inFlight(), deadLettered(), createdAt()
queue.update(new UpdateQueueOptions()
        .setMaxAttempts(5)
        .setVisibilityTimeoutSeconds(120));
queue.pause();
queue.resume();
queue.delete(); // Deletion completes in the background

for (QueueInfo item : kariz.queues(new ListOptions().setPageSize(50))) {
    System.out.println(item.name() + " " + item.status());
}
```

`kariz.queues(...)` and `queue.deadLetters(...)` fetch all pages and return `List`s. Pass `pageSize` (1–100) to control the size of each underlying request.

`maxAttempts` (1–50) is the number of delivery attempts before a message moves to dead letters. `visibilityTimeoutSeconds` (1–43200) is how long a delivered message is hidden from other workers. Queue updates apply to messages and deliveries made after the change.

### Dead letters

Inspect dead-lettered messages and redrive them for another set of attempts:

```java
import net.kariz.queue.DeadLetter;
import net.kariz.queue.DeadLetterWithData;
import net.kariz.queue.RedriveOptions;

for (DeadLetter dead : queue.deadLetters()) {
    System.out.println(dead.messageId() + " " + dead.lastErrorMessage());
}

DeadLetterWithData dead = queue.deadLetter("order-42"); // Includes the decoded payload: dead.data()
queue.redrive(RedriveOptions.ids("order-42"));          // Or RedriveOptions.all()
```

`redrive` returns the number of messages redriven and handles batching (up to 100 IDs per request) and multi-page `all` redrives automatically.

## Asynchronous methods

Every unary operation also has an `...Async` variant returning `java.util.concurrent.CompletableFuture`, which never blocks the calling thread and reports validation and RPC errors through the future:

```java
queue.sendAsync(Map.of("orderId", "order-43"))
        .thenCompose(result -> queue.infoAsync())
        .thenAccept(info -> System.out.println("inFlight=" + info.inFlight()))
        .exceptionally(error -> {
            error.printStackTrace();
            return null;
        });
```

`worker.closeAsync()` and `kariz.closeAsync()` return `CompletableFuture<Void>` as well. `Message.ackAsync()`, `Message.nackAsync(...)` and `Message.extendLeaseAsync()` are also available.

## Errors

Failed RPCs and invalid arguments throw `KarizError` (or complete the `CompletableFuture` exceptionally for `...Async` methods). Inspect `error.code()` (a `KarizErrorCode` enum) to branch on the failure programmatically:

```java
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;

try {
    queue.create();
} catch (KarizError error) {
    if (error.code() == KarizErrorCode.ALREADY_EXISTS) {
        // Already created earlier
    } else {
        throw error;
    }
}
```

Common codes are `permission_denied`, `unauthenticated`, `invalid_argument`, `not_found`, `already_exists`, `failed_precondition`, `resource_exhausted`, `payload_too_large`, `unavailable`, `timeout`, and `closed` (each enum's `value()` returns that wire string). `NonRetryableError` is thrown inside handlers to send a message straight to dead letters without further attempts. Transient `unavailable` and `permission_denied` failures are retried automatically (up to 4 attempts for unary calls, 5 for message settlement), and workers reconnect automatically after connection drops.

## License

This package is licensed under the [Apache License, Version 2.0](./LICENSE).

## Links

- [KARIZ](https://kariz.net)
- [Source code](https://github.com/karizlabs/kariz-sdk-java)
