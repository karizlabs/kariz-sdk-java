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
        Kariz kariz = new Kariz(new KarizOptions().setApiKey("YOUR_KARIZ_API_KEY")); // Or set KARIZ_API_KEY
        Queue queue = kariz.queue("welcome-emails");

        queue.send(Map.of("to", "user@example.com", "template", "welcome"));

        Worker worker = queue.consume(message -> {
            sendEmail(message.data());
        }, new ConsumeOptions().setPrefetch(10));

        // During shutdown:
        // worker.close();
        // kariz.close();
    }

    private static void sendEmail(Object data) {
        // Your application code
    }
}
```

Replace the placeholder with your API key; never commit a real key to source control. `sendEmail` represents your application code. The queue must exist before publishing or consuming. Both `Kariz` and `Worker` implement `AutoCloseable`, so you can also manage them with try-with-resources.

## Authentication

Create an API key and configure its permissions in the KARIZ platform, then pass that key to the SDK constructor. The SDK does not create API keys or configure permissions. Assign the scopes your application needs:

| Operation | Scope |
| --- | --- |
| Publish messages | `queue:publish` |
| Consume messages and settle by ID | `queue:consume` |
| Create a queue | `queue:create` |
| Manage queues and dead letters | `queue:manage` |

## Publishing messages

`send` accepts JSON values (Maps, Lists, records and POJOs), strings, or `byte[]` buffers:

```java
import java.util.Map;
import net.kariz.queue.SendOptions;
import net.kariz.queue.SendResult;

SendResult result = queue.send(
        Map.of("orderId", "order-42"),
        new SendOptions()
                .setMessageId("order-42")   // Stable ID makes application-level retries idempotent
                .setGroupId("customer-7")   // Messages in a group are delivered one at a time, in order
                .setDelaySeconds(60)        // Or use .setScheduledAt(Instant.now().plusSeconds(60))
                .setMaxAttempts(5)
                .setHeaders(Map.of("source", "web")));

System.out.println(result.messageId() + " " + result.duplicate());
```

If omitted, `messageId` is generated automatically. The SDK also retries transient publish failures using the same ID.

## Consuming messages

Returning from a handler acknowledges the message. Throwing retries it; after the queue's maximum attempts, it moves to dead letters. Throw `NonRetryableError` to skip retries:

```java
import java.util.Map;
import net.kariz.NonRetryableError;
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.Worker;

Worker worker = queue.consume(message -> {
    Object data = message.data();
    if (!(data instanceof Map<?, ?> map) || map.get("email") == null) {
        throw new NonRetryableError("email is required");
    }

    sendEmail(data);
}, new ConsumeOptions()
        .setPrefetch(10)
        .setOnError(error -> System.err.println(error.getMessage())));
```

`message.data()` returns decoded JSON (as `Map`/`List`/primitive), a `String` for text payloads or `byte[]` for binary payloads. Use `message.data(MyRecord.class)` to convert straight to a Java type. Delivery is **at least once**: a message can be delivered more than once, so make handlers safe to repeat. Use `message.id()` and `message.attempt()` to help identify deliveries.

### Lease renewal

Automatic lease renewal is **off by default**. Enable it for handlers that can run longer than the queue's configured visibility timeout:

```java
Worker worker = queue.consume(message -> {
    sendEmail(message.data());
}, new ConsumeOptions()
        .setAutoExtendLease(true)
        .setLeaseDurationSeconds(60));
```

`leaseDurationSeconds` tells the consumer when to schedule renewals; it should match the queue's `visibilityTimeoutSeconds`. Set it to the queue's actual value when that value is not 60 seconds. Without renewal, a long-running handler may still be running when its message is delivered again.

### Manual acknowledgement

Set `autoAck` to `false` to settle messages yourself. A successful or failed handler is not automatically acknowledged or rejected:

```java
Worker worker = queue.consume(message -> {
    doWork(message.data());
    message.ack();
    // Or: message.nack(new NackOptions().setRetryable(false).setErrorCode("bad_input"));
}, new ConsumeOptions().setAutoAck(false));
```

Use `message.extendLease()` to extend a message's lease once. To renew it automatically until settlement, also set `autoExtendLease(true)`. An unsettled message uses a `prefetch` slot; if its lease expires, it can be delivered again. `worker.close()` does not wait for messages left open.

The message methods are also available with the default `autoAck` behavior. Calling `ack()` twice is harmless. If settlement is performed from another process, use the message ID:

```java
import net.kariz.queue.LeaseResult;
import net.kariz.queue.NackOptions;

queue.ack(messageId);
queue.nack(messageId, new NackOptions().setRetryable(false).setErrorCode("invalid_message"));
queue.extendLease(messageId); // returns LeaseResult(accepted, leaseUntil)
```

Acknowledging by ID can settle a message even after its lease expires and it is delivered elsewhere. Make processing idempotent to avoid unwanted effects.

## Queue management

Queue information, updates, pause/resume, deletion, and dead-letter operations require `queue:manage`. Creating a queue requires `queue:create`.

```java
import net.kariz.queue.ListOptions;
import net.kariz.queue.Queue;
import net.kariz.queue.QueueInfo;
import net.kariz.queue.QueueStats;
import net.kariz.queue.UpdateQueueOptions;

Queue queue = kariz.queue("welcome-emails");

queue.create(); // Fails with already_exists if the queue exists
QueueStats stats = queue.info(); // includes ready(), delayed(), inFlight(), deadLettered()
queue.update(new UpdateQueueOptions().setMaxAttempts(5).setVisibilityTimeoutSeconds(120));
queue.pause();
queue.resume();
queue.delete(); // Deletion completes in the background

for (QueueInfo item : kariz.queues()) {
    System.out.println(item.name() + " " + item.status());
}
```

`maxAttempts` (1–50) is the number of delivery attempts before a message moves to dead letters. `visibilityTimeoutSeconds` (1–43200) is how long a delivered message is hidden from other workers. Queue updates apply to messages and deliveries made after the change. Pass `new ListOptions().setPageSize(n)` to `kariz.queues(...)` or `queue.deadLetters(...)` to control page size; all pages are fetched for you.

### Dead letters

Inspect dead-lettered messages and redrive them for another set of attempts:

```java
import net.kariz.queue.DeadLetterWithData;
import net.kariz.queue.RedriveOptions;

for (var dead : queue.deadLetters()) {
    System.out.println(dead.messageId() + " " + dead.lastErrorMessage());
}

DeadLetterWithData dead = queue.deadLetter("order-42"); // Includes the payload: dead.data()
queue.redrive(RedriveOptions.ids("order-42"));          // Or RedriveOptions.all()
```

## Asynchronous methods

Every operation also has an `...Async` variant returning `CompletableFuture`:

```java
queue.sendAsync(Map.of("to", "user@example.com"))
        .thenAccept(result -> System.out.println(result.messageId()));
```

`worker.closeAsync()` and `kariz.closeAsync()` return `CompletableFuture<Void>` as well.

## Errors

Errors are `KarizError` instances with a `code()`, such as `permission_denied`, `invalid_argument`, `already_exists`, `payload_too_large`, `unavailable`, or `timeout`:

```java
import net.kariz.KarizError;

try {
    queue.create();
} catch (KarizError e) {
    System.out.println(e.code() + ": " + e.getMessage());
}
```

## License

This package is licensed under the [Apache License, Version 2.0](./LICENSE).

## Links

- [KARIZ](https://kariz.net)
- [Maven Central package](https://central.sonatype.com/artifact/net.kariz/kariz-sdk)
- [Source code](https://github.com/karizlabs/kariz-sdk-java)
