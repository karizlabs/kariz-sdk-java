package net.kariz.internal;

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import javax.net.ssl.SSLException;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;
import net.kariz.queue.v1.QueueServiceGrpc;

/**
 * Shared gRPC transport for unary calls and consume streams. Adds Bearer auth metadata,
 * per-attempt deadlines on unary calls, message size limits and keepalive settings.
 */
public final class Transport {
    public static final String USER_AGENT = "kariz-sdk-java";
    public static final int MAX_MESSAGE_BYTES = 6 * 1024 * 1024;

    private final ManagedChannel channel;
    private final Channel authenticatedChannel;
    private final Duration timeout;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public Transport(String url, String apiKey, Duration timeout) {
        this(url, apiKey, timeout, null);
    }

    /** Creates a transport, optionally overriding the HTTP/2 :authority header (used by proxy tests). */
    public Transport(String url, String apiKey, Duration timeout, String overrideAuthority) {
        Target target = Target.parse(url);
        NettyChannelBuilder builder = NettyChannelBuilder.forTarget(target.address())
                .maxInboundMessageSize(MAX_MESSAGE_BYTES)
                .keepAliveTime(310, TimeUnit.SECONDS)
                .keepAliveTimeout(20, TimeUnit.SECONDS)
                .userAgent(USER_AGENT);
        if (overrideAuthority != null && !overrideAuthority.isEmpty()) {
            builder.overrideAuthority(overrideAuthority);
        }
        if (target.secure()) {
            try {
                builder.useTransportSecurity().sslContext(GrpcSslContexts.forClient().build());
            } catch (SSLException e) {
                throw new KarizError(KarizErrorCode.UNKNOWN, "failed to initialize TLS", e);
            }
        } else {
            builder.usePlaintext();
        }
        this.channel = builder.build();

        Metadata headers = new Metadata();
        headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + apiKey);
        this.authenticatedChannel = ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers));
        this.timeout = timeout;
    }

    /** Channel that already carries the authorization header on every call. */
    public Channel channel() {
        return authenticatedChannel;
    }

    public Duration timeout() {
        return timeout;
    }

    public boolean isClosed() {
        return closed.get();
    }

    public void ensureOpen() {
        if (closed.get()) {
            throw new KarizError(KarizErrorCode.CLOSED, "client is closed");
        }
    }

    /** Executes one unary RPC attempt with a fresh per-attempt deadline, mapping errors to KarizError. */
    public <Res> CompletableFuture<Res> unary(Function<QueueServiceGrpc.QueueServiceFutureStub, ListenableFuture<Res>> call) {
        if (closed.get()) {
            return Futures.failedFuture(new KarizError(KarizErrorCode.CLOSED, "client is closed"));
        }
        QueueServiceGrpc.QueueServiceFutureStub stub = QueueServiceGrpc.newFutureStub(authenticatedChannel)
                .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
                .withMaxInboundMessageSize(MAX_MESSAGE_BYTES)
                .withMaxOutboundMessageSize(MAX_MESSAGE_BYTES);
        ListenableFuture<Res> future;
        try {
            future = call.apply(stub);
        } catch (Throwable error) {
            return Futures.failedFuture(Errors.fromGrpc(error));
        }
        return Futures.fromListenable(future).handle((value, error) -> {
            if (error != null) {
                throw new CompletionException(Errors.fromGrpc(error));
            }
            return value;
        });
    }

    /** Stops accepting new calls and closes the underlying channel. Safe to call more than once. */
    public void close() {
        if (closed.compareAndSet(false, true)) {
            channel.shutdown();
            Retry.scheduler().schedule(() -> channel.shutdownNow(), 5, TimeUnit.SECONDS);
        }
    }
}
