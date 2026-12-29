package net.kariz;

import java.time.Duration;
import java.util.Map;

/**
 * Configuration for {@link Kariz}. All fields are optional:
 * <pre>{@code
 * KarizOptions options = new KarizOptions()
 *     .setApiKey("YOUR_KARIZ_API_KEY")
 *     .setUrl("localhost:3002")
 *     .setTimeout(Duration.ofSeconds(15));
 * }</pre>
 */
public class KarizOptions {
    private String apiKey;
    private String url;
    private Duration timeout;

    public KarizOptions() {}

    /** API key; defaults to the {@code KARIZ_API_KEY} environment variable. */
    public String getApiKey() {
        return apiKey;
    }

    public KarizOptions setApiKey(String apiKey) {
        this.apiKey = apiKey;
        return this;
    }

    /**
     * Shared gRPC endpoint, for example {@code kariz.net:443} or {@code localhost:3002}.
     * Defaults to {@code KARIZ_URL}, then {@code KARIZ_QUEUE_URL}, then {@code kariz.net:443}.
     * TLS is used except for local hosts, unless an explicit {@code http://} or {@code https://} scheme is given.
     */
    public String getUrl() {
        return url;
    }

    public KarizOptions setUrl(String url) {
        this.url = url;
        return this;
    }

    /** Per-RPC deadline for unary requests (a fresh deadline per retry attempt). Defaults to 30 seconds. */
    public Duration getTimeout() {
        return timeout;
    }

    public KarizOptions setTimeout(Duration timeout) {
        this.timeout = timeout;
        return this;
    }

    String resolveApiKey(Map<String, String> env) {
        String key = apiKey;
        if (key == null || key.isEmpty()) {
            key = env.get("KARIZ_API_KEY");
        }
        if (key == null || key.isEmpty()) {
            throw new KarizError(KarizErrorCode.UNAUTHENTICATED, "apiKey is missing: pass it or set KARIZ_API_KEY");
        }
        return key;
    }

    String resolveUrl(Map<String, String> env) {
        if (url != null && !url.isEmpty()) {
            return url;
        }
        String fromEnv = env.get("KARIZ_URL");
        if (fromEnv != null && !fromEnv.isEmpty()) {
            return fromEnv;
        }
        fromEnv = env.get("KARIZ_QUEUE_URL");
        if (fromEnv != null && !fromEnv.isEmpty()) {
            return fromEnv;
        }
        return Kariz.DEFAULT_URL;
    }

    Duration resolveTimeout() {
        if (timeout == null || timeout.isZero()) {
            return Duration.ofSeconds(30);
        }
        if (timeout.isNegative()) {
            throw new KarizError(KarizErrorCode.INVALID_ARGUMENT, "timeout must be positive");
        }
        return timeout;
    }
}
