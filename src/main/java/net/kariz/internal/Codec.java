package net.kariz.internal;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import net.kariz.KarizError;
import net.kariz.KarizErrorCode;
import net.kariz.NonRetryableError;

/** Encodes published data and decodes message bodies by content type. */
public final class Codec {
    public static final int MAX_PAYLOAD_BYTES = 5_000_000;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private Codec() {}

    public static ObjectMapper mapper() {
        return MAPPER;
    }

    public static final class Encoded {
        private final byte[] payload;
        private final String contentType;

        public Encoded(byte[] payload, String contentType) {
            this.payload = payload;
            this.contentType = contentType;
        }

        public byte[] payload() { return payload; }
        public String contentType() { return contentType; }
    }

    /**
     * Encodes a message body: String is sent as UTF-8 text, byte[] or ByteBuffer as raw bytes,
     * and everything else (including records, POJOs, Maps and Lists, or null) as JSON.
     */
    public static Encoded encode(Object data) {
        byte[] payload;
        String contentType;
        if (data instanceof String) {
            payload = ((String) data).getBytes(StandardCharsets.UTF_8);
            contentType = "text/plain; charset=utf-8";
        } else if (data instanceof byte[]) {
            payload = ((byte[]) data).clone();
            contentType = "application/octet-stream";
        } else if (data instanceof ByteBuffer) {
            ByteBuffer slice = ((ByteBuffer) data).duplicate();
            byte[] bytes = new byte[slice.remaining()];
            slice.get(bytes);
            payload = bytes;
            contentType = "application/octet-stream";
        } else {
            try {
                payload = MAPPER.writeValueAsBytes(data);
            } catch (Exception error) {
                throw new KarizError(KarizErrorCode.INVALID_ARGUMENT, "data cannot be converted to JSON", error);
            }
            contentType = "application/json";
        }
        if (payload.length > MAX_PAYLOAD_BYTES) {
            throw new KarizError(
                    KarizErrorCode.PAYLOAD_TOO_LARGE,
                    "payload is " + payload.length + " bytes, the limit is " + MAX_PAYLOAD_BYTES);
        }
        return new Encoded(payload, contentType);
    }

    /**
     * Decodes payload according to content type: application/json (and *+json) becomes a
     * Map/List/String/Number/Boolean, text/* becomes a String, anything else stays byte[].
     * Throws an IllegalArgumentException when a JSON payload is malformed.
     */
    public static Object decode(byte[] payload, String contentType) {
        String type = contentType == null ? "" : contentType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
        if (type.equals("application/json") || type.endsWith("+json")) {
            try {
                return MAPPER.readValue(payload, Object.class);
            } catch (IOException error) {
                throw new IllegalArgumentException("invalid JSON payload", error);
            }
        }
        if (type.startsWith("text/")) {
            return new String(payload, StandardCharsets.UTF_8);
        }
        return payload;
    }

    /** Converts an already-decoded message body into a target Java type. */
    public static <T> T toType(Object data, byte[] body, Class<T> type) {
        if (type != null && type.isInstance(data)) {
            return type.cast(data);
        }
        try {
            return MAPPER.readValue(body, type);
        } catch (Exception error) {
            throw new NonRetryableError("payload is not valid for its content type", error);
        }
    }

    /** Converts an already-decoded message body into a parameterized Java type. */
    public static <T> T toType(Object data, byte[] body, TypeReference<T> typeRef) {
        try {
            return MAPPER.readValue(body, typeRef);
        } catch (Exception error) {
            try {
                return MAPPER.convertValue(data, typeRef);
            } catch (Exception fallback) {
                error.addSuppressed(fallback);
                throw new NonRetryableError("payload is not valid for its content type", error);
            }
        }
    }
}
