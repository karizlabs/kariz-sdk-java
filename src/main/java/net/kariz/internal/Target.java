package net.kariz.internal;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.kariz.KarizErrorCode;

/** Resolves a URL or host:port into a gRPC target and TLS setting. */
public final class Target {
    private static final Pattern SCHEME = Pattern.compile("^(https?)://", Pattern.CASE_INSENSITIVE);

    private final String address;
    private final boolean secure;

    private Target(String address, boolean secure) {
        this.address = address;
        this.secure = secure;
    }

    public String address() {
        return address;
    }

    public boolean secure() {
        return secure;
    }

    /**
     * TLS is used except for localhost, 127.0.0.1 and ::1, unless an explicit http:// or https://
     * scheme selects it. Default ports are 443 for TLS and 80 for plaintext.
     */
    public static Target parse(String raw) {
        String rest = raw == null ? "" : raw.trim();
        String scheme = null;
        Matcher matcher = SCHEME.matcher(rest);
        if (matcher.find()) {
            scheme = matcher.group(1).toLowerCase(Locale.ROOT);
            rest = rest.substring(matcher.end());
        }
        rest = rest.replaceAll("/+$", "");
        if (rest.isEmpty()) {
            throw new net.kariz.KarizError(KarizErrorCode.INVALID_ARGUMENT, "url is empty");
        }

        String host;
        String port = null;
        if (rest.startsWith("[")) {
            int end = rest.indexOf(']');
            if (end < 0) {
                throw Errors.invalid("invalid url: " + raw);
            }
            host = rest.substring(1, end);
            String remainder = rest.substring(end + 1);
            if (remainder.startsWith(":")) {
                port = remainder.substring(1);
            } else if (!remainder.isEmpty()) {
                throw Errors.invalid("invalid url: " + raw);
            }
        } else {
            int firstColon = rest.indexOf(':');
            int lastColon = rest.lastIndexOf(':');
            if (firstColon < 0) {
                host = rest;
            } else if (firstColon != lastColon) {
                // Bare IPv6 literal such as ::1 without brackets
                host = rest;
            } else {
                host = rest.substring(0, firstColon);
                port = rest.substring(firstColon + 1);
            }
        }
        if (host.isEmpty()) {
            throw Errors.invalid("url is empty");
        }

        boolean local = host.equals("localhost") || host.equals("127.0.0.1") || host.equals("::1");
        boolean secure = scheme != null ? scheme.equals("https") : !local;
        if (port == null || port.isEmpty()) {
            port = secure ? "443" : "80";
        }
        if (!port.chars().allMatch(Character::isDigit)) {
            throw Errors.invalid("invalid url: " + raw);
        }
        String formattedHost = host.contains(":") ? "[" + host + "]" : host;
        return new Target(formattedHost + ":" + port, secure);
    }
}
