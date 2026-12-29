package net.kariz;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import net.kariz.internal.Target;
import net.kariz.internal.Transport;
import net.kariz.queue.ConsumeOptions;
import net.kariz.queue.Queue;
import net.kariz.queue.QueueStats;
import net.kariz.queue.SendOptions;
import net.kariz.queue.Worker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Verifies that in-flight acks survive a dropped TCP connection and that the worker
 * reconnects and continues consuming. Requires KARIZ_TEST_URL and KARIZ_TEST_KEY.
 */
@EnabledIfEnvironmentVariable(named = "KARIZ_TEST_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "KARIZ_TEST_KEY", matches = ".+")
@Timeout(60)
class DisconnectTest {

    /**
     * Raw TCP relay so dropping connections severs HTTP/2 streams just like a network blip.
     * The SDK always connects to the local proxy over plaintext; when the upstream endpoint
     * uses TLS (e.g. kariz.net:443), the proxy terminates TLS towards the upstream itself.
     */
    private static final class TcpProxy implements AutoCloseable {
        final ServerSocket server;
        final String upstreamHost;
        final int upstreamPort;
        final boolean upstreamSecure;
        final List<Socket> sockets = new CopyOnWriteArrayList<>();
        volatile boolean closed;

        TcpProxy(String rawTarget) throws IOException {
            Target t = Target.parse(rawTarget);
            String address = t.address();
            int colon = address.lastIndexOf(':');
            String host = address.substring(0, colon).replace("[", "").replace("]", "");
            int port = Integer.parseInt(address.substring(colon + 1));
            this.upstreamHost = host;
            this.upstreamPort = port;
            this.upstreamSecure = t.secure();
            this.server = new ServerSocket(0, 50, java.net.InetAddress.getByName("127.0.0.1"));
            Thread acceptor = new Thread(this::acceptLoop, "tcp-proxy-accept");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getLocalPort();
        }

        private Socket connectUpstream() throws IOException {
            if (upstreamSecure) {
                var factory = (javax.net.ssl.SSLSocketFactory) javax.net.ssl.SSLSocketFactory.getDefault();
                var ssl = (javax.net.ssl.SSLSocket) factory.createSocket(upstreamHost, upstreamPort);
                var params = ssl.getSSLParameters();
                params.setEndpointIdentificationAlgorithm("HTTPS");
                params.setApplicationProtocols(new String[] {"h2"});
                ssl.setSSLParameters(params);
                ssl.setSoTimeout(10_000);
                ssl.startHandshake();
                ssl.setSoTimeout(0);
                return ssl;
            }
            Socket socket = new Socket();
            socket.connect(new InetSocketAddress(upstreamHost, upstreamPort), 10_000);
            return socket;
        }

        private void acceptLoop() {
            while (!closed) {
                try {
                    Socket client = server.accept();
                    Socket upstream;
                    try {
                        upstream = connectUpstream();
                    } catch (IOException e) {
                        try {
                            client.close();
                        } catch (IOException ignored) {
                            // best effort
                        }
                        continue;
                    }
                    sockets.add(client);
                    sockets.add(upstream);
                    Thread a = new Thread(() -> pipe(client, upstream), "tcp-proxy-c2u");
                    Thread b = new Thread(() -> pipe(upstream, client), "tcp-proxy-u2c");
                    a.setDaemon(true);
                    b.setDaemon(true);
                    a.start();
                    b.start();
                } catch (IOException e) {
                    if (closed) return;
                }
            }
        }

        private static void pipe(Socket from, Socket to) {
            try (from; to) {
                InputStream in = from.getInputStream();
                OutputStream out = to.getOutputStream();
                byte[] buffer = new byte[16 * 1024];
                int n;
                while ((n = in.read(buffer)) != -1) {
                    out.write(buffer, 0, n);
                    out.flush();
                }
            } catch (IOException ignored) {
                // socket closed by test or peer
            }
        }

        void dropAll() {
            for (Socket s : sockets) {
                try {
                    s.close();
                } catch (IOException ignored) {
                    // already closed
                }
            }
            sockets.clear();
        }

        @Override
        public void close() {
            closed = true;
            dropAll();
            try {
                server.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    private static void waitFor(Duration timeout, BooleanSupplier check) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (check.getAsBoolean()) return;
            Thread.sleep(50);
        }
        if (!check.getAsBoolean()) fail("timed out waiting for condition");
    }

    @Test
    void keepsAckWhenConnectionDrops() throws Exception {
        String rawUrl = System.getenv("KARIZ_TEST_URL");
        String key = System.getenv("KARIZ_TEST_KEY");
        Target upstream = Target.parse(rawUrl);
        try (TcpProxy proxy = new TcpProxy(rawUrl)) {
            Transport transport = new Transport(proxy.url(), key, Duration.ofSeconds(30), upstream.address());
            try {
                runKeepsAckWhenConnectionDrops(new Queue(transport, "java-drop-" + System.currentTimeMillis(), null), proxy);
            } finally {
                transport.close();
            }
        }
    }

    private static void runKeepsAckWhenConnectionDrops(Queue queue, TcpProxy proxy) throws Exception {
            queue.create();
            queue.send(1);

            List<String> seen = new CopyOnWriteArrayList<>();
            try (Worker worker = queue.consume(m -> {
                seen.add(m.id());
                if (seen.size() == 1) {
                    proxy.dropAll();
                }
            }, new ConsumeOptions().setOnError(e -> {}))) {
                Thread.sleep(5000);
                queue.send(2);
                waitFor(Duration.ofSeconds(20), () -> {
                    if (Set.copyOf(seen).size() != 2) return false;
                    QueueStats info = queue.info();
                    return info.inFlight() == 0 && info.ready() == 0;
                });
                assertEquals(2, Set.copyOf(seen).size());
            }
            QueueStats info = queue.info();
            assertEquals(0, info.inFlight());
            assertEquals(0, info.ready());
    }

    @Test
    void reconnectsAndKeepsInFlightAckAcrossSocketDrop() throws Exception {
        String rawUrl = System.getenv("KARIZ_TEST_URL");
        String key = System.getenv("KARIZ_TEST_KEY");
        Target upstream = Target.parse(rawUrl);
        try (TcpProxy proxy = new TcpProxy(rawUrl)) {
            Transport transport = new Transport(proxy.url(), key, Duration.ofSeconds(30), upstream.address());
            try {
                runReconnectsAndKeepsInFlightAckAcrossSocketDrop(
                        new Queue(transport, "java-reconnect-" + System.currentTimeMillis(), null), proxy);
            } finally {
                transport.close();
            }
        }
    }

    private static void runReconnectsAndKeepsInFlightAckAcrossSocketDrop(Queue queue, TcpProxy proxy) throws Exception {
            queue.create();

            List<String> handled = new CopyOnWriteArrayList<>();
            Object gate = new Object();
            try (Worker worker = queue.consume(m -> {
                String id = (String) ((java.util.Map<?, ?>) m.data()).get("id");
                handled.add(id);
                if ("first".equals(id)) {
                    synchronized (gate) {
                        try {
                            gate.wait(10_000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            }, new ConsumeOptions().setOnError(e -> {}))) {
                queue.send(java.util.Map.of("id", "first"));
                waitFor(Duration.ofSeconds(15), () -> handled.size() == 1);

                // Sever the TCP connection while the handler is still processing "first"
                proxy.dropAll();
                Thread.sleep(300);
                synchronized (gate) {
                    gate.notifyAll();
                }

                queue.send(java.util.Map.of("id", "second"));
                waitFor(Duration.ofSeconds(20), () -> handled.contains("second"));
                waitFor(Duration.ofSeconds(15), () -> {
                    QueueStats info = queue.info();
                    return info.ready() + info.inFlight() + info.delayed() + info.deadLettered() == 0;
                });
            }
            assertEquals(List.of("first", "second"), handled);
    }
}
