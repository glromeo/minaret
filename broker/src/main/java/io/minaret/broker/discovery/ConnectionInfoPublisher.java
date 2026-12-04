package io.minaret.broker.discovery;

import com.sun.jna.Platform;
import com.sun.jna.platform.win32.Kernel32;
import com.sun.jna.platform.win32.WinBase;
import com.sun.jna.platform.win32.WinError;
import com.sun.jna.platform.win32.WinNT;
import com.sun.jna.ptr.IntByReference;
import io.minaret.broker.contract.Contract.BrokerConnectionInfo;
import io.minaret.broker.wire.Json;
import io.micronaut.context.annotation.Context;
import io.micronaut.context.annotation.Value;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.runtime.server.event.ServerStartupEvent;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.BindException;
import java.net.SocketException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

/**
 * Serves this Broker's port on the realm's discovery endpoint, named
 * MessageBus.Broker.ConnectionInfo.{REALM upper}: a named pipe on Windows, a Unix domain socket in
 * /tmp elsewhere. The payload is exactly {"port":N} in UTF-8, with no length prefix and no newline,
 * written to each client that connects, which then sees end of stream.
 *
 * The endpoint is created eagerly. This is a @Context bean, so it is built at startup, and since only
 * one owner can hold the name, a second Broker in the same realm fails to start instead of silently
 * serving nothing.
 *
 * The port is the one the server actually bound, learned from ServerStartupEvent rather than parsed
 * back out of configuration, so a random test port publishes correctly too.
 */
@Context
public final class ConnectionInfoPublisher implements ApplicationEventListener<ServerStartupEvent> {

    private static final Logger log = LoggerFactory.getLogger(ConnectionInfoPublisher.class);

    private final Json json;
    private final Endpoint endpoint;
    private volatile boolean stopping;
    private Thread loop;

    public ConnectionInfoPublisher(@Value("${messagebus.realm:Default}") String realm, Json json) {
        String name = "MessageBus.Broker.ConnectionInfo." + realm.toUpperCase(Locale.ROOT);
        this.json = json;
        this.endpoint = Platform.isWindows() ? new NamedPipe(name) : new UnixSocket(name);
    }

    @Override
    public void onApplicationEvent(ServerStartupEvent event) {
        if (loop != null) return;

        byte[] payload = json.encode(new BrokerConnectionInfo(event.getSource().getPort())).bytes();
        loop = new Thread(() -> {
            while (!stopping) endpoint.serveOne(payload, this);
            endpoint.release();
        }, "messagebus-discovery");
        loop.setDaemon(true);
        loop.start();
        log.info("Publishing port {} on {}", event.getSource().getPort(), endpoint);
    }

    /** Stops the loop, which is parked waiting for a client: each endpoint knows how to wake it. */
    @PreDestroy
    void stop() {
        stopping = true;
        if (loop == null) endpoint.release();
        else endpoint.wake();
    }

    boolean stopping() {
        return stopping;
    }

    /** The platform's discovery transport: one client per serveOne, release once the loop ends. */
    private interface Endpoint {

        void serveOne(byte[] payload, ConnectionInfoPublisher owner);

        /** Unparks a loop blocked in serveOne, from the thread calling stop. */
        void wake();

        void release();

    }

    /**
     * A Windows named pipe, outbound-only, which is why clients must open it "r". The JDK has no
     * named-pipe server API, so this goes through JNA.
     */
    private static final class NamedPipe implements Endpoint {

        private final String path;
        private final WinNT.HANDLE pipe;

        NamedPipe(String name) {
            this.path = "\\\\.\\pipe\\" + name;
            this.pipe = Kernel32.INSTANCE.CreateNamedPipe(path, WinBase.PIPE_ACCESS_OUTBOUND, WinBase.PIPE_TYPE_BYTE | WinBase.PIPE_WAIT,
                    1, 512, 0, 0, null);
            if (WinBase.INVALID_HANDLE_VALUE.equals(pipe))
                throw new IllegalStateException("Cannot create discovery pipe " + path + " (Win32 error " + Kernel32.INSTANCE.GetLastError()
                        + "): is another Broker already running in this realm?");
        }

        /** Wait, write, flush (blocks until it is read), disconnect. */
        @Override
        public void serveOne(byte[] payload, ConnectionInfoPublisher owner) {
            Kernel32 kernel = Kernel32.INSTANCE;
            if (!kernel.ConnectNamedPipe(pipe, null) && kernel.GetLastError() != WinError.ERROR_PIPE_CONNECTED) {
                if (!owner.stopping()) log.warn("Discovery pipe {} failed to accept (Win32 error {})", path, kernel.GetLastError());
                return;
            }
            if (owner.stopping()) return;

            IntByReference written = new IntByReference();
            if (!kernel.WriteFile(pipe, payload, payload.length, written, null) || !kernel.FlushFileBuffers(pipe))
                log.warn("Discovery client on {} disconnected before reading (Win32 error {})", path, kernel.GetLastError());

            kernel.DisconnectNamedPipe(pipe);
        }

        /** ConnectNamedPipe cannot be cancelled from another thread, so connect to the pipe ourselves. */
        @Override
        public void wake() {
            try (RandomAccessFile wake = new RandomAccessFile(path, "r")) {
                wake.read();
            } catch (IOException ignored) {
                // Already disconnected or closing: either way the loop sees stopping on its next turn.
            }
        }

        @Override
        public void release() {
            Kernel32.INSTANCE.CloseHandle(pipe);
        }

        @Override
        public String toString() {
            return path;
        }

    }

    /**
     * A Unix domain socket at /tmp/{name}, natively supported since JDK 16. /tmp rather than $TMPDIR:
     * every client must compute the same path, the JDK ignores $TMPDIR on Linux, and macOS's per-user
     * $TMPDIR plus a TEST{uuid} realm overflows its 104-byte socket path limit.
     *
     * A Broker that died without unbinding leaves the socket file behind, and bind then fails even
     * though nobody is listening. So a failed bind probes the path: a connection that is accepted means
     * a live Broker holds the realm, a refused one means the file is stale and is replaced.
     */
    private static final class UnixSocket implements Endpoint {

        private final Path path;
        private final ServerSocketChannel server;

        UnixSocket(String name) {
            this.path = Path.of("/tmp", name);
            try {
                this.server = bind(path);
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot create discovery socket " + path, e);
            }
        }

        private static ServerSocketChannel bind(Path path) throws IOException {
            UnixDomainSocketAddress address = UnixDomainSocketAddress.of(path);
            ServerSocketChannel server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
            try {
                try {
                    server.bind(address);
                } catch (BindException inUse) {
                    if (isLive(address))
                        throw new IllegalStateException("Cannot create discovery socket " + path + ": another Broker is already running in this realm");
                    Files.deleteIfExists(path);
                    server.bind(address);
                }
                return server;
            } catch (IOException | RuntimeException e) {
                server.close();
                throw e;
            }
        }

        private static boolean isLive(UnixDomainSocketAddress address) throws IOException {
            try (SocketChannel probe = SocketChannel.open(address)) {
                return true;
            } catch (SocketException refused) {
                return false;
            }
        }

        @Override
        public void serveOne(byte[] payload, ConnectionInfoPublisher owner) {
            try (SocketChannel client = server.accept()) {
                ByteBuffer buffer = ByteBuffer.wrap(payload);
                while (buffer.hasRemaining()) client.write(buffer);
            } catch (IOException e) {
                if (!owner.stopping()) log.warn("Discovery socket {} failed to serve a client: {}", path, e.toString());
            }
        }

        /** Closing the channel wakes a blocked accept with AsynchronousCloseException. */
        @Override
        public void wake() {
            release();
        }

        /** Synchronized: stop and the loop's exit both release, and only the first may delete the file. */
        @Override
        public synchronized void release() {
            try {
                if (server.isOpen()) {
                    server.close();
                    Files.deleteIfExists(path);
                }
            } catch (IOException e) {
                log.warn("Could not remove discovery socket {}: {}", path, e.toString());
            }
        }

        @Override
        public String toString() {
            return path.toString();
        }

    }

}
