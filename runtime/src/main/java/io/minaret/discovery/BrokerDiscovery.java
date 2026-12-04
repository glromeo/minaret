package io.minaret.discovery;

import io.minaret.util.Json;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.SocketException;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.util.Arrays;
import java.util.Locale;

/**
 * Finds the Broker by reading the connection info it publishes on a realm-scoped endpoint: a named pipe
 * on Windows, a Unix domain socket in /tmp elsewhere. Either way the Broker writes {"port":N} and the
 * stream ends, so reading to end of stream is the whole protocol.
 *
 * The name is realm-scoped so several realms can coexist on one machine without colliding on a single
 * well-known name. Uppercasing matches the Broker's publisher exactly; no other normalization is
 * applied, so the two sides must agree on the realm value case-insensitively.
 */
public final class BrokerDiscovery {

    private static final String PIPE_NAME_PREFIX = "MessageBus.Broker.ConnectionInfo";
    private static final boolean WINDOWS = System.getProperty("os.name", "").startsWith("Windows");

    private BrokerDiscovery() {
    }

    public static String pipeName(String realm) {
        return PIPE_NAME_PREFIX + "." + realm.toUpperCase(Locale.ROOT);
    }

    /** Where the Broker publishes: /tmp, not $TMPDIR, so every client and the Broker agree on it. */
    public static String path(String realm) {
        return WINDOWS ? "\\\\.\\pipe\\" + pipeName(realm) : "/tmp/" + pipeName(realm);
    }

    public static BrokerConnectionInfo discover() throws IOException {
        return discover(Realm.resolve());
    }

    /** Reads the Broker's published connection info, or throws if no Broker is publishing in this realm. */
    public static BrokerConnectionInfo discover(String realm) throws IOException {
        String path = path(realm);
        byte[] payload;
        try {
            payload = WINDOWS ? readPipe(path) : readSocket(path);
        } catch (FileNotFoundException | NoSuchFileException | SocketException e) {
            throw new IOException(
                    "No Broker found in realm '" + realm + "' (" + path + "). "
                            + "Start the Broker, or pass an explicit Broker URI.", e
            );
        }
        if (payload.length == 0) throw new IOException("Broker published no connection info on " + path);

        return Json.parse(new String(payload, StandardCharsets.UTF_8), BrokerConnectionInfo.class);
    }

    /**
     * Opened read-only, and it must be: the Broker creates the pipe outbound-only, so asking for write
     * access fails with "Access is denied" even though the pipe is right there, a failure that reads
     * like the Broker is missing when in fact it is running.
     */
    private static byte[] readPipe(String path) throws IOException {
        try (RandomAccessFile pipe = new RandomAccessFile(path, "r")) {
            byte[] buffer = new byte[512];
            int read = pipe.read(buffer);
            return read <= 0 ? new byte[0] : Arrays.copyOf(buffer, read);
        }
    }

    private static byte[] readSocket(String path) throws IOException {
        try (SocketChannel socket = SocketChannel.open(UnixDomainSocketAddress.of(path))) {
            return Channels.newInputStream(socket).readAllBytes();
        }
    }

}
