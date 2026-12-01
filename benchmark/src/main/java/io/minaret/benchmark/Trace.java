package io.minaret.benchmark;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-request timeline for a dispatch run (`--trace=<file>`), to see where a slow round trip waited.
 *
 * Clients and providers live in this one JVM, so their nanoTime readings share a clock: the provider
 * stamps when its handler saw a request, which splits each round trip into the request leg (client
 * send, broker, provider socket and dispatch thread) and the reply leg (provider send, broker, client
 * socket and dispatch thread). With the client and provider index and the send time, a tail can be
 * pinned to a moment (a pause: every leg slow at once), a provider, a client or a leg.
 *
 * Off by default: the provider stamp is one map put per request, which a normal run should not pay.
 */
final class Trace {

    private final long origin = System.nanoTime();
    private final ConcurrentHashMap<UUID, Long> providerSeen = new ConcurrentHashMap<>();

    private long[] sent;
    private long[] seen;
    private long[] received;
    private int[] clients;
    private int[] providers;
    private int count;

    Trace(int expected) {
        int capacity = Math.max(16, expected);
        sent = new long[capacity];
        seen = new long[capacity];
        received = new long[capacity];
        clients = new int[capacity];
        providers = new int[capacity];
    }

    /** Called by the provider's handler, on its dispatch thread, when a request reaches it. */
    void providerSaw(UUID id) {
        providerSeen.put(id, System.nanoTime());
    }

    /** Called once a reply has been matched to its request. */
    void completed(UUID id, long sentAt, long receivedAt, int client, int provider) {
        Long providerAt = providerSeen.remove(id);
        synchronized (this) {
            if (count == sent.length) grow();
            sent[count] = sentAt;
            seen[count] = providerAt == null ? -1 : providerAt;
            received[count] = receivedAt;
            clients[count] = client;
            providers[count] = provider;
            count++;
        }
    }

    private void grow() {
        int capacity = sent.length * 2;
        sent = Arrays.copyOf(sent, capacity);
        seen = Arrays.copyOf(seen, capacity);
        received = Arrays.copyOf(received, capacity);
        clients = Arrays.copyOf(clients, capacity);
        providers = Arrays.copyOf(providers, capacity);
    }

    /** One row per round trip: times in ms, sentMs from the trace's creation. */
    synchronized void write(Path path) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) Files.createDirectories(parent);

        try (BufferedWriter out = Files.newBufferedWriter(path)) {
            out.write("sentMs,requestLegMs,replyLegMs,totalMs,client,provider");
            out.newLine();
            for (int i = 0; i < count; i++) {
                double total = (received[i] - sent[i]) / 1e6;
                double request = seen[i] < 0 ? -1 : (seen[i] - sent[i]) / 1e6;
                double reply = seen[i] < 0 ? -1 : (received[i] - seen[i]) / 1e6;
                out.write(String.format(Locale.ROOT, "%.3f,%.3f,%.3f,%.3f,%d,%d",
                        (sent[i] - origin) / 1e6, request, reply, total, clients[i], providers[i]));
                out.newLine();
            }
        }
    }

}
