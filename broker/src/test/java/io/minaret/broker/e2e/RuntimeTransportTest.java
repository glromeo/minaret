package io.minaret.broker.e2e;

import io.minaret.messaging.Channels;
import io.minaret.messaging.ClientInfo;
import io.minaret.messaging.Destination;
import io.minaret.messaging.Header;
import io.minaret.messaging.Router;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import io.micronaut.test.support.TestPropertyProvider;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * runtime's real transport, WebSocketConnection, against the real Broker: the one place its send
 * queue runs, since runtime's own tests drive a FakeConnection.
 */
@MicronautTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RuntimeTransportTest implements TestPropertyProvider {

    private static final int THREADS = 8;
    private static final int PER_THREAD = 2_000;

    @Inject
    EmbeddedServer server;

    /** A send queue deep enough for the whole burst: this test is about the client, not drop-oldest. */
    @Override
    public Map<String, String> getProperties() {
        Map<String, String> properties = new HashMap<>(MessageRoutingTest.brokerProperties());
        properties.put("messagebus.send-queue-capacity", String.valueOf(THREADS * PER_THREAD));
        return properties;
    }

    private Router connect(String identity) {
        URI uri = URI.create("ws://localhost:" + server.getPort() + "/msgbus");
        return Channels.connect(uri, ClientInfo.create(identity + "-" + UUID.randomUUID())).orTimeout(10, TimeUnit.SECONDS).join().router();
    }

    @Test
    void sendsFromManyThreadsAtOnce_allArrive_andEachThreadsFramesArriveInItsOrder() throws Exception {
        Router sender = connect("sender");
        Router receiver = connect("receiver");

        int total = THREADS * PER_THREAD;
        ConcurrentLinkedQueue<String> arrived = new ConcurrentLinkedQueue<>();
        CountDownLatch allArrived = new CountDownLatch(total);
        receiver.handleMessage().add(message -> {
            if (!"burst".equals(message.header().type())) return;
            arrived.add(message.body().asText());
            allArrived.countDown();
        });

        Destination to = Destination.ofId(receiver.routeId());
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<Void>> sends = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < THREADS; t++) {
            int thread = t;
            List<CompletableFuture<Void>> mine = new ArrayList<>();
            Thread worker = new Thread(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                for (int i = 0; i < PER_THREAD; i++)
                    mine.add(sender.sendMessage(Header.of("burst", to), thread + ":" + i));
                synchronized (sends) {
                    sends.addAll(mine);
                }
            });
            threads.add(worker);
            worker.start();
        }

        start.countDown();
        for (Thread worker : threads) worker.join();
        synchronized (sends) {
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        }

        assertTrue(allArrived.await(30, TimeUnit.SECONDS), "arrived " + arrived.size() + " of " + total);

        int[] nextExpected = new int[THREADS];
        for (String frame : arrived) {
            int colon = frame.indexOf(':');
            int thread = Integer.parseInt(frame, 0, colon, 10);
            assertEquals(nextExpected[thread]++, Integer.parseInt(frame, colon + 1, frame.length(), 10), "thread " + thread + " out of order");
        }
        for (int count : nextExpected) assertEquals(PER_THREAD, count);

        sender.close();
        receiver.close();
    }

}
