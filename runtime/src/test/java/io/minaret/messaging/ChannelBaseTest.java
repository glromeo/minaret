package io.minaret.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import io.minaret.messaging.ControlBodies.BrokerAck;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The handle's correlators: acks and call replies are resolved from pendingAcks and pendingCalls by
 * replyTo, under the same rules the per-request listeners they replaced applied.
 */
class ChannelBaseTest {

    private static final int TIMEOUT_MS = 5000;
    private static final String VERB = "test.request";
    private static final String ACK = "test.requested";

    private static ChannelProvider provider(FakeConnection connection, Router router) throws Exception {
        router.connectTo(ClientInfo.create(), connection).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        ChannelProvider provider = ChannelProvider.create(router, "CORRELATION").get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        connection.clearSent();
        return provider;
    }

    @Test
    void concurrentRequestsOfOneAckType_eachCompleteWithTheirOwnAck() throws Exception {
        FakeConnection connection = new FakeConnection();

        try (Router router = new Router(() -> connection)) {
            ChannelProvider handle = provider(connection, router);

            CompletableFuture<BrokerAck> first = handle.requestAck(VERB, "first", ACK);
            CompletableFuture<BrokerAck> second = handle.requestAck(VERB, "second", ACK);
            List<FakeConnection.Sent> sent = connection.sent();

            // Answered in reverse, so arrival order cannot stand in for correlation.
            raiseAck(connection, ACK, sent.get(1).header().replyTo(), "second");
            raiseAck(connection, ACK, sent.get(0).header().replyTo(), "first");

            assertEquals("first", first.get(TIMEOUT_MS, TimeUnit.MILLISECONDS).error());
            assertEquals("second", second.get(TIMEOUT_MS, TimeUnit.MILLISECONDS).error());
        }
    }

    @Test
    void anAckOfTheWrongType_isNotConsumed_andStillReachesOtherSubscribers() throws Exception {
        FakeConnection connection = new FakeConnection();

        try (Router router = new Router(() -> connection)) {
            ChannelProvider handle = provider(connection, router);
            List<String> seen = new ArrayList<>();
            router.handleMessage().add(message -> seen.add(message.header().type()));

            CompletableFuture<BrokerAck> pending = handle.requestAck(VERB, "body", ACK);
            UUID correlationId = connection.sent().get(0).header().replyTo();

            raiseAck(connection, "test.other", correlationId, "wrong");
            assertThrows(TimeoutException.class, () -> pending.get(100, TimeUnit.MILLISECONDS));

            raiseAck(connection, ACK, correlationId, "right");
            assertEquals("right", pending.get(TIMEOUT_MS, TimeUnit.MILLISECONDS).error());
            assertEquals(List.of("test.other", ACK), seen, "a correlated frame must not be swallowed by its request");
        }
    }

    /**
     * The request and its reply share the verb and the correlation id, so only origin tells them apart.
     */
    @Test
    void call_ignoresItsOwnLoopedBackRequest_andCompletesOnTheProvidersReply() throws Exception {
        FakeConnection connection = new FakeConnection();

        try (Router router = new Router(() -> connection)) {
            provider(connection, router);
            ChannelClient client = ChannelClient.create(router, "CORRELATION").get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            connection.clearSent();

            CompletableFuture<JsonNode> reply = client.call("echo", "ping");
            Header request = connection.sent().get(0).header();

            connection.raise(request, "ping");
            assertThrows(TimeoutException.class, () -> reply.get(100, TimeUnit.MILLISECONDS));

            connection.raise(Header.of(Verbs.DISPATCH, request.to(), request.replyTo()).withFrom(UUID.randomUUID()), "pong");
            assertEquals("pong", reply.get(TIMEOUT_MS, TimeUnit.MILLISECONDS).asText());
        }
    }

    /**
     * A publisher that does not wait for each ack before the next publish: every ack must come back,
     * and matching them must not degrade with the number outstanding.
     */
    @Test
    void anOpenLoopPublishBurst_completesEveryAck() throws Exception {
        FakeConnection connection = new FakeConnection();

        try (Router router = new Router(() -> connection)) {
            ChannelProvider handle = provider(connection, router);

            CompletableFuture<?>[] acks = new CompletableFuture<?>[5000];
            for (int i = 0; i < acks.length; i++) acks[i] = handle.publish("ticks", i);

            CompletableFuture.allOf(acks).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            for (CompletableFuture<?> ack : acks) assertFalse(ack.isCompletedExceptionally());
        }
    }

    private static void raiseAck(FakeConnection connection, String type, UUID replyTo, String marker) {
        connection.raise(Header.of(type, Destination.EMPTY, replyTo), new BrokerAck(true, marker, null, null, null, null));
    }

}
