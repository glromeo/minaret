package io.minaret.broker.routing;

import io.minaret.broker.contract.Contract.BrokerAck;
import io.minaret.broker.wire.Json;
import io.micronaut.context.annotation.Value;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.util.concurrent.GlobalEventExecutor;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;

/**
 * Everything a Session shares with every other session. WebSocketUpgrade builds one Session per
 * connection from it.
 *
 * It also holds every open /msgbus socket in sockets, for shutdown. A WebSocket connection never
 * completes as an HTTP request would, and its pipeline no longer contains the Micronaut handlers
 * graceful shutdown waits on. Closing the sockets here is what lets the Broker stop promptly.
 */
@Singleton
public final class Broker {

    final ConnectionRegistry connections;
    final ChannelRegistry channels;
    final EventRegistry events;
    final IdentityRegistry identities;
    final Json json;
    final BrokerMetrics metrics;
    final ChannelGroup sockets = new DefaultChannelGroup("msgbus", GlobalEventExecutor.INSTANCE);

    /**
     * BrokerAck.OK, encoded once. Session.handlePublish acks every publish, so encoding
     * it per frame would put a serde pass on the fanout path. AllocationTest's fanout case pins
     * that it stays off.
     */
    final Json.Encoded okAck;

    /** Each connection's SendRing bound, messagebus.send-queue-capacity (see SendRing on sizing it). */
    final int sendQueueCapacity;

    public Broker(ConnectionRegistry connections, ChannelRegistry channels, EventRegistry events, IdentityRegistry identities, Json json, BrokerMetrics metrics) {
        this(connections, channels, events, identities, json, metrics, SendRing.DEFAULT_CAPACITY);
    }

    @Inject
    public Broker(ConnectionRegistry connections, ChannelRegistry channels, EventRegistry events, IdentityRegistry identities, Json json, BrokerMetrics metrics,
                  @Value("${messagebus.send-queue-capacity:" + SendRing.DEFAULT_CAPACITY + "}") int sendQueueCapacity) {
        if (sendQueueCapacity <= 0) throw new IllegalArgumentException("messagebus.send-queue-capacity must be positive: " + sendQueueCapacity);
        this.connections = connections;
        this.channels = channels;
        this.events = events;
        this.identities = identities;
        this.json = json;
        this.metrics = metrics;
        this.okAck = json.encode(BrokerAck.OK);
        this.sendQueueCapacity = sendQueueCapacity;
    }

    public Session newSession() {
        return new Session(this);
    }

    @PreDestroy
    void closeSockets() {
        sockets.close().awaitUninterruptibly();
    }

}
