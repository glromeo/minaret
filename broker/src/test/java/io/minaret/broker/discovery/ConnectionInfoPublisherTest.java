package io.minaret.broker.discovery;

import io.minaret.broker.wire.Json;
import io.minaret.discovery.BrokerDiscovery;
import io.micronaut.serde.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisabledOnOs(OS.WINDOWS)
class ConnectionInfoPublisherTest {

    /** A Broker that died without unbinding leaves its socket file; the next one must not be locked out. */
    @Test
    void aSocketFileLeftByADeadBroker_isReclaimed_andRemovedOnStop() throws Exception {
        String realm = "TEST" + UUID.randomUUID();
        Path path = Path.of(BrokerDiscovery.path(realm));
        try (ServerSocketChannel dead = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            dead.bind(UnixDomainSocketAddress.of(path));
        }
        assertTrue(Files.exists(path), "closing a Unix socket leaves its file behind");

        ConnectionInfoPublisher publisher = new ConnectionInfoPublisher(realm, new Json(ObjectMapper.getDefault()));
        publisher.stop();
        assertFalse(Files.exists(path), "stop removes the socket file");
    }

}
