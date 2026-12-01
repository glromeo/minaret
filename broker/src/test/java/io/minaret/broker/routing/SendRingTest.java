package io.minaret.broker.routing;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The ring's bound (messagebus.send-queue-capacity): drop-oldest past it, lossless within it. */
class SendRingTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final BrokerMetrics metrics = new BrokerMetrics(registry);

    @Test
    void keepsTheNewestCapacityFramesOfABurstAndCountsTheRest() {
        EmbeddedChannel channel = new EmbeddedChannel();
        SendRing ring = new SendRing(channel, metrics, 4);

        // EmbeddedChannel runs the drain only when asked, so the whole burst is queued first.
        for (int i = 0; i < 10; i++) ring.enqueue(frame(i));
        channel.runPendingTasks();

        assertEquals(List.of(6, 7, 8, 9), written(channel));
        assertEquals(6, queueFullDrops());
    }

    @Test
    void aBurstWithinCapacityLosesNothing() {
        EmbeddedChannel channel = new EmbeddedChannel();
        SendRing ring = new SendRing(channel, metrics, 5000);

        for (int i = 0; i < 5000; i++) ring.enqueue(frame(i));

        assertEquals(5000, drainAll(channel, ring).size());
        assertEquals(0, queueFullDrops());
    }

    @Test
    void defaultsToTheDocumentedCapacity() {
        EmbeddedChannel channel = new EmbeddedChannel();
        SendRing ring = new SendRing(channel, metrics);

        for (int i = 0; i < SendRing.DEFAULT_CAPACITY + 1; i++) ring.enqueue(frame(i));

        assertEquals(SendRing.DEFAULT_CAPACITY, drainAll(channel, ring).size());
        assertEquals(1, queueFullDrops());
    }

    @Test
    void rejectsANonPositiveCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new SendRing(new EmbeddedChannel(), metrics, 0));
    }

    private static ByteBuf frame(int i) {
        return Unpooled.buffer(4).writeInt(i);
    }

    /**
     * Drains the ring as the socket would read it. The drain stops when the channel turns unwritable
     * (Netty's 64 KB high-water mark) and leaves the rest queued; Session re-arms it on the
     * writability change, which this loop stands in for.
     */
    private static List<Integer> drainAll(EmbeddedChannel channel, SendRing ring) {
        List<Integer> values = new ArrayList<>();
        do {
            ring.schedule();
            channel.runPendingTasks();
            values.addAll(written(channel));
        } while (ring.pending() > 0);
        return values;
    }

    private static List<Integer> written(EmbeddedChannel channel) {
        List<Integer> values = new ArrayList<>();
        ByteBuf out;
        while ((out = channel.readOutbound()) != null) {
            values.add(out.readInt());
            out.release();
        }
        return values;
    }

    private double queueFullDrops() {
        return registry.get("broker.messages.dropped").tag("reason", "queue-full").counter().count();
    }

}
