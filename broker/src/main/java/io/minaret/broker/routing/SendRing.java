package io.minaret.broker.routing;

import io.minaret.broker.contract.CloseCodes;
import io.minaret.broker.routing.BrokerMetrics.Drop;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.util.internal.PlatformDependent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Queue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One connection's outbound half. Every frame for this socket goes
 * through it: the session's own acks, and every other session's forwards and fanouts.
 *
 * Any thread may enqueue, without locking: an MPSC queue plus one long-lived drain task. The first
 * enqueue after an idle period submits the task to the channel's event loop, so a burst costs one
 * execute and no per-frame lambda. The drain writes everything with the void promise and flushes
 * once.
 *
 * A slow consumer stays a local problem. A producer never touches the socket, and the
 * backlog is bounded at capacity (messagebus.send-queue-capacity, default DEFAULT_CAPACITY) with
 * drop-oldest, so a consumer that stops reading sheds its own backlog. The bound counts frames still
 * in this queue. Netty's outbound buffer, gated by channel writability, holds the frames already
 * handed to the socket.
 *
 * Size the capacity to the deepest burst one connection must absorb without loss: a subscriber gets
 * one frame per publish on its topics, a publisher one ack per publish. A fanout frame is a
 * retainedDuplicate of one shared buffer, so a deep backlog of fanout costs a view per frame, not a
 * copy of the payload. The first drop on a connection is logged, so a lossy configuration shows up.
 *
 * Ownership of each buffer passes to the ring on enqueue. The ring releases it by writing it
 * (Netty releases after the write), by dropping it, or by discarding it once the channel is gone.
 */
final class SendRing {

    private static final Logger log = LoggerFactory.getLogger(SendRing.class);

    static final int DEFAULT_CAPACITY = 1024;

    /** Built once per ring and resubmitted for every burst, so scheduling allocates nothing. */
    private final Runnable drain = this::drain;

    private final Channel channel;
    private final BrokerMetrics metrics;
    private final int capacity;
    /** Netty's JCTools MPSC queue, whose size() is two index reads, so it is the backlog count too. */
    private final Queue<ByteBuf> queue = PlatformDependent.newMpscQueue();
    private final AtomicBoolean scheduled = new AtomicBoolean();

    private volatile boolean closing;
    private volatile String closeReason;
    private boolean closeSent;
    /** Event-loop confined. */
    private boolean dropLogged;

    SendRing(Channel channel, BrokerMetrics metrics) {
        this(channel, metrics, DEFAULT_CAPACITY);
    }

    SendRing(Channel channel, BrokerMetrics metrics, int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("send queue capacity must be positive: " + capacity);
        this.channel = channel;
        this.metrics = metrics;
        this.capacity = capacity;
    }

    /** Takes ownership of frame, a finished socket buffer from FrameWriter. */
    void enqueue(ByteBuf frame) {
        if (closing) {
            frame.release();
            metrics.dropped(Drop.QUEUE_CLOSED);
            return;
        }

        queue.offer(frame);
        schedule();
    }

    /**
     * Writes what is queued, then closes the socket as superseded (4001) with reason. Further
     * enqueues are dropped: drain, then close.
     */
    void close(String reason) {
        closeReason = reason;
        closing = true;
        schedule();
    }

    /**
     * Re-arms the drain. Also called from Session on writability changes and on teardown.
     *
     * Reads before it CASes: during a fanout every producer lands here while the drain is already
     * pending, and a plain read keeps the flag's cache line shared instead of bouncing it between
     * cores on a failing CAS.
     */
    void schedule() {
        if (!scheduled.get() && scheduled.compareAndSet(false, true)) channel.eventLoop().execute(drain);
    }

    /** Always runs on the channel's event loop, submitted only by schedule. */
    private void drain() {
        scheduled.set(false);

        if (!channel.isActive()) {
            discard(Drop.SEND_FAILED);
            return;
        }

        int excess = queue.size() - capacity;
        if (excess > 0 && !dropLogged) {
            dropLogged = true;
            log.warn("Send queue for {} over capacity {}: dropping its {} oldest frames (logged once per connection; "
                    + "raise messagebus.send-queue-capacity if this consumer must not lose frames)", channel.remoteAddress(), capacity, excess);
        }
        for (; excess > 0; excess--) {
            ByteBuf oldest = queue.poll();
            if (oldest == null) break;
            oldest.release();
            metrics.dropped(Drop.QUEUE_FULL);
        }

        boolean wrote = false;
        ByteBuf frame;
        while (channel.isWritable() && (frame = queue.poll()) != null) {
            channel.write(frame, channel.voidPromise());
            wrote = true;
        }
        if (wrote) channel.flush();

        if (closing && !closeSent && queue.isEmpty()) {
            closeSent = true;
            channel.writeAndFlush(new CloseWebSocketFrame(CloseCodes.SUPERSEDED, closeReason))
                    .addListener(ChannelFutureListener.CLOSE);
        }
    }

    /** Frames enqueued but not yet handed to the channel. Test seam, the counterpart of WaitForIdleAsync. */
    int pending() {
        return queue.size();
    }

    private void discard(Drop reason) {
        ByteBuf frame;
        while ((frame = queue.poll()) != null) {
            frame.release();
            metrics.dropped(reason);
        }
    }

}
