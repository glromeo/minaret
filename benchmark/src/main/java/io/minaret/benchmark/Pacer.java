package io.minaret.benchmark;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntFunction;

/**
 * Holds the fanout publisher to `--publishRate` publishes per second (0: as fast as it can send).
 *
 * Publish `i` is due at `start + i / rate`, so a late publish doesn't push every later one back: the
 * schedule is open-loop, as a market-data feed is. No publish ack is awaited inside the loop:
 * awaiting each one would pace the publisher by the ack round trip, not by the rate.
 */
final class Pacer {

    private final long start;
    private final double nanosPerPublish;

    Pacer(long start, int rate) {
        this.start = start;
        this.nanosPerPublish = rate <= 0 ? 0 : 1e9 / rate;
    }

    void awaitSlot(int index) {
        if (nanosPerPublish == 0) return;
        long due = start + (long) (index * nanosPerPublish);
        long wait;
        while ((wait = due - System.nanoTime()) > 0) LockSupport.parkNanos(wait);
    }

    /**
     * Open-loop dispatch (`--dispatchRate`): issues `total` steps at `rate` per second from this one
     * thread, never waiting on a reply, and completes when every step has.
     *
     * Closed-loop dispatch (the default) always drives the system to its bottleneck, so two runs
     * with different bottlenecks are measured at different loads, and whatever saturates sets the
     * latency shape. At one fixed rate under both ceilings, the latencies compare.
     */
    static CompletableFuture<Void> openLoop(int total, int rate, IntFunction<CompletableFuture<?>> step) {
        Pacer pacer = new Pacer(System.nanoTime(), rate);
        CompletableFuture<?>[] steps = new CompletableFuture<?>[total];
        for (int i = 0; i < total; i++) {
            pacer.awaitSlot(i);
            steps[i] = step.apply(i);
        }
        return CompletableFuture.allOf(steps);
    }

}
