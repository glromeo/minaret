package io.minaret.benchmark;

import java.time.Duration;
import java.util.Optional;

/**
 * The broker process's cumulative CPU time, sampled at the edges of the timed window when
 * `--brokerPid` names it.
 *
 * Throughput on a shared machine is a floor (see Main); CPU spent per message is the broker's own
 * efficiency, and stays comparable when the load generator is what saturates the box. Read through
 * ProcessHandle, so it needs no agent in the broker.
 */
final class BrokerCpu {

    private BrokerCpu() {
    }

    /** Nanoseconds of CPU the broker has used so far, or -1 with no `--brokerPid` or no access to it. */
    static long sample(Options options) {
        if (options.brokerPid() <= 0) return -1;
        Optional<ProcessHandle> process = ProcessHandle.of(options.brokerPid());
        return process.flatMap(p -> p.info().totalCpuDuration()).map(Duration::toNanos).orElse(-1L);
    }

    /** CPU used between two samples, or null when either is unknown. */
    static Duration between(long before, long after) {
        return before < 0 || after < 0 ? null : Duration.ofNanos(after - before);
    }

}
