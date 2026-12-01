# CLAUDE.md: benchmark

Load generator, run against a **live** broker: start `io.minaret.broker.Application` from the IDE
first, then `io.minaret.benchmark.Main` with `--name=value` arguments (all listed in `Options`). The
two modes measure different broker paths and are **not comparable**:

- `--mode=dispatch` (default): `--clients` clients pipeline `--perClientInFlight` requests each to
  random providers among `--providers`, through `Session.forwardToRoute`. It never touches a topic. Its
  "messages" are round trips. `--dispatchRate=<n>` issues them open-loop instead (see "Tails" below).
- `--mode=fanout`: one provider publishes `--publishes` messages on one topic to `--subscribers`,
  through `Session.handlePublish` and the topic's subscriber list. Its "messages" are deliveries. Never
  quote a fanout number without its `--subscribers`: at low counts the path is socket-bound and
  broker-side changes are invisible.

Results print to stdout and append a row to `BENCHMARK_RESULTS` (default `benchmark-results.csv` in the
working directory, gitignored). Columns: see `Report`. **Quote a throughput only with its `lost`**
(dispatch: requests with no reply within `--replyTimeout`; fanout: deliveries that never arrived): a
lossy run scores a throughput on what it kept.

## Fanout is open-loop

Publishes are never awaited inside the loop. `--publishRate=<n>` paces them (`Pacer`: publish *i* is
due at `start + i/rate`, so a late one doesn't shift the rest); 0, the default, is unpaced and measures
saturation. A loop that joined each publish would measure ack round trips, not fanout, and hide any
cost that only shows with publishes in flight, as the runtime's former per-request ack listeners did
(`runtime/CLAUDE.md`, "Request/reply correlation").

- Acks are checked *after* the timed window, given `--replyTimeout` for stragglers, since a delivery
  can land before its publish's ack. Then refused (completed exceptionally) and never-acked (still
  pending) are logged separately.
- **Lossless fanout needs the broker's send queue sized to the burst.** At the default
  `messagebus.send-queue-capacity` (1024) a burst deeper than that drops the oldest frames, at the
  subscribers (one frame per publish) and at the publisher (one ack per publish). For an unpaced burst
  of N publishes start the broker with a capacity above N (`-Dmessagebus.send-queue-capacity=8192`
  covers `compare.sh`'s 5000). The broker logs a WARN on each connection's first drop.

## Run control

- `--port=<n>` skips pipe discovery. `--tls=false` targets a broker started with
  `-Dmicronaut.server.ssl.enabled=false`, keeping TLS out of the numbers.
- `--brokerPid=<pid>` samples the broker's CPU through `ProcessHandle` at the edges of the timed window
  (`BrokerCpu`) and reports CPU-seconds, cores and µs/message. On a shared machine CPU per message is
  the most portable figure: it tracks the broker's own work even when the load generator saturates the
  box.
- `compare.sh` runs a scenario matrix against one broker or two (A/B), with a warm-up discarded to
  `target/warmup.csv`, then interleaved reps into `target/compare-{A,B}.csv`.

## Tails: closed loop vs open loop

Closed-loop dispatch (the default) drives the system to whatever saturates first. The mean is then
Little's law (in-flight ÷ throughput), and the bottleneck sets the shape of the tail. On one box that
bottleneck is usually the CPU shared with this process's hundreds of threads, and OS scheduling there
yields 0.5–2 s maxima that say nothing about the broker; at a fixed open-loop rate the broker's
steady-state max was 1–2 ms. **Compare tails only at one `--dispatchRate`** (`Pacer.openLoop`, one
pacing thread round-robin over the clients, never waiting on replies), under every side's ceiling.

- `--trace=<file>` (dispatch) writes one row per round trip, split at the provider's receipt into
  request and reply legs, with client and provider index (`Trace`). Clients and providers share this
  JVM's `nanoTime`, which is what makes the split valid. Off by default: the provider stamp is one map
  put per request.
- `tail-probe.sh <label> <args>` runs once with `typeperf` alongside and prints mean/max CPU and run
  queue length (Windows; on Linux watch `vmstat 1`'s `r` column). A run queue in the tens means the
  tail is scheduling, not the broker.

## What a run costs the machine

Every worker is a full client in this process, so the defaults (1000 + 1000) cost:
- 2000 `Router`s, each with its own dispatch thread. This is the runtime's design (in-order inbound per
  client), so the thread count is part of what's measured, not an artifact to engineer around.
- `--httpClients` `HttpClient`s (default: one per core), shared round-robin, each with one selector
  thread. `Connector` explains why neither one per worker nor one for all.
- A connect at `--connectConcurrency` (default 50), so thousands of TLS handshakes don't front-load a
  CPU spike unrelated to routing.

The benchmark shares the machine with the broker it measures, so its numbers are a floor for A/B
comparison on the same machine, not a capacity figure. Discard the first run (JIT warm-up on both
sides). Compare `min` latency as well as throughput: the least contended sample tracks the broker's
own per-message work more directly than p50, which send queueing dominates at scale.

## Identities

Each worker connects as `benchmark-<role>-<i>`. Distinct identities are required: the default is the
main class, shared by every worker, and the broker's newer-wins rule would leave one connected. The
broker never forgets a route (copy-on-write table, see `broker/CLAUDE.md`), but a rerun reuses the same
identities and so the same RouteIds, so repeated runs don't grow it.
