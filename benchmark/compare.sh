#!/usr/bin/env bash
# A/B comparison of two running brokers (a baseline build and a change, say) over one scenario matrix.
#
# Start both brokers first, each in its own realm and on its own port. Plain ws keeps TLS out of the
# numbers, and a send queue sized past the deepest burst below (5000 publishes) keeps fanout lossless:
#   cd broker && MESSAGEBUS_REALM=BENCH_A java -Xms2g -Xmx2g -Dmicronaut.server.ssl.enabled=false \
#     -Dmicronaut.server.port=5480 -Dmessagebus.send-queue-capacity=8192 \
#     -cp "target/classes;$(cat target/cp.txt)" io.minaret.broker.Application
# then:
#   A_PORT=5480 A_PID=<pid> B_PORT=5481 B_PID=<pid> ./compare.sh
# B_PORT/B_PID are optional: without them the matrix runs against A alone.
#
# Every scenario runs once per broker as a warm-up (into target/warmup.csv, discarded), then REPS times
# per broker, alternating, into target/compare-A.csv and target/compare-B.csv.
set -euo pipefail
cd "$(dirname "$0")"

: "${A_PORT:?}" "${A_PID:?}"
REPS="${REPS:-3}"

[ -f target/cp.txt ] || mvn -q -o dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes;$(cat target/cp.txt)"

# dispatch: 50k round trips, closed loop (throughput) then open loop at 5k/s (latency at equal load:
# closed-loop tails compare bottlenecks, see CLAUDE.md). fanout burst: 2000 unpaced publishes x 200
# subscribers (saturation). fanout paced: 100/s x 200 = 20k deliveries/s (latency when nothing is
# queueing). fanout overload: 1000/s x 200 = 200k deliveries/s offered.
# SCENARIO_LINES overrides the list, one scenario per line.
if [ -n "${SCENARIO_LINES:-}" ]; then mapfile -t SCENARIOS <<< "$SCENARIO_LINES"; else SCENARIOS=(
  "--mode=dispatch --clients=100 --providers=100 --messagesPerClient=500 --perClientInFlight=10"
  "--mode=dispatch --clients=100 --providers=100 --messagesPerClient=500 --dispatchRate=5000"
  "--mode=fanout --subscribers=200 --publishes=2000"
  "--mode=fanout --subscribers=200 --publishes=2000 --publishRate=100"
  "--mode=fanout --subscribers=200 --publishes=5000 --publishRate=1000"
); fi

SIDES=(A)
[ -n "${B_PORT:-}" ] && SIDES+=(B)

run() { # side results-file scenario...
  local side=$1 file=$2; shift 2
  local port pid
  port="${side}_PORT"; pid="${side}_PID"
  echo ">>> $side $*"
  BENCHMARK_RESULTS="$file" java -Xms2g -Xmx4g -cp "$CP" io.minaret.benchmark.Main \
      --port="${!port}" --tls=false --brokerPid="${!pid}" "$@" 2>&1 \
      | grep -E "^(Total|Throughput|Latency|Broker CPU)|WARN|SEVERE|Exception" || true
}

for scenario in "${SCENARIOS[@]}"; do
  for side in "${SIDES[@]}"; do run "$side" target/warmup.csv $scenario; done
  for ((i = 1; i <= REPS; i++)); do
    for side in "${SIDES[@]}"; do run "$side" "target/compare-$side.csv" $scenario; done
  done
done
echo "Results in target/compare-{${SIDES[*]}}.csv"
