#!/usr/bin/env bash
# One benchmark run with machine CPU sampled alongside: prints the report plus mean/max CPU% and
# mean/max processor queue length (runnable threads waiting for a core) over the run.
# Windows-only (typeperf); on Linux watch `vmstat 1` alongside instead (the r column is the run queue).
# usage: tail-probe.sh <label> <benchmark args...>
set -euo pipefail
cd "$(dirname "$0")"
label=$1; shift
[ -f target/cp.txt ] || mvn -q -o dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes;$(cat target/cp.txt)"
perf="target/perf-$label.csv"

typeperf "\Processor(_Total)\% Processor Time" "\System\Processor Queue Length" -si 1 -sc 120 > "$perf" 2>&1 &
tp=$!
BENCHMARK_RESULTS=target/tail.csv java -Xms2g -Xmx4g -cp "$CP" io.minaret.benchmark.Main "$@" 2>&1 \
    | grep -E "^(Throughput|Latency|Broker)" | sed "s/^/[$label] /"
kill $tp 2>/dev/null || true
# Rows while the box was busy (> 30% CPU) are the run; idle rows before and after are setup and teardown.
tr -d '"' < "$perf" | awk -F, -v l="$label" 'NR>2 && $2+0>30 {n++; c+=$2; q+=$3; if ($2>mc) mc=$2; if ($3>mq) mq=$3}
    END {if (n) printf "[%s] CPU mean %.0f%% max %.0f%%, run queue mean %.0f max %.0f (%d samples)\n", l, c/n, mc, q/n, mq, n}'
