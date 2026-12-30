#!/bin/sh
# jolt-exec test runner: start the in-guest exec daemon, run the client tests,
# stop the daemon. Mirrors .github/workflows/ci.yml but runs the daemon as a
# jolt process (jolt run -m) rather than a compiled binary, so it needs no
# static build step.
set -e
export PATH="$HOME/.local/bin:$PATH"
jolt run -m jolt.exec.daemon 8787 &
DAEMON_PID=$!
trap 'kill "$DAEMON_PID" 2>/dev/null || true' EXIT
sleep 2
jolt run test/client_test.clj
jolt run test/latency_test.clj
jolt run test/stream_test.clj
