#!/usr/bin/env bash
# The exact set of runs behind the README results table. Takes roughly 45 minutes.
set -euo pipefail
cd "$(dirname "$0")/.."

run() { env "$@" python3 scripts/bench.py; }

# Main comparison at the default 1s refresh.
for s in push-full push-partial pull-full pull-lanes; do
  run STRATEGY="$s" REFRESH=1s REPLICATION=SEGMENT
done

# Refresh interval.
for s in push-full push-partial pull-full pull-lanes; do
  run STRATEGY="$s" REFRESH=200ms REPLICATION=SEGMENT
done
for s in push-full pull-full; do
  run STRATEGY="$s" REFRESH=5s REPLICATION=SEGMENT
done

# Document replication (pull indices need all_active for this; see ADR 3 and ADR 5).
for s in push-full pull-full; do
  run STRATEGY="$s" REFRESH=1s REPLICATION=DOCUMENT
done
