#!/bin/bash
#
# Runs a connector command in its own systemd user scope, capped at
# $WRAP_CPUS CPUs and $WRAP_MEMORY of memory with no swap, the production
# limits of one connector container. The scope sits under the slice
# $WRAP_SLICE, which outlives the command and so keeps its memory.peak,
# memory.events and cpu.stat readable afterwards.
#
# Usage: WRAP_SLICE=name.slice cgroup-wrap.sh <connector> [args...]

set -o nounset

: "${WRAP_SLICE:?WRAP_SLICE must name the slice}"

exec systemd-run --user --scope --quiet --slice="$WRAP_SLICE" \
  -p MemoryMax="${WRAP_MEMORY:-1G}" -p MemorySwapMax=0 \
  -p CPUQuota="$((${WRAP_CPUS:-2} * 100))%" \
  -- "$@"
