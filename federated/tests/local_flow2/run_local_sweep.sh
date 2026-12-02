#!/bin/bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Small local sweep with the same directory layout as run_experiment2_v2.sh,
# so experiment_2_v2_results.py can be exercised without a cluster.
# Usage: ./run_local_sweep.sh OUT "runs" "policies" "rates" DURATION
set -euo pipefail
OUT=$1; RUNS=${2:-2}; POLS=${3:-"priority drr_bounded"}; RATES=${4:-"10 25"}; D=${5:-30}
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
B="0:4,1:4,2:4,3:4"
for run in $(seq 1 "$RUNS"); do for pol in $POLS; do for r in $RATES; do
  case $pol in
    priority) P=priority; X="";;
    fifo) P=fifo; X="";;
    drr) P=drr; X="";;
    priority_bounded) P=priority; X="--tenant-bounds $B";;
    drr_bounded) P=drr; X="--tenant-bounds $B";;
  esac
  Q=8; [[ $pol == *_bounded ]] && Q=0
  dir="$OUT/run$run/rate${r}_queue${Q}_${pol}_n4"
  "$HERE/run_local.sh" "$dir" --rate "$r" --queue "$Q" --policy "$P" --duration "$D" \
      --dtm-extra "$X" --client-extra "--load-model open --seed $((run*1000)) --drain 5" >/dev/null 2>&1
  echo "done $dir"
done; done; done
