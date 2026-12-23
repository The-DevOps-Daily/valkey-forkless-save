#!/usr/bin/env bash
# Stage 2 driver: every combination, REPS times, with the mode order flipped
# on every repetition so drift on the host does not favour one mode.
# usage: DATASETS="small lists-500k" OPS="bgsave sync" REPS=5 scripts/run_matrix.sh
set -uo pipefail
cd "$(dirname "$0")/.."
REPS="${REPS:-5}"
for ds in ${DATASETS:-small}; do
  for rep in $(seq 1 "$REPS"); do
    for op in ${OPS:-bgsave sync}; do
      if [ $((rep % 2)) = 1 ]; then order="fork forkless"; else order="forkless fork"; fi
      for mode in $order; do
        python3 scripts/run_one.py "$ds" "$op" "$mode" "$rep" || echo "FAILED $ds $op $mode $rep"
        sleep 3
      done
    done
  done
done
