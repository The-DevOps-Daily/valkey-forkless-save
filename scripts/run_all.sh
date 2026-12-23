#!/usr/bin/env bash
# Everything the post quotes, in the order we ran it (about 50 minutes on a
# 4-vCPU box). Logs to results/run_all.log.
set -uo pipefail
cd "$(dirname "$0")/.."
exec > >(tee -a results/run_all.log) 2>&1
echo "start $(date -u +%FT%TZ) stamp $(python3 -c 'import sys; sys.path.insert(0,"scripts"); import vk; print(vk.stamp())')"
python3 scripts/build_datasets.py
# A. 9M small strings: BGSAVE and full sync, fork vs forkless, 5 repetitions
DATASETS=small OPS="bgsave sync" REPS=5 scripts/run_matrix.sh
# B. large keys: the same 0.9 GB as 3,200 / 320 / 32 lists, 3 repetitions
DATASETS="lists-5k lists-50k lists-500k" OPS=bgsave REPS=3 scripts/run_matrix.sh
DATASETS=lists-5k OPS=sync REPS=3 scripts/run_matrix.sh
# C. closed-loop probe: how long single writes wait, by number of writers
for rep in 1 2 3; do
  for c in 1 2 4 8; do python3 scripts/probe_wait.py lists-5k forkless "$c" "$rep"; done
  python3 scripts/probe_wait.py lists-5k fork 8 "$rep"
  python3 scripts/probe_wait.py small forkless 8 "$rep"
done
python3 scripts/analyze.py
echo "end $(date -u +%FT%TZ)"
