# valkey-forkless-save

Valkey 9.2 can take an RDB snapshot (BGSAVE) and serve a replica's full sync without `fork()`. This repo measures what that changes on one box: peak memory, copy-on-write growth, write latency during the operation, how long it takes, and what happens to writes that land on large keys.

Companion post: https://devops-daily.com/posts/valkey-forkless-save-measured

## Run it

On a fresh Ubuntu 24.04 x86_64 box with 4 vCPUs and 8 GB of RAM, as root, from the repo root:

```bash
./scripts/setup.sh             # Docker, Go, pinned Valkey 9.2.2 image, builds loadgen, results/environment.txt
./scripts/run_all.sh           # builds the datasets, then every run and probe the post quotes (about 50 minutes)
python3 scripts/summarize.py   # results/summary.{json,md} and results/runs.csv
```

Every server binds to 127.0.0.1 and runs with `--network host`; nothing listens on a public interface. Working files go to `/srv/vk` (about 4 GB of RDB files plus ~50 MB of raw latency per run). Delete it when you are done. The scripts only remove containers they named (`vk-primary`, `vk-replica`, `vk-build`, `vk-probe`); they never prune.

## What is in here

| Path | What it does |
|---|---|
| `config.json` | The datasets, the write load and the timing of each run. |
| `scripts/vk.py` | Pinned image digest, CPU and memory layout, a small RESP client, the cgroup memory reads and the code stamp. |
| `scripts/build_datasets.py` | Stage 1. Seeded datasets saved once as RDB files: `small` (9M string keys, 64-byte values, ~0.96 GB `used_memory`) and `lists-5k`, `lists-50k`, `lists-500k` (the same ~0.9 GB as 3,200, 320 or 32 lists). |
| `loadgen/` | Open-loop write generator in Go. Every connection sends on a fixed schedule and every request's latency is measured from its scheduled time, so a server stall counts against every request that should have gone out during it. Also records service time (from the actual send). |
| `scripts/run_one.py` | Stage 2. One run: a fresh primary from the dataset, the write load, 8 s of baseline, then `BGSAVE` or an empty replica's `REPLICAOF`, polled every 20 ms until done, then 5 s more. Checks the result: `valkey-check-rdb` on the snapshot, `DEBUG DIGEST` of primary and replica after a sync. |
| `scripts/run_matrix.sh` | Runs every combination, with the fork/forkless order flipped on every repetition. |
| `scripts/probe_wait.py` | Stage 4. Closed-loop probe: 1 to 8 connections write to random lists back to back during a forkless BGSAVE, recording every write's wait. |
| `scripts/analyze.py` | Stage 3. Latency percentiles per window and 250 ms time series from the raw files (run on the box that ran the tests). |
| `scripts/summarize.py` | Stage 5. Aggregates. Refuses mixed code stamps, failed runs, failed data checks, and runs that did not use the save method they were meant to (checked in `INFO` and the server log). |
| `results/` | Everything the post quotes. |

## Setup

- `fork` runs use stock settings: `forkless-infrastructure-enabled no`, `forkless-policy require-fork`.
- `forkless` runs: `forkless-infrastructure-enabled yes` (startup only) and `forkless-policy prefer-forkless`.
- Both: `save ""`, `appendonly no`, `repl-diskless-sync yes` (default), `repl-diskless-sync-delay 0` (default is 5 s, which would add 5 s to every sync), `rdbcompression yes`, `vm.overcommit_memory=1` on the host.
- The primary is pinned to cores 0-1 with a 5 GB memory limit, the replica to core 2 with 3 GB, the load generator and the driver to core 3.
- Memory is the primary container's cgroup `anon` bytes, sampled every 20 ms. It counts the forked child's copied pages and not the page cache from writing the RDB file.

## Results

See `results/summary.md`. Per-run files are in `results/runs/<run>/` (`meta.json` with every INFO snapshot, `samples.csv`, `analysis.json`, server logs) and `results/probe/`.

## License

MIT
