# valkey-forkless-save

Valkey 9.2 can take an RDB snapshot (BGSAVE) and serve a replica's full sync without `fork()`. This repo measures what that changes on one box: peak memory, copy-on-write growth, write latency during the operation, how long it takes, and what happens to writes that land on large keys.

Companion post: https://devops-daily.com/posts/valkey-forkless-save-measured

## Run it

On a fresh Ubuntu 24.04 x86_64 box with 4 vCPUs, 8 GB of RAM and at least 9 GB free under `/srv/vk`, as root, from the repo root:

```bash
./scripts/setup.sh             # Docker, Go, pinned Valkey 9.2.2 image, builds loadgen, results/environment.txt
./scripts/run_all.sh           # builds the datasets, then every run and probe the post quotes (about 45 minutes; ours took 42)
python3 scripts/summarize.py   # results/summary.{json,md} and results/runs.csv
```

Every server binds to 127.0.0.1 and runs with `--network host`; nothing listens on a public interface. Working files go to `/srv/vk` (3.4 GB of RDB files plus about 315 MB of raw latency for the full set; each run refuses to start with less than 4 GB free). Delete it when you are done. The scripts only remove containers they named (`vk-primary`, `vk-replica`, `vk-build`, `vk-probe`); they never prune.

## What is in here

| Path | What it does |
|---|---|
| `config.json` | The datasets, the write load and the timing of each run. |
| `scripts/vk.py` | Pinned image digest, CPU and memory layout, a small RESP client, the cgroup memory reads and the code stamp. |
| `scripts/build_datasets.py` | Stage 1. Seeded datasets saved once as RDB files: `small` (9M string keys, 64-byte values, 962 MiB `used_memory`) and `lists-5k`, `lists-50k`, `lists-500k` (the same ~0.9 GB as 3,200, 320 or 32 lists). |
| `loadgen/` | Open-loop write generator in Go. Every connection sends on a fixed schedule and every request's latency is measured from its scheduled time, so a server stall counts against every request that should have gone out during it. Also records service time (from the actual send). |
| `scripts/run_one.py` | Stage 2. One run: a fresh primary from the dataset, the write load, 8 s of warm-up (the last 6 s are the baseline window), then `BGSAVE` or an empty replica's `REPLICAOF`, polled every 20 ms until done, then 5 s more. Checks the result: `valkey-check-rdb` on the snapshot, `DEBUG DIGEST` of primary and replica after a sync. |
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
- Memory is the primary container's cgroup `anon` bytes, sampled every 20 ms. We do not use `memory.peak`: it also counts page cache, and its peak in every run (1,656 MiB) came from loading the RDB at startup, before the measurement. It counts the forked child's copied pages and not the page cache from writing the RDB file. `peak_anon_mb` covers the operation until 0.5 s after the primary's part ended; for a sync, `peak_anon_to_replica_ready_mb` runs until the replica has loaded the data.
- Latency: `latency` is from each request's scheduled send time, `service` from the actual send to the reply. `run_matrix.sh` logs a failed run and carries on; `summarize.py` refuses to aggregate if any run failed or is missing its checks.
- The probe (`probe_wait.py`) times each command from send to reply in Python threads. Its writers start after `BGSAVE` returns, so the fork control does not include the fork pause. A writer thread that crashed would print a traceback to `results/run_all.log`; there are none.

## Results

See `results/summary.md`. Per-run files are in `results/runs/<run>/` (`meta.json` with the INFO snapshots before and after, `samples.csv`, `analysis.json`, server logs) and `results/probe/`.

In the probe files, `repeat_key_writes` and `repeat_key_max_wait_ms` order writes by completion time, so they do not show whether a key had already been saved when a write was sent. The post does not use them.

## License

MIT
