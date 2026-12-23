#!/usr/bin/env python3
"""Stage 3: per-run latency and memory from the raw files.

Reads results/runs/<run>/{meta.json,samples.csv} and $VK_WORK/raw/<run>/lat.bin,
writes results/runs/<run>/analysis.json. Run it on the box that did the runs
(the raw latency files are ~50 MB each and are not committed).

Windows, by the time a request was scheduled:
  baseline  the 6 s before the operation started
  during    operation start to the end of the primary's part (BGSAVE done, or
            the replica marked online on the primary)
  first_1s  the first second of the operation (where a fork pause lands)

Memory peaks cover the operation start to 0.5 s after the primary's part
ended; for a sync, *_to_replica_ready also covers the time until the replica
had loaded the data.
"""
import array
import math
import csv
import glob
import json
import os
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vk  # noqa: E402

BUCKET_NS = 250_000_000


def pct(sorted_vals, q):
    if not sorted_vals:
        return None
    i = min(len(sorted_vals) - 1, max(0, math.ceil(q / 100 * len(sorted_vals)) - 1))
    return sorted_vals[i]


def stats(lat_ns):
    s = sorted(lat_ns)
    ms = lambda v: None if v is None else round(v / 1e6, 3)  # noqa: E731
    return {"n": len(s), "p50_ms": ms(pct(s, 50)), "p95_ms": ms(pct(s, 95)), "p99_ms": ms(pct(s, 99)),
            "p999_ms": ms(pct(s, 99.9)), "max_ms": ms(s[-1] if s else None),
            "over_10ms": sum(1 for v in s if v > 10e6), "over_50ms": sum(1 for v in s if v > 50e6)}


def load_lat(path):
    a = array.array("q")
    with open(path, "rb") as f:
        a.frombytes(f.read())
    if sys.byteorder != "little":
        a.byteswap()
    return a[0::3], a[1::3], a[2::3]


def analyze(run_dir):
    if not os.path.exists(os.path.join(run_dir, "meta.json")):
        return None
    with open(os.path.join(run_dir, "meta.json")) as f:
        meta = json.load(f)
    if meta.get("status") != "ok":
        return None
    ev = meta["events"]
    op, done = ev["op_ns"], ev["primary_done_ns"]
    sched, lat, svc = load_lat(os.path.join(vk.WORK, "raw", meta["run"], "lat.bin"))
    win = {"baseline": (op - 6_000_000_000, op), "during": (op, done), "first_1s": (op, op + 1_000_000_000)}
    out = {"run": meta["run"], "stamp": meta["stamp"], "latency": {}, "service": {}, "errors": {}}
    for name, (a, b) in win.items():
        idx = [i for i in range(len(sched)) if a <= sched[i] < b]
        out["latency"][name] = stats([lat[i] for i in idx])
        out["service"][name] = stats([svc[i] for i in idx if svc[i] >= 0])
        out["errors"][name] = sum(1 for i in idx if svc[i] < 0)

    with open(os.path.join(run_dir, "samples.csv")) as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        r["t_ns"], r["anon"] = int(r["t_ns"]), int(r["anon"])
    base = [r["anon"] for r in rows if op - 2_000_000_000 <= r["t_ns"] < op]
    during = [r for r in rows if op <= r["t_ns"] <= done + 500_000_000]
    peak = max(r["anon"] for r in during)
    out["memory"] = {"baseline_anon_mb": round(statistics.median(base) / 2**20, 1),
                     "peak_anon_mb": round(peak / 2**20, 1),
                     "growth_mb": round((peak - statistics.median(base)) / 2**20, 1),
                     "samples_during": len(during)}
    if "replica_done_ns" in ev:
        # the whole sync, until the replica has loaded the data and serves it
        whole = max(r["anon"] for r in rows if op <= r["t_ns"] <= ev["replica_done_ns"])
        out["memory"]["peak_anon_to_replica_ready_mb"] = round(whole / 2**20, 1)
        out["memory"]["growth_to_replica_ready_mb"] = round((whole - statistics.median(base)) / 2**20, 1)
    out["duration_s"] = {"primary": round((done - op) / 1e9, 2)}
    if "replica_done_ns" in ev:
        out["duration_s"]["replica_ready"] = round((ev["replica_done_ns"] - op) / 1e9, 2)

    # 250 ms buckets from 4 s before the operation to the end of the load
    series = {}
    start = op - 4_000_000_000
    for i in range(len(sched)):
        if sched[i] >= start:
            series.setdefault((sched[i] - start) // BUCKET_NS, []).append(lat[i])
    mem = {}
    for r in rows:
        if r["t_ns"] >= start:
            b = (r["t_ns"] - start) // BUCKET_NS
            mem[b] = max(mem.get(b, 0), r["anon"])
    ts = []
    for b in sorted(series):
        s = sorted(series[b])
        ts.append({"t_s": round(b * BUCKET_NS / 1e9 - 4, 2), "n": len(s),
                   "p50_ms": round(pct(s, 50) / 1e6, 3), "p99_ms": round(pct(s, 99) / 1e6, 3),
                   "max_ms": round(s[-1] / 1e6, 3), "anon_mb": round(mem.get(b, 0) / 2**20, 1) or None})
    out["timeseries_250ms"] = ts
    with open(os.path.join(run_dir, "analysis.json"), "w") as f:
        json.dump(out, f, indent=1)
    return out


def main():
    runs = sorted(glob.glob(os.path.join(vk.ROOT, "results", "runs", "*")))
    for d in runs:
        a = analyze(d)
        if a:
            print(a["run"], a["duration_s"], a["memory"]["peak_anon_mb"], a["latency"]["during"]["p99_ms"])


if __name__ == "__main__":
    main()
