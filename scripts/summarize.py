#!/usr/bin/env python3
"""Stage 5: aggregate the committed per-run files into results/summary.{json,md} and results/runs.csv.

Refuses to run if the runs carry different code stamps, if any run did not
finish ok, if a run did not use the save method it was meant to (checked in
INFO and the server log), or if a data check failed (valkey-check-rdb on the
BGSAVE file, DEBUG DIGEST of primary vs replica after a sync).
"""
import csv
import glob
import json
import os
import re
import statistics
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def med(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 3) if xs else None


def rng(xs):
    xs = [x for x in xs if x is not None]
    return [min(xs), max(xs)] if xs else None


def method_used(meta, run_dir):
    if meta["op"] == "bgsave":
        return meta["info_after"]["rdb_last_bgsave_type"]
    with open(os.path.join(run_dir, "primary.log")) as f:
        m = re.findall(r"Starting BGSAVE for SYNC .* method: (\w+)", f.read())
    return m[-1] if len(m) == 1 else "unclear:%s" % m


def main():
    rows, stamps = [], set()
    for d in sorted(glob.glob(os.path.join(ROOT, "results", "runs", "*"))):
        with open(os.path.join(d, "meta.json")) as f:
            meta = json.load(f)
        if meta["status"] != "ok":
            sys.exit("run %s status %s" % (meta["run"], meta["status"]))
        with open(os.path.join(d, "analysis.json")) as f:
            a = json.load(f)
        stamps |= {meta["stamp"], a["stamp"]}
        used = method_used(meta, d)
        if used != meta["mode"]:
            sys.exit("run %s wanted %s but used %s" % (meta["run"], meta["mode"], used))
        ok = (meta.get("check_rdb", {}).get("rc") == 0) if meta["op"] == "bgsave" else (meta.get("digest_match") is True)
        if not ok:
            sys.exit("run %s failed or is missing its data check" % meta["run"])
        ib, ia = meta["info_before"], meta["info_after"]
        rows.append({
            "run": meta["run"], "dataset": meta["dataset"], "op": meta["op"], "mode": meta["mode"],
            "rep": meta["rep"], "rate": meta["load"]["rate"], "conns": meta["load"]["conns"],
            "sweep": "-rate" in meta["run"],
            "duration_s": a["duration_s"]["primary"], "replica_ready_s": a["duration_s"].get("replica_ready"),
            "used_memory_mb": round(int(ib["used_memory"]) / 2**20, 1),
            "baseline_anon_mb": a["memory"]["baseline_anon_mb"], "peak_anon_mb": a["memory"]["peak_anon_mb"],
            "growth_mb": a["memory"]["growth_mb"],
            "peak_to_replica_ready_mb": a["memory"].get("peak_anon_to_replica_ready_mb"),
            "growth_to_replica_ready_mb": a["memory"].get("growth_to_replica_ready_mb"),
            "sched_over_50ms": a["latency"]["during"]["over_50ms"],
            "valkey_cow_mb": round(int(ia.get("rdb_last_cow_size", 0)) / 2**20, 1) if meta["op"] == "bgsave" else None,
            "fork_ms": round(int(ia.get("latest_fork_usec", 0)) / 1000, 1),
            "base_p99_ms": a["latency"]["baseline"]["p99_ms"], "base_max_ms": a["latency"]["baseline"]["max_ms"],
            "p50_ms": a["latency"]["during"]["p50_ms"], "p95_ms": a["latency"]["during"]["p95_ms"], "p99_ms": a["latency"]["during"]["p99_ms"],
            "p999_ms": a["latency"]["during"]["p999_ms"], "max_ms": a["latency"]["during"]["max_ms"],
            "first1s_max_ms": a["latency"]["first_1s"]["max_ms"],
            "base_p50_ms": a["latency"]["baseline"]["p50_ms"], "svc_p99_ms": a["service"]["during"]["p99_ms"], "svc_max_ms": a["service"]["during"]["max_ms"],
            "svc_over_50ms": a["service"]["during"]["over_50ms"], "writes_during": a["latency"]["during"]["n"],
            "rdb_mb": round(meta["rdb_out_bytes"] / 2**20, 1) if "rdb_out_bytes" in meta else None,
            "digest_match": meta.get("digest_match"),
        })
    probes = []
    for p in sorted(glob.glob(os.path.join(ROOT, "results", "probe", "*.json"))):
        with open(p) as f:
            o = json.load(f)
        stamps.add(o["stamp"])
        probes.append({k: o[k] for k in ("dataset", "mode", "clients", "rep", "save_s", "writes", "max_wait_ms",
                                         "p50_wait_ms", "writes_over_10ms", "writes_over_100ms",
                                         "repeat_key_writes", "repeat_key_max_wait_ms")})
    if len(stamps) != 1:
        sys.exit("mixed code stamps: %s" % sorted(stamps))

    with open(os.path.join(ROOT, "results", "runs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    groups = {}
    for r in rows:
        if not r["sweep"]:
            groups.setdefault((r["dataset"], r["op"], r["mode"]), []).append(r)
    metrics = ["duration_s", "replica_ready_s", "used_memory_mb", "baseline_anon_mb", "peak_anon_mb", "growth_mb",
               "peak_to_replica_ready_mb", "growth_to_replica_ready_mb", "sched_over_50ms",
               "valkey_cow_mb", "fork_ms", "base_p99_ms", "base_max_ms", "p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms",
               "first1s_max_ms", "base_p50_ms", "svc_p99_ms", "svc_max_ms", "svc_over_50ms", "writes_during", "rdb_mb"]
    summary = {"stamp": stamps.pop(), "groups": [], "probe": []}
    for k in sorted(groups):
        g = groups[k]
        summary["groups"].append({"dataset": k[0], "op": k[1], "mode": k[2], "n": len(g),
                                  **{m: {"median": med([r[m] for r in g]), "range": rng([r[m] for r in g])}
                                     for m in metrics}})
    pg = {}
    for p in probes:
        pg.setdefault((p["dataset"], p["mode"], p["clients"]), []).append(p)
    for k in sorted(pg):
        g = pg[k]
        summary["probe"].append({"dataset": k[0], "mode": k[1], "clients": k[2], "n": len(g),
                                 "max_wait_ms": {"median": med([p["max_wait_ms"] for p in g]),
                                                 "range": rng([p["max_wait_ms"] for p in g])},
                                 "writes_per_s": med([p["writes"] / p["save_s"] for p in g]),
                                 "writes_over_100ms": med([p["writes_over_100ms"] for p in g]),
                                 "share_over_100ms_pct": med([100 * p["writes_over_100ms"] / p["writes"] for p in g]),
                                 "repeat_key_max_wait_ms": med([p["repeat_key_max_wait_ms"] for p in g])})
    with open(os.path.join(ROOT, "results", "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)

    def cell(g, m, fmt="%.1f"):
        v = g[m]
        if v["median"] is None:
            return "-"
        lo, hi = v["range"]
        return (fmt + " (" + fmt + "-" + fmt + ")") % (v["median"], lo, hi)

    out = ["# Summary", "", "Code stamp `%s`. Median over repetitions, range in brackets. Latency is per write, "
           "measured from its scheduled send time (open loop), for writes scheduled while the operation ran." % summary["stamp"], ""]
    out += ["n = repetitions. Peak and growth: primary cgroup anon MiB from the command to 0.5 s after the primary's part "
            "ended; for syncs, the 'to replica ready' columns run until the replica had loaded the data. Slowest single "
            "write is from send to reply.", "",
            "| dataset | op | mode | n | duration s | replica ready s | peak anon MiB | growth MiB | peak to replica ready MiB | growth to replica ready MiB | p50 ms | p95 ms | p99 ms | p99.9 ms | max ms | first 1 s max ms | slowest single write ms | baseline p99 ms |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for g in summary["groups"]:
        out.append("| %s | %s | %s | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            g["dataset"], g["op"], g["mode"], g["n"], cell(g, "duration_s", "%.2f"), cell(g, "replica_ready_s", "%.2f"),
            cell(g, "peak_anon_mb", "%.0f"), cell(g, "growth_mb", "%.0f"), cell(g, "peak_to_replica_ready_mb", "%.0f"),
            cell(g, "growth_to_replica_ready_mb", "%.0f"), cell(g, "p50_ms", "%.2f"), cell(g, "p95_ms", "%.2f"),
            cell(g, "p99_ms", "%.2f"), cell(g, "p999_ms", "%.2f"), cell(g, "max_ms", "%.1f"),
            cell(g, "first1s_max_ms", "%.1f"), cell(g, "svc_max_ms", "%.1f"), cell(g, "base_p99_ms", "%.2f")))
    out += ["", "## Closed-loop probe (lists, single-write waits during BGSAVE)", "",
            "| dataset | mode | writers | n | slowest write ms | writes/s | writes over 100 ms | share over 100 ms % |",
            "|---|---|---|---|---|---|---|---|"]
    for p in summary["probe"]:
        out.append("| %s | %s | %d | %d | %.0f (%.0f-%.0f) | %.0f | %s | %.2f |" % (
            p["dataset"], p["mode"], p["clients"], p["n"], p["max_wait_ms"]["median"], *p["max_wait_ms"]["range"],
            p["writes_per_s"], p["writes_over_100ms"], p["share_over_100ms_pct"]))
    with open(os.path.join(ROOT, "results", "summary.md"), "w") as f:
        f.write("\n".join(out) + "\n")
    print("\n".join(out))


if __name__ == "__main__":
    main()
