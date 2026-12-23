#!/usr/bin/env python3
"""Stage 2: one measured run.

usage: run_one.py <dataset> <bgsave|sync> <fork|forkless> <rep>   (datasets: see config.json)

Starts a fresh primary from the dataset RDB, runs the write load for a
baseline period, triggers BGSAVE (or attaches an empty replica for a full
sync), polls the primary every 20 ms until the operation ends, keeps the load
running a few seconds more, then stops everything.

fork:     stock settings (forkless-infrastructure-enabled no, forkless-policy require-fork)
forkless: forkless-infrastructure-enabled yes, forkless-policy prefer-forkless

Writes results/runs/<run>/{meta.json,samples.csv,primary.log,replica.log}
and the raw per-request latencies to $VK_WORK/raw/<run>/lat.bin.
"""
import csv
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vk  # noqa: E402

SAMPLE_FIELDS = [
    "t_ns", "anon", "mem_current", "rdb_bgsave_in_progress", "current_cow_size",
    "rdb_current_bgsave_type", "forkless_estimated_seconds_remaining", "connected_slaves",
    "slave0", "r_master_link_status", "r_master_sync_in_progress", "r_loading",
]


def main():
    ds, op, mode, rep = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
    cfg = vk.config()
    assert ds in cfg["datasets"] and op in ("bgsave", "sync") and mode in ("fork", "forkless")
    dcfg = cfg["datasets"][ds]
    load = dict(cfg["load"][dcfg["kind"]])
    # VK_RATE / VK_CONNS override the load for the sweep runs; the run name says so.
    suffix = ""
    if os.environ.get("VK_RATE") or os.environ.get("VK_CONNS"):
        load["rate"] = int(os.environ.get("VK_RATE", load["rate"]))
        load["conns"] = int(os.environ.get("VK_CONNS", load["conns"]))
        suffix = "-rate%d-c%d" % (load["rate"], load["conns"])
    run_id = "%s-%s-%s%s-r%d" % (ds, op, mode, suffix, rep)
    outdir = os.path.join(vk.ROOT, "results", "runs", run_id)
    rawdir = os.path.join(vk.WORK, "raw", run_id)
    for d in (outdir, rawdir):
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
    lock = open(os.path.join(outdir, ".lock"), "w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # one writer per run dir
    os.sched_setaffinity(0, {int(vk.CLIENT_CPUS)})

    st = shutil.disk_usage(vk.WORK)
    if st.free < 4 * 1024**3:
        sys.exit("less than 4 GB free in %s" % vk.WORK)

    meta = {"run": run_id, "dataset": ds, "op": op, "mode": mode, "rep": rep,
            "stamp": vk.stamp(), "image": vk.IMAGE, "config": cfg, "load": load, "events": {}, "status": "running"}
    ev = meta["events"]

    pdir = os.path.join(vk.WORK, "run", "primary")
    rdir = os.path.join(vk.WORK, "run", "replica")
    for d in (pdir, rdir):
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
    os.link(os.path.join(vk.WORK, "datasets", ds + ".rdb"), os.path.join(pdir, "run.rdb"))

    # BGSAVE renames its temp file over run.rdb, so the dataset file behind the hard link is never touched.
    extra = ["--dbfilename", "run.rdb", "--repl-diskless-sync-delay", "0",
             "--forkless-infrastructure-enabled", "yes" if mode == "forkless" else "no"]
    if mode == "forkless":
        extra += ["--forkless-policy", "prefer-forkless"]
    pid = vk.start_valkey("vk-primary", vk.PRIMARY_PORT, pdir, vk.PRIMARY_CPUS, vk.PRIMARY_MEM, extra)
    t0 = time.time()
    p = vk.wait_ready(vk.PRIMARY_PORT)
    ev["primary_load_s"] = round(time.time() - t0, 2)
    meta["forkless_config"] = {
        k: p.cmd("CONFIG", "GET", k)[1] for k in
        ("forkless-infrastructure-enabled", "forkless-policy", "repl-diskless-sync", "repl-diskless-sync-delay",
         "rdbcompression", "io-threads")
    }
    meta["info_before"] = p.info("memory", "persistence", "stats", "server")
    pcg = vk.cgroup_dir(pid)

    r = None
    if op == "sync":
        rid = vk.start_valkey("vk-replica", vk.REPLICA_PORT, rdir, vk.REPLICA_CPUS, vk.REPLICA_MEM,
                              ["--dbfilename", "replica.rdb"])
        r = vk.wait_ready(vk.REPLICA_PORT)

    nkeys = dcfg["keys"] if dcfg["kind"] == "strings" else dcfg["lists"]
    lg_args = ["taskset", "-c", vk.CLIENT_CPUS, os.path.join(vk.ROOT, "loadgen", "loadgen"),
               "-addr", "127.0.0.1:%d" % vk.PRIMARY_PORT, "-rate", str(load["rate"]), "-conns", str(load["conns"]),
               "-mode", load["mode"], "-keys", str(nkeys), "-list-len", str(dcfg.get("list_len", 0)),
               "-value-size", str(dcfg["value_size"]), "-seed", str(cfg["seed"] + rep),
               "-out", os.path.join(rawdir, "lat.bin")]
    lg = subprocess.Popen(lg_args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    ev["load_start_ns"] = time.time_ns()

    samples = []
    poll = cfg["poll_ms"] / 1000

    def sample():
        t = time.time_ns()
        anon, cur = vk.cgroup_mem(pcg)
        pi = p.info("persistence", "replication")
        row = {"t_ns": t, "anon": anon, "mem_current": cur}
        for k in SAMPLE_FIELDS[3:9]:
            row[k] = pi.get(k, "")
        if r is not None:
            ri = r.info("persistence", "replication")
            row["r_master_link_status"] = ri.get("master_link_status", "")
            row["r_master_sync_in_progress"] = ri.get("master_sync_in_progress", "")
            row["r_loading"] = ri.get("loading", "")
        samples.append(row)
        return row

    def run_for(seconds):
        end = time.time() + seconds
        while time.time() < end:
            sample()
            time.sleep(poll)

    try:
        run_for(cfg["baseline_s"])
        if lg.poll() is not None:
            raise RuntimeError("loadgen exited early: %s" % lg.stderr.read())
        ev["op_ns"] = time.time_ns()
        if op == "bgsave":
            ev["op_reply"] = p.cmd("BGSAVE")
        else:
            ev["op_reply"] = r.cmd("REPLICAOF", "127.0.0.1", vk.PRIMARY_PORT)
        ev["op_reply_ns"] = time.time_ns()
        deadline = time.time() + 900
        while time.time() < deadline:
            row = sample()
            if op == "bgsave":
                if row["rdb_bgsave_in_progress"] == "0" and "primary_done_ns" not in ev:
                    ev["primary_done_ns"] = row["t_ns"]
                    break
            else:
                if "primary_done_ns" not in ev and "state=online" in row["slave0"]:
                    ev["primary_done_ns"] = row["t_ns"]
                if ("replica_done_ns" not in ev and row["r_master_link_status"] == "up"
                        and row["r_master_sync_in_progress"] == "0" and row["r_loading"] == "0"):
                    ev["replica_done_ns"] = row["t_ns"]
                if "primary_done_ns" in ev and "replica_done_ns" in ev:
                    break
            time.sleep(poll)
        else:
            raise TimeoutError("operation did not finish in 900 s")
        run_for(cfg["after_s"])
        ev["load_stop_ns"] = time.time_ns()
        lg.send_signal(signal.SIGTERM)
        lg_out, lg_err = lg.communicate(timeout=120)
        meta["loadgen"] = {"rc": lg.returncode, "stdout": lg_out.strip(), "stderr": lg_err.strip()[-2000:]}
        meta["info_after"] = p.info("memory", "persistence", "stats", "replication")
        meta["info_debug_forkless"] = {k: v for k, v in p.info("debug").items() if "forkless" in k}
        meta["cgroup_memory_peak"] = vk.read_int(pcg + "/memory.peak")
        if op == "bgsave":
            meta["rdb_out_bytes"] = os.path.getsize(os.path.join(pdir, "run.rdb"))
            chk = subprocess.run(["docker", "run", "--rm", "--network", "none", "-v", "%s:/data" % pdir, vk.IMAGE,
                                  "valkey-check-rdb", "/data/run.rdb"], capture_output=True, text=True)
            meta["check_rdb"] = {"rc": chk.returncode, "tail": chk.stdout.strip().splitlines()[-3:]}
        else:
            # The replica must end up with exactly the primary's data, writes during the sync included.
            target = p.info("replication")["master_repl_offset"]
            for _ in range(500):
                if r.info("replication").get("slave_repl_offset") == target:
                    break
                time.sleep(0.02)
            slow_p, slow_r = vk.Resp(vk.PRIMARY_PORT, timeout=600), vk.Resp(vk.REPLICA_PORT, timeout=600)
            meta["digest_match"] = slow_p.cmd("DEBUG", "DIGEST") == slow_r.cmd("DEBUG", "DIGEST")
            meta["replica_info"] = r.info("keyspace", "replication", "persistence")
        meta["status"] = "ok" if lg.returncode == 0 else "loadgen-errors"
        if meta.get("check_rdb", {}).get("rc", 0) != 0 or meta.get("digest_match") is False:
            meta["status"] = "data-check-failed"
    except Exception as e:  # keep everything recorded so far
        meta["status"] = "error: %s" % e
        if lg.poll() is None:
            lg.send_signal(signal.SIGTERM)
            lg.communicate(timeout=120)
    finally:
        with open(os.path.join(outdir, "primary.log"), "w") as f:
            f.write(vk.sh("docker", "logs", "vk-primary", check=False, capture=True) or "")
        if op == "sync":
            with open(os.path.join(outdir, "replica.log"), "w") as f:
                f.write(vk.sh("docker", "logs", "vk-replica", check=False, capture=True) or "")
        vk.docker_rm("vk-primary")
        vk.docker_rm("vk-replica")
        shutil.rmtree(pdir, ignore_errors=True)
        shutil.rmtree(rdir, ignore_errors=True)
        with open(os.path.join(outdir, "samples.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SAMPLE_FIELDS, extrasaction="ignore")
            w.writeheader()
            w.writerows(samples)
        with open(os.path.join(outdir, "meta.json"), "w") as f:
            json.dump(meta, f, indent=2)
        os.remove(os.path.join(outdir, ".lock"))
    print(run_id, meta["status"])
    if meta["status"] != "ok":
        sys.exit(1)


if __name__ == "__main__":
    main()
