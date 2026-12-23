#!/usr/bin/env python3
"""Stage 4 (diagnostic): why do writes to large keys wait so long?

usage: probe_wait.py <dataset> [fork|forkless] [clients] [rep]

Starts a primary from the dataset (forkless by default), starts BGSAVE, then
<clients> connections (default 1) each send LSET (lists) or SET (strings)
to random keys back to back until the save ends, recording each write's
wait and key. A second connection
polls the INFO debug forkless fields every 50 ms. Nothing else runs.

Writes results/probe/<dataset>-<mode>-c<clients>-r<rep>.json.
"""
import json
import os
import random
import shutil
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vk  # noqa: E402


def main():
    ds = sys.argv[1]
    mode = sys.argv[2] if len(sys.argv) > 2 else "forkless"
    clients = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    rep = int(sys.argv[4]) if len(sys.argv) > 4 else 1
    cfg = vk.config()
    dcfg = cfg["datasets"][ds]
    pdir = os.path.join(vk.WORK, "run", "probe")
    shutil.rmtree(pdir, ignore_errors=True)
    os.makedirs(pdir)
    os.link(os.path.join(vk.WORK, "datasets", ds + ".rdb"), os.path.join(pdir, "run.rdb"))
    extra = ["--dbfilename", "run.rdb", "--forkless-infrastructure-enabled", "yes" if mode == "forkless" else "no"]
    if mode == "forkless":
        extra += ["--forkless-policy", "prefer-forkless"]
    cid = vk.start_valkey("vk-probe", vk.PRIMARY_PORT, pdir, vk.PRIMARY_CPUS, vk.PRIMARY_MEM, extra)
    try:
        c = vk.wait_ready(vk.PRIMARY_PORT)
        poller = vk.Resp(vk.PRIMARY_PORT)
        rng = random.Random(cfg["seed"])
        polls, writes, stop = [], [], threading.Event()

        def poll():
            while not stop.is_set():
                t = time.time_ns()
                d = poller.info("debug")
                pinfo = poller.info("persistence")
                polls.append({"t_ns": t, "in_progress": pinfo.get("rdb_bgsave_in_progress"),
                              **{k: d[k] for k in d if k.startswith("forkless_") and "fallbacks" not in k}})
                time.sleep(0.05)

        th = threading.Thread(target=poll)
        th.start()
        val = "x" * dcfg["value_size"]
        done = threading.Event()

        def writer(i):
            w = vk.Resp(vk.PRIMARY_PORT, timeout=600)
            r = random.Random(cfg["seed"] + 100 * rep + i)
            while not done.is_set():
                if dcfg["kind"] == "lists":
                    key = "list:%d" % r.randrange(dcfg["lists"])
                    args = ("LSET", key, r.randrange(dcfg["list_len"]), val)
                else:
                    key = "key:%d" % r.randrange(dcfg["keys"])
                    args = ("SET", key, val)
                t0 = time.time_ns()
                w.cmd(*args)
                t1 = time.time_ns()
                writes.append({"t_ms": round((t0 - t_op) / 1e6, 2), "wait_ms": round((t1 - t0) / 1e6, 3),
                               "key": key, "client": i})

        t_op = time.time_ns()
        c.cmd("BGSAVE")
        ws = [threading.Thread(target=writer, args=(i,)) for i in range(clients)]
        for w in ws:
            w.start()
        while c.info("persistence")["rdb_bgsave_in_progress"] != "0":
            time.sleep(0.01)
        done.set()
        for w in ws:
            w.join()
        t_end = time.time_ns()
        stop.set()
        th.join()
        waits = sorted(w["wait_ms"] for w in writes)
        seen, repeat_waits = set(), []
        for w in writes:
            if w["key"] in seen:
                repeat_waits.append(w["wait_ms"])
            seen.add(w["key"])
        out = {
            "dataset": ds, "mode": mode, "clients": clients, "rep": rep, "stamp": vk.stamp(), "save_s": round((t_end - t_op) / 1e9, 2),
            "writes": len(writes), "max_wait_ms": waits[-1], "p50_wait_ms": waits[len(waits) // 2],
            "writes_over_10ms": sum(1 for w in waits if w > 10), "writes_over_100ms": sum(1 for w in waits if w > 100),
            "repeat_key_writes": len(repeat_waits),
            "repeat_key_max_wait_ms": max(repeat_waits) if repeat_waits else None,
            "slowest": sorted(writes, key=lambda w: -w["wait_ms"])[:15],
            "polls": [dict({k: v for k, v in p.items() if k != "t_ns"}, t_ms=round((p["t_ns"] - t_op) / 1e6))
                      for p in polls],
        }
        os.makedirs(os.path.join(vk.ROOT, "results", "probe"), exist_ok=True)
        with open(os.path.join(vk.ROOT, "results", "probe", "%s-%s-c%d-r%d.json" % (ds, mode, clients, rep)), "w") as f:
            json.dump(out, f, indent=1)
        print(json.dumps({k: v for k, v in out.items() if k not in ("polls", "slowest")}))
    finally:
        with open(os.path.join(pdir, "..", "probe-%s-%s.log" % (ds, mode)), "w") as f:
            f.write(vk.sh("docker", "logs", "vk-probe", check=False, capture=True) or "")
        vk.docker_rm("vk-probe")
        shutil.rmtree(pdir, ignore_errors=True)


if __name__ == "__main__":
    main()
