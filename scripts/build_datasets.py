#!/usr/bin/env python3
"""Stage 1: build the two seeded datasets once and keep them as RDB files.

small:      9M string keys key:<n>, 64-byte random lowercase values (under
            the 512-byte limit, so forkless writes copy instead of waiting)
lists-<n>:  lists list:<i> of <n> elements, 56 random bytes each, the same
            ~0.9 GB in total split into 3,200, 320 or 32 keys: the large-key
            cases, where a write can land on a key that takes long to save

Writes $VK_WORK/datasets/<name>.rdb and results/datasets.json.
"""
import json
import os
import random
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import vk  # noqa: E402

BATCH = 1000


def rand_values(rng, n, size):
    raw = rng.randbytes(n * size)
    # map to a-z so values are printable and do not compress to nothing
    table = bytes(97 + (i % 26) for i in range(256))
    raw = raw.translate(table)
    return [raw[i * size:(i + 1) * size] for i in range(n)]


def pipeline(c, cmds):
    for cmd in cmds:
        c.send(*cmd)
    for _ in cmds:
        c.read()


def build(name, cfg, seed):
    rng = random.Random("%s-%d" % (name, seed))
    d = os.path.join(vk.WORK, "build-" + name)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    vk.start_valkey("vk-build", vk.PRIMARY_PORT, d, vk.PRIMARY_CPUS, vk.PRIMARY_MEM, ["--dbfilename", "dump.rdb"])
    vk.wait_ready(vk.PRIMARY_PORT).close()
    c = vk.Resp(vk.PRIMARY_PORT, timeout=600)
    if cfg["kind"] == "strings":
        n, size = cfg["keys"], cfg["value_size"]
        for start in range(0, n, BATCH * 50):
            cmds = []
            for b in range(start, min(n, start + BATCH * 50), BATCH):
                vals = rand_values(rng, min(BATCH, n - b), size)
                args = ["MSET"]
                for i, v in enumerate(vals):
                    args += ["key:%d" % (b + i), v]
                cmds.append(args)
            pipeline(c, cmds)
    else:
        for li in range(cfg["lists"]):
            for b in range(0, cfg["list_len"], BATCH):
                vals = rand_values(rng, min(BATCH, cfg["list_len"] - b), cfg["value_size"])
                pipeline(c, [["RPUSH", "list:%d" % li] + vals])
    info = c.info("memory", "keyspace")
    dbsize = c.cmd("DBSIZE")
    c.cmd("SAVE")
    c.close()
    vk.docker_rm("vk-build")
    os.makedirs(os.path.join(vk.WORK, "datasets"), exist_ok=True)
    dst = os.path.join(vk.WORK, "datasets", name + ".rdb")
    shutil.move(os.path.join(d, "dump.rdb"), dst)
    shutil.rmtree(d)
    return {
        "dbsize": dbsize,
        "used_memory": int(info["used_memory"]),
        "used_memory_rss": int(info["used_memory_rss"]),
        "rdb_bytes": os.path.getsize(dst),
        "params": cfg,
    }


def main():
    cfg = vk.config()
    names = sys.argv[1:] or list(cfg["datasets"])
    path = os.path.join(vk.ROOT, "results", "datasets.json")
    out = json.load(open(path)) if os.path.exists(path) else {}
    out.update({"stamp": vk.stamp(), "image": vk.IMAGE})
    for name in names:
        out[name] = build(name, cfg["datasets"][name], cfg["seed"])
        print(name, json.dumps(out[name]))
    with open(path, "w") as f:
        json.dump(out, f, indent=2)


if __name__ == "__main__":
    main()
