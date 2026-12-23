"""Shared helpers: a tiny RESP client, docker wrappers, cgroup reads, the run stamp."""
import glob
import hashlib
import json
import os
import socket
import subprocess
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORK = os.environ.get("VK_WORK", "/srv/vk")
# valkey/valkey:9.2.2 (Debian trixie), pulled 2026-12-23
IMAGE = "valkey/valkey:9.2.2@sha256:4f4df4329a2987d49cc51196136f523cbba2f8bd331cca23a7d85ca058e2d28d"
PRIMARY_PORT, REPLICA_PORT = 7001, 7002
# The primary gets cores 0-1 (main thread + save child or save thread), the
# replica core 2, the load generator and this driver core 3.
PRIMARY_CPUS, REPLICA_CPUS, CLIENT_CPUS = "0,1", "2", "3"
PRIMARY_MEM, REPLICA_MEM = "5g", "3g"

STAMPED = ["loadgen/main.go", "scripts/vk.py", "scripts/run_one.py", "scripts/build_datasets.py", "scripts/probe_wait.py",
           "config.json"]


def stamp():
    h = hashlib.sha256()
    for p in STAMPED:
        h.update(p.encode())
        with open(os.path.join(ROOT, p), "rb") as f:
            h.update(f.read())
    return h.hexdigest()[:16]


def config():
    with open(os.path.join(ROOT, "config.json")) as f:
        return json.load(f)


class Resp:
    def __init__(self, port, timeout=30):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.f = self.s.makefile("rb")

    def send(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.s.sendall(b"".join(out))

    def read(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("closed")
        t, rest = line[:1], line[1:-2]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            raise RuntimeError(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.f.read(n + 2)[:-2]
            return data.decode(errors="replace")
        if t == b"*":
            return [self.read() for _ in range(int(rest))]
        raise RuntimeError("bad reply %r" % line)

    def cmd(self, *args):
        self.send(*args)
        return self.read()

    def info(self, *sections):
        raw = self.cmd("INFO", *sections)
        d = {}
        for ln in raw.splitlines():
            if ":" in ln and not ln.startswith("#"):
                k, v = ln.split(":", 1)
                d[k] = v
        return d

    def close(self):
        self.s.close()


def wait_ready(port, timeout=300):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            c = Resp(port, timeout=5)
            if c.info("persistence").get("loading") == "0":
                return c
            c.close()
        except (OSError, RuntimeError, ConnectionError):
            pass
        time.sleep(0.2)
    raise TimeoutError("port %d not ready" % port)


def sh(*args, check=True, capture=False):
    r = subprocess.run(args, check=check, text=True, capture_output=capture)
    return r.stdout if capture else None


def docker_rm(name):
    # Only our own named containers; never prune anything.
    sh("docker", "rm", "-f", name, check=False, capture=True)


def start_valkey(name, port, datadir, cpus, mem, extra):
    docker_rm(name)
    args = [
        "docker", "run", "-d", "--name", name, "--network", "host",
        "--cpuset-cpus", cpus, "--memory", mem, "--memory-swap", mem,
        "-v", "%s:/data" % datadir, IMAGE, "valkey-server",
        "--port", str(port), "--bind", "127.0.0.1", "--protected-mode", "yes",
        "--save", "", "--appendonly", "no", "--dir", "/data", "--enable-debug-command", "local",
    ] + extra
    return sh(*args, capture=True).strip()


def cgroup_dir(container_id):
    hits = glob.glob("/sys/fs/cgroup/system.slice/docker-%s*.scope" % container_id[:12])
    if not hits:
        hits = glob.glob("/sys/fs/cgroup/docker/%s*" % container_id[:12])
    if not hits:
        raise RuntimeError("cgroup for %s not found" % container_id)
    return hits[0]


def cgroup_mem(cg):
    """anon bytes (process memory incl. copy-on-write copies) and memory.current."""
    anon = 0
    with open(cg + "/memory.stat") as f:
        for ln in f:
            if ln.startswith("anon "):
                anon = int(ln.split()[1])
                break
    with open(cg + "/memory.current") as f:
        cur = int(f.read())
    return anon, cur


def read_int(path):
    try:
        with open(path) as f:
            return int(f.read().split()[0])
    except (OSError, ValueError):
        return None
