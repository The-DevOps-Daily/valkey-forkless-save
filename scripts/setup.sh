#!/usr/bin/env bash
# Stage 0: host prerequisites on a fresh Ubuntu 24.04 x86_64 box (run as root).
# Installs Docker and Go, pulls the pinned Valkey image, builds the load
# generator, sets vm.overcommit_memory=1 (what Valkey asks for before a fork
# BGSAVE) and records the environment.
set -euo pipefail
cd "$(dirname "$0")/.."
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq docker.io golang-go python3 >/dev/null
sysctl -w vm.overcommit_memory=1 >/dev/null
IMAGE=$(python3 -c 'import sys; sys.path.insert(0,"scripts"); import vk; print(vk.IMAGE)')
docker pull -q "$IMAGE" >/dev/null
(cd loadgen && go build -o loadgen .)
mkdir -p "${VK_WORK:-/srv/vk}"
{
  echo "date: $(date -u +%FT%TZ)"
  echo "kernel: $(uname -r)"
  echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs) x $(nproc)"
  echo "mem_total_mb: $(awk '/MemTotal/ {print int($2/1024)}' /proc/meminfo)"
  echo "thp: $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
  echo "overcommit_memory: $(cat /proc/sys/vm/overcommit_memory)"
  echo "docker: $(docker version --format '{{.Server.Version}}')"
  echo "cgroup: $(stat -fc %T /sys/fs/cgroup)"
  echo "go: $(go version | awk '{print $3}')"
  echo "image: $IMAGE"
  echo "valkey: $(docker run --rm "$IMAGE" valkey-server --version)"
  echo "disk: $(df -h "${VK_WORK:-/srv/vk}" | tail -1 | awk '{print $1, $2}')"
} > results/environment.txt
cat results/environment.txt
