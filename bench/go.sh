#!/bin/bash
# Go fan-out benchmark. Reads one run per line from stdin:
#   label mode connections channels server-memory rates warm-up
# Usage: ./go.sh results/out.jsonl < go.cfg
# A label ending in "+" skips its remaining lines once the server has run out of memory.
# The server gets one core, the load generator the other three.
set -u
cd "$(dirname "$0")"
OUT=$1
NET=tinywire-bench
IMG=debian:bookworm-slim
./build.sh || exit 1
docker network inspect $NET >/dev/null 2>&1 || docker network create $NET >/dev/null
: > "$OUT"
SKIP=" "
while read -r label mode conns channels mem rates warm; do
  [ -z "${label:-}" ] && continue
  case "$SKIP" in *" $label "*) continue;; esac
  echo "== go $label $mode connections=$conns memory=$mem" >&2
  args="-mode $mode -channels $channels -ports $(( conns / 20000 + 1 ))"
  docker rm -f bench-server >/dev/null 2>&1
  docker run -d --name bench-server --network $NET --cpus=1 --cpuset-cpus=3 -e GOMAXPROCS=1 \
    --memory=$mem --memory-swap=$mem --ulimit nofile=1048576:1048576 \
    -v "$PWD/bin":/app:ro $IMG /app/server $args >/dev/null
  docker run --rm --network $NET --cpuset-cpus=0-2 -e GOMAXPROCS=3 -e GOMEMLIMIT=1600MiB --memory=2g \
    --ulimit nofile=1048576:1048576 --sysctl net.ipv4.ip_local_port_range="1024 65535" \
    -v "$PWD/bin":/app:ro $IMG /app/load $args -label $label -conns $conns -rates "$rates" -warm $warm ${LOADARGS:-} >> "$OUT"
  oom=$(docker inspect -f '{{.State.OOMKilled}}' bench-server)
  [ "$(docker inspect -f '{{.State.Running}}' bench-server)" = "true" ] || docker logs bench-server 2>&1 | tail -3 >&2
  echo "{\"label\":\"$label\",\"mode\":\"$mode\",\"conns\":$conns,\"out_of_memory\":$oom}" >> "$OUT"
  docker rm -f bench-server >/dev/null 2>&1
  if [ "$oom" = "true" ]; then case "$label" in *+) SKIP="$SKIP$label ";; esac; fi
done
