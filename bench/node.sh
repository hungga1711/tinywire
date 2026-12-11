#!/bin/bash
# Node.js fan-out benchmark on the ws library.
# The server is pinned to one core (no CFS quota: Node's helper threads would
# be throttled by it and stall the event loop).
# Usage: ./node.sh results/out.jsonl "plain deflate0 deflate tinywire" [conns] [rates]
set -u
cd "$(dirname "$0")"
OUT=$1; MODES=$2; CONNS=${3:-1000}; RATES=${4:-500:20,1000,1500,2000,3000,4000,6000}
NET=tinywire-bench
IMG=node:24-bookworm-slim
docker network inspect $NET >/dev/null 2>&1 || docker network create $NET >/dev/null
: > "$OUT"
for m in $MODES; do
  echo "== node $m conns=$CONNS" >&2
  docker rm -f bench-server >/dev/null 2>&1
  docker run -d --name bench-server --network $NET --cpuset-cpus=3 --memory=${SRVMEM:-2g} --memory-swap=${SRVMEM:-2g} \
    --ulimit nofile=1048576:1048576 -e MODE=$m -e DATA=/data/irc-5k.jsonl -e NCH=${CHANNELS:-200} \
    -v "$PWD/../js":/js:ro -v "$PWD/data/jsonl":/data:ro -w /js $IMG node bench/server.mjs >/dev/null
  docker run --rm --network $NET --cpuset-cpus=0-2 --memory=2g --ulimit nofile=1048576:1048576 \
    -e MODE=$m -e CONNS=$CONNS -e RATES=$RATES -e DATA=/data/irc-5k.jsonl -e NCH=${CHANNELS:-200} ${EXTRA:-} \
    -v "$PWD/../js":/js:ro -v "$PWD/data/jsonl":/data:ro -w /js $IMG node bench/client.mjs >> "$OUT"
  oom=$(docker inspect -f '{{.State.OOMKilled}}' bench-server); run=$(docker inspect -f '{{.State.Running}}' bench-server)
  [ "$run" = "true" ] || docker logs bench-server 2>&1 | tail -5 >&2
  echo "{\"summary\":true,\"mode\":\"$m\",\"conns\":$CONNS,\"oom_killed\":$oom,\"running\":$run}" >> "$OUT"
  docker rm -f bench-server >/dev/null 2>&1
done
echo "done: $OUT" >&2
