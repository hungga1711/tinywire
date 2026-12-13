#!/bin/bash
# Every measurement behind the README. Takes about an hour.
cd "$(dirname "$0")"
MODES="plain deflate0 deflate tinywire"
./node.sh results/js-fan-1000.jsonl "$MODES zstd" 1000 "100,250,500:20,1000,1500,2000,3000,4000"
CHANNELS=500  ./node.sh results/js-fan-2500.jsonl "$MODES" 2500 "500:10"
CHANNELS=1000 ./node.sh results/js-fan-5000.jsonl "$MODES" 5000 "500:10"
for s in irc trades chat; do
  docker run --rm --cpuset-cpus=3 -v "$PWD/..":/w:ro -w /w/js node:24-bookworm-slim \
    node bench/codec.mjs --json /w/bench/data/jsonl/$s.jsonl > results/js-codec-$s.jsonl
done

./go.sh results/go.jsonl < go.cfg
for s in chat irc trades; do
  docker run --rm --cpus=1 --cpuset-cpus=3 -v "$PWD/bin":/app:ro -v "$PWD/data":/data:ro debian:bookworm-slim \
    /app/codec -src $s -n 10000000 > results/pkg-$s.jsonl
done
python3 chart.py
