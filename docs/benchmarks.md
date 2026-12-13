# Benchmarks

Every number in the README comes from the runs described here. Raw results
are in [`bench/results`](../bench/results). Every run compares decoded
messages with the originals: zero mismatches.

## Node.js

Node 24, `ws` 8, real chat messages from public IRC logs wrapped in a
chat-event envelope (about 500 bytes as JSON). Every run compares decoded
messages with the originals: zero mismatches.

### Broadcasting to 1,000 connections on one CPU

200 channels, each connection in 5–20 of them, 10 new connections per second.

| | `ws`, no compression | `ws` + permessage-deflate | `ws` + permessage-deflate, no context takeover | `ws` + JSON + zstd | **`ws` + tinywire** |
|---|---:|---:|---:|---:|---:|
| Highest passing rate (messages/s) | 2,000 | 250 | 250 | 250 | **1,500** |
| Bytes per delivered message | 503 | 105 | 333 | 92 | **78** |
| Server memory | 106–129 MB | 432–767 MB | 437–725 MB | 759–843 MB | **159–202 MB** |
| Server CPU per delivered message | 4.9 µs | 28–47 µs | 28–39 µs | 36–63 µs | **5.7 µs** |

A rate passes when every subscriber receives every message with p99 latency
under 50 ms. Bytes are what the server wrote to its sockets, WebSocket framing
included, per delivered message, at 250 messages per second, the highest rate
permessage-deflate passed. The `tinywire` figure includes everything new
connections download; over a longer run at 500 messages per second it was 70.
"JSON + zstd" is one zstd stream per connection (Node's `zlib`, level 6, 256 KB
window) driven the way `ws` drives permessage-deflate; at 500 messages per
second it fell behind and ran out of its 2 GB.

### Memory as connections grow

Channels = connections / 5, 500 messages per second. This is the memory chart in the README.

| Connections | `ws`, no compression | `ws` + permessage-deflate | **`ws` + tinywire** |
|---:|---:|---:|---:|
| 1,000 | 107 MB | 609–767 MB     | **188 MB** |
| 2,500 | 123 MB | 870–937 MB     | **205 MB** |
| 5,000 | 157 MB | 1,419–1,524 MB | **232 MB** |

At 5,000 connections permessage-deflate adds about 260 MB per 1,000
connections; `tinywire` adds about 15 MB. permessage-deflate did not keep up
with 500 messages per second at any of these sizes.

### One stream: bytes and CPU per message

One channel, one long-lived receiver, a new subscriber joining every 1,000
messages. Deflate and zstd streams are driven the way `ws` drives
permessage-deflate (`write`, then `flush`), so their times include the hop to
the zlib thread pool.

**Real chat: 225,882 messages**

| | JSON | deflate per message | deflate stream | zstd stream | **tinywire** |
|---|---:|---:|---:|---:|---:|
| Bytes per message | 466 | 308 | 83.7 | 85.9 | **55.1** |
| Encode | 0.8 µs | 15.2 µs | 53.8 µs | 47.3 µs | **6.5 µs** |
| Decode | 1.1 µs | 4.9 µs | 44.6 µs | 44.5 µs | **2.3 µs** |

**Real market data: 1,000,000 aggregated trades**

| | JSON | deflate per message | deflate stream | zstd stream | **tinywire** |
|---|---:|---:|---:|---:|---:|
| Bytes per message | 167 | 117 | 27.5 | 29.9 | **22.6** |
| Encode | 0.5 µs | 8.3 µs | 50.8 µs | 44.7 µs | **3.7 µs** |
| Decode | 0.7 µs | 3.4 µs | 43.0 µs | 43.2 µs | **0.9 µs** |

**Synthetic chat: total bytes from 1 to 1,000,000 messages**

| Messages  | JSON     | deflate per message | deflate stream | zstd stream | **tinywire** |
|----------:|---------:|--------------------:|---------------:|------------:|------------:|
| 1         | 480 B    | 317 B               | 317 B          | 335 B       | 371 B       |
| 1,000     | 498 KB   | 322 KB              | 88.8 KB        | 84.5 KB     | **57.3 KB** |
| 100,000   | 50.1 MB  | 32.4 MB             | 8.76 MB        | 8.06 MB     | **5.29 MB** |
| 1,000,000 | 501.5 MB | 324.1 MB            | 87.5 MB        | 80.6 MB     | **52.7 MB** |

The `tinywire` totals include its dictionary (5–8 KB, sent once). Each new
subscriber additionally receives a catch-up packet of 1.5–4 KB, which is not
in these totals.

## Go

Measured with a Go server on gorilla/websocket, 1 CPU, synthetic chat, 10 new connections per second:

| 1,000 connections | No compression | permessage-deflate, context takeover | zstd per connection | **tinywire** |
|---|---:|---:|---:|---:|
| Highest passing rate (messages/s) | 4,000 | below 500 | 500 | **3,000** |
| Server memory | 53–64 MB | 278–295 MB | 805–882 MB | **70–78 MB** |
| Bytes per delivered message | 506 | 104 | 93 | **83** |

| Server memory | No compression | permessage-deflate, context takeover | zstd per connection | **tinywire** |
|---:|---:|---:|---:|---:|
| 1,000 connections  | 53 MB  | 278–296 MB     | 738 MB        | **66 MB**  |
| 5,000 connections  | 187 MB | 1,078–1,127 MB | out of memory | **208 MB** |
| 10,000 connections | 350 MB | 1,836–1,958 MB | —             | **361 MB** |
| 25,000 connections | 885 MB | out of memory  | —             | **973 MB** |

The server was limited to 2 GB (1.5 GB at 25,000). On one stream of
10,000,000 synthetic messages `tinywire` sent 526 MB against 806 MB for a zstd
stream, with 5.5 µs to encode and 2.3 µs to decode a message (zstd stream:
7.6 µs and 5.4 µs). On the real chat messages: 55.1 against 85.8 bytes.

## Limits

- Docker Desktop VM on a 4-core laptop; 5–20 second runs; rates are accurate
  to one step of the ladder (100, 250, 500, 1,000, 1,500, 2,000, 3,000 for
  Node.js; 500, 1,000, 2,000, 3,000, 4,000, 6,000 for Go).
- The server is pinned to one core; the load generator has the other three.
- Node.js runs stop at 5,000 connections: server and load generator share a
  6 GB VM.
- permessage-deflate uses `ws` defaults with `threshold: 0`, so that small
  messages are compressed too.
- Browsers: 20,000 events decoded and compared in headless Chromium, Firefox
  and WebKit (`js/test/browser.mjs`): 4 µs per decode in Chromium and WebKit, 10 µs in
  Firefox, against about 2 µs in Node.js.
- Real chat: nick, text and order are real; message ids and avatars are
  derived from them to fill a chat-event envelope.
- Right after many connections join at once, catch-up packets dominate: with
  25,000 fresh connections the Go server averaged 113 bytes per delivered
  message instead of 83.

## Reproduce

Needs Docker. The server is pinned to one core and the load generator to the
other three.

```sh
cd bench
./all.sh                     # about an hour; writes results/*.jsonl and docs/*.svg
./node.sh results/x.jsonl "plain deflate tinywire" 1000 "250,500:20,1000,2000"   # one Node.js run
./go.sh results/y.jsonl < go.cfg                                                # the Go runs
```

The real-data runs read `bench/data/jsonl/*.jsonl`, built from
`irclogs.ubuntu.com` (#ubuntu, 2012-03-01 to 2012-04-14) and the first
1,000,000 lines of `ETHUSDT-aggTrades-2024-03-05` from `data.binance.vision`.
The WebAssembly modules are rebuilt with `js/wasm/build.sh` inside the
`emscripten/emsdk` image; the Go tests run with
`docker run --rm -v "$PWD":/src -w /src tinywire-bench go test ./...`.
