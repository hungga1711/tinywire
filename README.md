# tinywire

**Tiny frames on the wire for WebSocket broadcasting. Compress once per channel, not once per connection.**

- **6x the throughput** of `ws` with permessage-deflate, on the same CPU
- **3x less server memory** than permessage-deflate at 1,000 connections, **6x less** at 5,000
- **26% fewer bytes** than permessage-deflate, 6x fewer than plain JSON
- Works with the WebSocket library you already use. No schema files: pass an object, get the same object on the other side
- Node.js and browsers (WebAssembly, nothing to compile); checked in Chromium, Firefox and WebKit. A Go implementation speaks the same wire format

![Node.js server memory as connections grow](docs/memory.svg)

permessage-deflate compresses every message once per subscriber and keeps a
zlib context for every connection. `tinywire` encodes a message once and sends
the same bytes to every subscriber of the channel, so its memory follows the
number of channels and its CPU follows the number of messages.

> **Status: prototype.** The wire format will change. Not published to npm yet;
> until then install from this repository (`js/`).

## Install

```sh
npm install tinywire
```

Node.js 18 or later, or any current browser. No native build step.

## Use

Server, with [`ws`](https://github.com/websockets/ws):

```js
import { WebSocketServer } from 'ws';
import { Hub } from 'tinywire';

const hub = new Hub();
const wss = new WebSocketServer({ port: 8080, perMessageDeflate: false });

wss.on('connection', (ws) => {
  hub.subscribe('room:42', ws);          // anything with send(bytes) is a connection
  ws.on('close', () => hub.remove(ws));
});

hub.publish('room:42', {
  type: 'message',
  author: { id: '1100000000000000042', name: 'ada' },
  text: 'hello',
  mentions: [],
  ts: Date.now(),
});
```

Client, in Node.js or a browser:

```js
import { Receiver } from 'tinywire/receiver';   // decoder only, about 130 KB unminified

const rx = new Receiver();
const ws = new WebSocket('ws://localhost:8080');
ws.binaryType = 'arraybuffer';

ws.onmessage = (m) => {
  const ev = rx.decode(m.data);                // null for frames that only carry state
  if (ev) console.log(ev.channel, ev.data);
};
```

Reconnecting clients keep their dictionary, and clients that fall behind are
dropped instead of filling the server's memory:

```js
const hub = new Hub({ maxBuffered: 1 << 20, onDrop: (ws) => ws.terminate() });

wss.on('connection', (ws, req) => {
  hub.resume(ws, +new URL(req.url, 'http://x').searchParams.get('dict'));
  hub.subscribe('room:42', ws);
});

// client, on every (re)connect
rx.reset();
const ws = new WebSocket(`ws://localhost:8080/?dict=${rx.dictId}`);
```

`tinywire` does not own the socket. It hands you frames and you send them, so
it works with `ws`, uWebSockets.js, Socket.IO binary messages, or any
transport that delivers messages in order. Events may hold anything JSON can
express. A damaged frame makes `decode` throw; close the connection then.

## Try it

```sh
cd js && npm install
node example/server.mjs      # then, in another terminal: node example/client.mjs
npm test                     # round trips, late joiners, reconnects, damaged frames
npm run bench                # bytes and CPU per message against JSON and deflate
npm run bench:fanout         # ws server with 1,000 clients: plain, permessage-deflate, tinywire
```

In the example the second message of the same structure is 15 bytes on the
wire. `npm run bench` takes a JSON-lines file of your own events as an
argument.

## How it works

1. **Shape learning.** The first event of a given structure describes its
   field names once; later events send only values. Integers travel as the
   difference from the previous event, repeated short strings as a table index.
2. **One compressed stream per channel.** Every subscriber of a channel
   receives the same zstd frames. When somebody joins, the stream is restarted
   from a small shared history, so the newcomer needs a catch-up packet of a
   few kilobytes instead of the whole stream.
3. **A dictionary learned from your traffic.** After 2,000 messages the hub
   trains a 16 KB dictionary and hands it to each connection once. New
   channels and new subscribers start warm.
4. **Contexts are a cache.** The 16 busiest channels keep a long-lived
   compression context; the others are compressed against their history with
   a shared one. A channel with no subscribers keeps no state.

## Benchmarks (Node.js)

Node 24, `ws` 8, real chat messages from public IRC logs wrapped in a
chat-event envelope (about 500 bytes as JSON). Every run compares decoded
messages with the originals: zero mismatches.

### Broadcasting to 1,000 connections on one CPU

200 channels, each connection in 5–20 of them, 10 new connections per second.

| | `ws`, no compression | `ws` + permessage-deflate | `ws` + permessage-deflate, no context takeover | **`ws` + tinywire** |
|---|---:|---:|---:|---:|
| Highest passing rate (messages/s) | 2,000 | 250 | 250 | **1,500** |
| Bytes per delivered message | 503 | 105 | 333 | **78** |
| Server memory | 106–129 MB | 432–767 MB | 437–725 MB | **159–202 MB** |
| Server CPU per delivered message | 4.9 µs | 28–47 µs | 28–39 µs | **5.7 µs** |

A rate passes when every subscriber receives every message with p99 latency
under 50 ms. Bytes are what the server wrote to its sockets, WebSocket framing
included, per delivered message, at 250 messages per second, the highest rate
permessage-deflate passed. The `tinywire` figure includes everything new
connections download; over a longer run at 500 messages per second it was 70.

### Memory as connections grow

Channels = connections / 5, 500 messages per second. This is the chart above.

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

## What it costs

- **Plain JSON is faster.** `JSON.stringify` takes under 1 µs where `tinywire`
  takes 6 µs, and with no compression the server above reached 2,000
  messages per second against 1,500.
- **A new connection downloads state**: a dictionary (about 6 KB) plus 2–4 KB
  per channel, sent just before the first message on that channel.
- **One pause of about 35 ms** when the hub trains its dictionary, after the
  first 2,000 messages.
- **One message, or a handful per connection**: nothing to learn from; deflate
  is as good (371 vs 317 bytes for a single message).
- **A receiver keeps about 150 KB per active channel.**
- **A hub is single-threaded**, like the Node.js process it lives in.
- **In a browser a decode takes 4–10 µs** (Chromium 4, WebKit 5, Firefox 10),
  against about 2 µs in Node.js.

## Go

The Go package in this repository implements the same wire format: a Go hub
can feed JavaScript receivers and the other way round (checked both ways by
`bench/cmd/interop` and `js/test/interop.mjs`).

```sh
go get github.com/hungga1711/tinywire
```

```go
hub := tinywire.NewHub(tinywire.Options{})
hub.Subscribe("room:42", conn)   // conn has Send(frame []byte) error
hub.Publish("room:42", map[string]any{"type": "message", "text": "hello"})

rx := tinywire.NewReceiver(tinywire.Options{})
ev, err := rx.Decode(frame)      // ev is nil for frames that only carry state
```

`example/` holds a runnable server and client; `go test -bench .` measures a
publish to 64 subscribers (3.7 µs) and a decode (1.4 µs).

Linux, cgo and static libzstd 1.5+. Measured with a Go server on
gorilla/websocket, 1 CPU, synthetic chat, 10 new connections per second:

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

## Limits of these measurements

- Docker Desktop VM on a 4-core laptop; 5–20 second runs; rates are accurate
  to one step of the ladder (100, 250, 500, 1,000, 1,500, 2,000, 3,000 for
  Node.js; 500, 1,000, 2,000, 3,000, 4,000, 6,000 for Go).
- The server is pinned to one core; the load generator has the other three.
- Node.js runs stop at 5,000 connections: server and load generator share a
  6 GB VM.
- permessage-deflate uses `ws` defaults with `threshold: 0`, so that small
  messages are compressed too.
- Browsers: 20,000 events decoded and compared in headless Chromium, Firefox
  and WebKit (`js/test/browser.mjs`); the timing above is from that run.
- Real chat: nick, text and order are real; message ids and avatars are
  derived from them to fill a chat-event envelope.
- Right after many connections join at once, catch-up packets dominate: with
  25,000 fresh connections the Go server averaged 113 bytes per delivered
  message instead of 83.

## Repository layout

```
tinywire.go          Go package: Hub and Receiver
internal/codec      the binary encoding (Go)
internal/zstd       libzstd binding (Go)
example/            Go server and client
js/src              npm package: core.js (Hub, Receiver), codec.js, zstd.js
js/wasm             the C glue and build script for the WebAssembly modules
js/example, js/test, js/bench
bench/              everything behind the tables: scripts, Go commands, results
```

## Reproduce the tables

Needs Docker. The server is pinned to one core and the load generator to the
other three.

```sh
cd bench
./all.sh                     # about an hour; writes results/*.jsonl and docs/memory.svg
./node.sh results/x.jsonl "plain deflate tinywire" 1000 "250,500:20,1000,2000"   # one Node.js run
./go.sh results/y.jsonl < go.cfg                                                # the Go runs
```

The real-data runs read `bench/data/jsonl/*.jsonl`, built from
`irclogs.ubuntu.com` (#ubuntu, 2012-03-01 to 2012-04-14) and the first
1,000,000 lines of `ETHUSDT-aggTrades-2024-03-05` from `data.binance.vision`.
The WebAssembly modules are rebuilt with `js/wasm/build.sh` inside the
`emscripten/emsdk` image; the Go tests run with
`docker run --rm -v "$PWD":/src -w /src tinywire-bench go test ./...`.
