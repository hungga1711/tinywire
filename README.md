<h1 align="center">tinywire</h1>

<p align="center"><b>Compress WebSocket broadcasts once per channel, not once per connection.</b></p>

<p align="center">
  <a href="https://github.com/hungga1711/tinywire/actions/workflows/ci.yml"><img src="https://github.com/hungga1711/tinywire/actions/workflows/ci.yml/badge.svg" alt="ci"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT license"></a>
</p>

<table align="center">
  <tr>
    <td align="center"><h1>6×</h1><b>more messages per second</b><br><sub>1,500 vs 250</sub></td>
    <td align="center"><h1>6×</h1><b>less server memory</b><br><sub>232 MB vs 1.4 GB, 5,000 connections</sub></td>
    <td align="center"><h1>19×</h1><b>faster to decode</b><br><sub>2.3 µs vs 44.6 µs per message</sub></td>
    <td align="center"><h1>26%</h1><b>fewer bytes</b><br><sub>78 vs 105 per message</sub></td>
  </tr>
</table>

<p align="center"><sub>Against <code>ws</code> with permessage-deflate, on one CPU core, with real chat messages. 6× fewer bytes than plain JSON.</sub></p>

```sh
npm install tinywire
```

```js
const hub = new Hub();
hub.subscribe('room:42', ws);                           // any WebSocket
hub.publish('room:42', { author: 'ada', text: 'hello' }); // any JSON-like object
```

Each message is encoded and compressed once, and every subscriber of the
channel receives the same bytes. No schema, no native build, works with the
WebSocket library you already use, in Node.js and browsers.

![tinywire against ws with and without permessage-deflate: memory, throughput and bytes](docs/chart.svg)

Broadcasting to 1,000 connections from one CPU core:

| | `ws` | `ws` + permessage-deflate | **`ws` + tinywire** |
|---|---:|---:|---:|
| Messages per second | 2,000 | 250 | **1,500** |
| Bytes per message | 503 | 105 | **78** |
| Server memory, 1,000 connections | 107 MB | 609–767 MB | **188 MB** |
| Server memory, 5,000 connections | 157 MB | 1,419–1,524 MB | **232 MB** |

Every decoded message was checked against the original. [All benchmarks →](docs/benchmarks.md)

## How it works

```
permessage-deflate                           tinywire

message ─┬─ compress ─▶ client 1             message ─ compress once ─┬─▶ client 1
         ├─ compress ─▶ client 2                                      ├─▶ client 2
         └─ compress ─▶ client 1,000                                  └─▶ client 1,000

1,000 compressions per message               1 compression per message
1,000 compression contexts in memory         1 shared context per channel
```

Everyone on a channel sees the same messages, so tinywire encodes each one
once and hands the same bytes to every subscriber. Three things make those
bytes small:

```js
hub.publish('room:42', { author: 'ada', text: 'hello',       ts: 1700000000000 });
hub.publish('room:42', { author: 'ada', text: 'hello again', ts: 1700000000950 });
```

1. **Field names travel once.** The first message describes its structure
   (`author`, `text`, `ts`); the second one carries only values.
2. **Values are sent as changes.** `ts` goes out as `+950` instead of thirteen
   digits, and `'ada'` as a one-byte reference to the last time it was sent.
3. **What is left goes through one zstd stream per channel**, which remembers
   earlier messages and starts from a dictionary learned from your own traffic.

Someone who joins later first receives a catch-up packet of a few kilobytes,
and the stream restarts from a short history that all subscribers share, so
everybody keeps receiving identical bytes.

## Use

Node.js 18+ and browsers. WebAssembly inside, nothing to compile.


Server, with [`ws`](https://github.com/websockets/ws):

```js
import { WebSocketServer } from 'ws';
import { Hub } from 'tinywire';

const hub = new Hub();
const wss = new WebSocketServer({ port: 8080, perMessageDeflate: false });

wss.on('connection', (ws) => {
  hub.subscribe('room:42', ws);
  ws.on('close', () => hub.remove(ws));
});

hub.publish('room:42', { type: 'message', author: 'ada', text: 'hello', ts: Date.now() });
```

Client, in a browser or Node.js:

```js
import { Receiver } from 'tinywire/receiver';

const rx = new Receiver();
const ws = new WebSocket('ws://localhost:8080');
ws.binaryType = 'arraybuffer';

ws.onmessage = (m) => {
  const ev = rx.decode(m.data); // null for frames that only carry state
  if (ev) console.log(ev.channel, ev.data);
};
```

Pass any JSON-like object; the same object comes out on the other side. No
schema files. tinywire hands you frames and you send them, so it works with
`ws`, uWebSockets.js, Socket.IO, or any transport that keeps messages in order.

<details>
<summary>Reconnects and slow clients</summary>

A reconnecting client keeps its dictionary, and a client that falls behind is
dropped instead of filling the server's memory.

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

A damaged frame makes `decode` throw; close the connection then.
</details>

## Try it

```sh
git clone https://github.com/hungga1711/tinywire && cd tinywire/js && npm install
node example/server.mjs      # in another terminal: node example/client.mjs
npm run bench                # bytes and CPU per message, against JSON and deflate
npm run bench:fanout         # a ws server with 1,000 clients, three ways
```

In the example, every message after the first is 15 bytes on the wire.

## Per message

225,882 real chat messages on one stream, Node.js:

| | JSON | deflate stream | zstd stream | **tinywire** |
|---|---:|---:|---:|---:|
| Bytes | 466 | 83.7 | 85.9 | **55.1** |
| Encode | 0.8 µs | 53.8 µs | 47.3 µs | **6.5 µs** |
| Decode | 1.1 µs | 44.6 µs | 44.5 µs | **2.3 µs** |

## What it costs

- **Plain JSON is faster**: under 1 µs to encode against 6 µs, and 2,000
  messages per second against 1,500 in the table above.
- **A new connection downloads state**: a 6 KB dictionary once, plus 2–4 KB per
  channel.
- **One 35 ms pause** when the hub trains its dictionary, after the first 2,000
  messages.
- **A receiver keeps about 150 KB per channel** it listens to.
- **A single message, or a handful per connection**, compresses no better than
  deflate.

## Go

The Go package speaks the same wire format; a Go hub can feed JavaScript
receivers and the other way round.

```sh
go get github.com/hungga1711/tinywire
```

```go
hub := tinywire.NewHub(tinywire.Options{})
hub.Subscribe("room:42", conn) // conn has Send(frame []byte) error
hub.Publish("room:42", map[string]any{"type": "message", "text": "hello"})

rx := tinywire.NewReceiver(tinywire.Options{})
ev, err := rx.Decode(frame)
```

On one core with 1,000 connections it passes 3,000 messages per second in
70–78 MB, where a zstd stream per connection passes 500 in 805–882 MB.
Linux, cgo and static libzstd 1.5+. Examples are in [`example/`](example).

## Status

Prototype: the wire format will change, and the package is not on npm yet
(install from `js/` in this repository until it is). Tested in Node.js 18–24,
Chromium, Firefox and WebKit.

[Benchmarks and how to reproduce them](docs/benchmarks.md) · [MIT license](LICENSE)
