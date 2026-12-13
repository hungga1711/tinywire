// Benchmark server on the ws library; driven by bench/client.mjs.
//   MODE=plain      JSON text frames, no compression
//   MODE=deflate    permessage-deflate with context takeover (one zlib stream per connection)
//   MODE=deflate0   permessage-deflate without context takeover
//   MODE=zstd       JSON through one zstd stream per connection, binary frames
//   MODE=tinywire   tinywire binary frames, WebSocket compression off
import http from 'node:http';
import zlib from 'node:zlib';
import { WebSocketServer } from 'ws';
import { Hub } from '../src/index.js';
import { CHANNELS, loadEvents, subscriptionsOf, channelPicker, eventFor } from './workload.mjs';

const MODE = process.env.MODE || 'plain';
const events = loadEvents(process.env.DATA);
const pick = channelPicker(99);
const hub = MODE === 'tinywire' ? new Hub() : null;
const chans = Array.from({ length: CHANNELS }, () => ({ seq: 0, subs: new Set() }));
const sockets = [];
let joins = 0, dead = 0, compressing = 0;

const Z = zlib.constants;
const zstdParams = { [Z.ZSTD_c_compressionLevel]: 6, [Z.ZSTD_c_windowLog]: 18, [Z.ZSTD_c_hashLog]: 16, [Z.ZSTD_c_chainLog]: 16 };
// Driven the way ws drives permessage-deflate: write, flush, send what came out.
function zstdSender(ws) {
  const z = zlib.createZstdCompress({ params: zstdParams });
  const chunks = [];
  z.on('data', (c) => chunks.push(c));
  ws.on('close', () => z.destroy());
  return (text) => {
    compressing++;
    z.write(text);
    z.flush(Z.ZSTD_e_flush, () => {
      compressing--;
      if (ws.readyState === 1) ws.send(Buffer.concat(chunks.splice(0)));
    });
  };
}

const pmd = MODE === 'deflate' ? { threshold: 0 }
  : MODE === 'deflate0' ? { threshold: 0, serverNoContextTakeover: true, clientNoContextTakeover: true }
  : false;
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname === '/run') return run(+u.searchParams.get('rate'), +u.searchParams.get('dur')).then((r) => res.end(JSON.stringify(r)));
  res.end(JSON.stringify({ rss: process.memoryUsage().rss, conns: sockets.length }));
});
const wss = new WebSocketServer({ server, path: '/ws', perMessageDeflate: pmd, maxPayload: 1 << 20 });
wss.on('connection', (ws, req) => {
  const id = +new URL(req.url, 'http://x').searchParams.get('id');
  sockets.push(ws._socket);
  joins++;
  if (MODE === 'zstd') ws.sendZstd = zstdSender(ws);
  for (const c of subscriptionsOf(id)) {
    if (hub) hub.subscribe('c' + c, ws);
    else chans[c].subs.add(ws);
  }
  ws.on('error', () => {});
  ws.on('close', () => {
    dead++;
    if (hub) hub.remove(ws);
    else for (const c of chans) c.subs.delete(ws);
  });
});

const written = () => {
  let n = 0;
  for (const s of sockets) n += s.bytesWritten;
  return n;
};

function publish(c, sent) {
  const ch = chans[c];
  const ev = eventFor(events, c, ++ch.seq, sent);
  if (hub) return hub.publish('c' + c, ev);
  const text = JSON.stringify(ev);
  if (MODE === 'zstd') for (const ws of ch.subs) ws.sendZstd(text);
  else for (const ws of ch.subs) ws.send(text);
  return ch.subs.size;
}

function run(rate, durMs) {
  return new Promise((resolve) => {
    const n = Math.floor((rate * durMs) / 1000);
    const interval = 1000 / rate;
    const counts = new Array(CHANNELS).fill(0);
    const res = { updates: 0, deliveries: 0, max_lag_ms: 0, aborted: false, counts };
    const cpu0 = process.cpuUsage(), w0 = written(), j0 = joins;
    const start = performance.now(), wall0 = Date.now();
    let i = 0, rssMax = 0;
    const tick = () => {
      const now = performance.now() - start;
      let burst = 0;
      while (i < n && i * interval <= now && burst < 64) {
        const lag = now - i * interval;
        if (lag > res.max_lag_ms) res.max_lag_ms = lag;
        if (lag > 1000) { res.aborted = true; i = n; break; }
        const c = pick();
        res.deliveries += publish(c, wall0 + Math.round(i * interval));
        counts[c]++;
        res.updates++;
        i++;
        burst++;
      }
      if ((i & 1023) === 0) rssMax = Math.max(rssMax, process.memoryUsage().rss);
      if (i < n) return burst > 0 ? setImmediate(tick) : setTimeout(tick, 1);
      // let queued writes (and zlib work) drain before reading the counters
      const drain = () => {
        let pending = compressing;
        for (const s of sockets) pending += s.writableLength;
        if (MODE.startsWith('deflate')) for (const ws of wss.clients) pending += ws.bufferedAmount;
        if (pending > 0 && performance.now() - start < durMs + 5000) return setTimeout(drain, 20);
        const cpu = process.cpuUsage(cpu0);
        Object.assign(res, {
          wall_ms: performance.now() - start, cpu_ms: (cpu.user + cpu.system) / 1000, wire_bytes: written() - w0,
          rss: Math.max(rssMax, process.memoryUsage().rss), conns: sockets.length - dead, dead, joins: joins - j0,
          hub: hub ? hub.getStats() : null,
        });
        resolve(res);
      };
      drain();
    };
    tick();
  });
}

server.listen(8080, () => console.log(`server mode=${MODE} channels=${CHANNELS}`));
