// Load generator for bench/server.mjs: WORKERS processes share CONNS
// connections; a subset decodes every message and compares it with the
// expected event.
import { fork } from 'node:child_process';
import zlib from 'node:zlib';
import { WebSocket } from 'ws';
import assert from 'node:assert/strict';
import { Receiver } from '../src/index.js';
import { loadEvents, subscriptionsOf, eventFor } from './workload.mjs';

const HOST = process.env.HOST || 'bench-server';
const MODE = process.env.MODE || 'plain';
const CONNS = +(process.env.CONNS || 1000);
const WORKERS = +(process.env.WORKERS || 3);
const VERIFY = +(process.env.VERIFY || 32);
const JOINRATE = +(process.env.JOINRATE || 10);

if (process.send) worker(); else main();

// One zstd stream per connection: each frame is flushed, so it decodes to one JSON text.
function zstdReader(fail) {
  const z = zlib.createZstdDecompress();
  const chunks = [];
  z.on('data', (c) => chunks.push(c));
  z.on('error', (e) => fail(e.message));
  return (frame, done) => {
    z.write(frame);
    z.flush(zlib.constants.ZSTD_e_flush, () => {
      try { done(JSON.parse(Buffer.concat(chunks.splice(0)).toString())); } catch (e) { fail(e.message); }
    });
  };
}

function worker() {
  const events = loadEvents(process.env.DATA);
  const conns = [];
  const hist = new Uint32Array(2002);
  let errs = 0, firstErr = '';
  const fail = (m) => { errs++; if (!firstErr) firstErr = String(m); };
  function open(id, verify, tracked) {
    return new Promise((resolve) => {
      const ws = new WebSocket(`ws://${HOST}:8080/ws?id=${id}`, { perMessageDeflate: MODE.startsWith('deflate') });
      const c = { id, subs: subscriptionsOf(id), msgs: 0, tracked, seq: new Map() };
      const rx = MODE === 'tinywire' && verify ? new Receiver() : null;
      const unzstd = MODE === 'zstd' && verify ? zstdReader(fail) : null;
      ws.on('open', () => { conns.push(c); resolve(true); });
      ws.on('error', () => resolve(false));
      ws.on('message', (data, isBinary) => {
        let ev;
        if (MODE === 'tinywire') {
          if (rx === null) {
            if (data[0] === 1 || data[0] === 4) c.msgs++;
            return;
          }
          try { ev = rx.decode(data); } catch (e) { return fail(e.message); }
          if (ev === null) return;
          ev = ev.data;
        } else if (!verify) {
          c.msgs++;
          return;
        } else if (MODE === 'zstd') {
          return unzstd(data, check);
        } else {
          try { ev = JSON.parse(data.toString()); } catch (e) { return fail(e.message); }
        }
        check(ev);
      });
      function check(ev) {
        c.msgs++;
        const lat = Date.now() - ev.sent;
        hist[lat < 0 ? 0 : lat > 2000 ? 2001 : lat]++;
        const last = c.seq.get(ev.ch);
        if (last !== undefined && ev.s !== last + 1) fail(`channel ${ev.ch}: got ${ev.s} after ${last}`);
        c.seq.set(ev.ch, ev.s);
        try { assert.deepStrictEqual(ev, eventFor(events, ev.ch, ev.s, ev.sent)); } catch { fail(`channel ${ev.ch} message ${ev.s} differs`); }
      }
    });
  }
  process.on('message', async (m) => {
    if (m.op === 'connect') {
      let ok = 0;
      for (let i = 0; i < m.ids.length; i += 16) {
        const r = await Promise.all(m.ids.slice(i, i + 16).map((id) => open(id, m.verify.includes(id), true)));
        ok += r.filter(Boolean).length;
      }
      process.send({ op: 'connected', ok });
    } else if (m.op === 'join') {
      open(m.id, m.id % 4 === 0, false); // every fourth newcomer checks what it receives
    } else if (m.op === 'reset') {
      for (const c of conns) { c.msgs = 0; c.tracked = true; }
      hist.fill(0);
      process.send({ op: 'reset' });
    } else if (m.op === 'report') {
      let short = 0;
      for (const c of conns) {
        if (!c.tracked) continue;
        let want = 0;
        for (const ch of c.subs) want += m.counts[ch];
        if (c.msgs !== want) short++;
      }
      process.send({ op: 'report', short, errs, firstErr, hist: Array.from(hist) });
    }
  });
}

async function main() {
  const ws = [];
  for (let w = 0; w < WORKERS; w++) ws.push(fork(new URL(import.meta.url).pathname));
  const ask = (w, msg, op) => new Promise((res) => {
    const h = (m) => { if (m.op === op) { w.off('message', h); res(m); } };
    w.on('message', h);
    w.send(msg);
  });
  const get = async (path) => (await fetch(`http://${HOST}:8080${path}`)).json();
  for (let i = 0; ; i++) {
    try { await get('/stats'); break; } catch { if (i > 100) throw new Error('server not ready'); await new Promise((r) => setTimeout(r, 200)); }
  }
  const step = Math.floor(CONNS / VERIFY);
  // spread the verifying connections over the worker processes
  const verify = Array.from({ length: VERIFY }, (_, i) => Math.min(CONNS - 1, i * step + (i % WORKERS)));
  const ids = Array.from({ length: WORKERS }, () => []);
  for (let id = 0; id < CONNS; id++) ids[id % WORKERS].push(id);
  const ok = await Promise.all(ws.map((w, i) => ask(w, { op: 'connect', ids: ids[i], verify }, 'connected')));
  const connected = ok.reduce((a, m) => a + m.ok, 0);
  if (connected !== CONNS) { console.log(JSON.stringify({ mode: MODE, error: `only ${connected} of ${CONNS} connected` })); process.exit(1); }
  await new Promise((r) => setTimeout(r, 500));
  const warm = await get(`/run?rate=400&dur=${process.env.WARM || 10000}`);
  console.log(JSON.stringify({ mode: MODE, warmup: true, rss_mb: warm.rss / 1048576, conns: warm.conns }));
  await new Promise((r) => setTimeout(r, 1000));

  let nextId = CONNS, failures = 0;
  for (const spec of (process.env.RATES || '500:20,1000,2000').split(',')) {
    const [rate, secs] = spec.split(':').map(Number);
    const dur = (secs || +(process.env.DUR || 5)) * 1000;
    for (let attempt = 0; attempt < 2; attempt++) {
      await Promise.all(ws.map((w) => ask(w, { op: 'reset' }, 'reset')));
      const timer = JOINRATE > 0 ? setInterval(() => { const id = nextId++; ws[id % WORKERS].send({ op: 'join', id }); }, 1000 / JOINRATE) : null;
      const res = await get(`/run?rate=${rate}&dur=${dur}`);
      clearInterval(timer);
      let rep;
      for (let wait = 0; wait < 50; wait++) {
        await new Promise((r) => setTimeout(r, 100));
        rep = await Promise.all(ws.map((w) => ask(w, { op: 'report', counts: res.counts }, 'report')));
        if (rep.every((r) => r.short === 0) && wait >= 2) break;
      }
      const hist = new Array(2002).fill(0);
      let short = 0, errs = 0, firstErr = '', total = 0;
      for (const r of rep) {
        short += r.short; errs += r.errs; firstErr ||= r.firstErr;
        r.hist.forEach((v, i) => { hist[i] += v; total += v; });
      }
      const pct = (p) => { let acc = 0; for (let i = 0; i < hist.length; i++) { acc += hist[i]; if (acc >= total * p) return i; } return -1; };
      const p99 = total ? pct(0.99) : -1;
      const pass = !res.aborted && short === 0 && errs === 0 && res.dead === 0 && p99 >= 0 && p99 <= 50;
      console.log(JSON.stringify({
        mode: MODE, conns: CONNS, rate, dur_s: dur / 1000, attempt, pass, short, verify_errs: errs, first_err: firstErr,
        updates: res.updates, deliveries: res.deliveries, fanout: res.deliveries / Math.max(res.updates, 1),
        p50_ms: total ? pct(0.5) : -1, p99_ms: p99, wire_bytes_per_msg: res.wire_bytes / Math.max(res.deliveries, 1),
        cpu_pct: (100 * res.cpu_ms) / res.wall_ms, cpu_us_per_msg: (1000 * res.cpu_ms) / Math.max(res.deliveries, 1),
        rss_mb: res.rss / 1048576, max_lag_ms: res.max_lag_ms, aborted: res.aborted, dead: res.dead, joins: res.joins, hub: res.hub,
        lat_samples: total,
      }));
      if (pass) { failures = 0; break; }
      failures++;
    }
    if (failures >= 2) break;
  }
  for (const w of ws) w.kill();
  process.exit(0);
}
