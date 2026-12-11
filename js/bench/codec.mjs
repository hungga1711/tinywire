// One stream: bytes and CPU per message for JSON, deflate, zstd and tinywire.
// One long-lived receiver; a new subscriber joins every 1,000 messages.
//
//   node bench/codec.mjs                       100,000 synthetic chat events
//   node bench/codec.mjs events.jsonl [limit]  your own events, one JSON object per line
//   --json                                     rows at 1, 1k, 100k, 1M and the end, as JSON lines
import fs from 'node:fs';
import zlib from 'node:zlib';
import assert from 'node:assert/strict';
import { Hub, Receiver } from '../src/index.js';
import { syntheticChat } from './workload.mjs';

const args = process.argv.slice(2).filter((a) => a !== '--json');
const asJson = process.argv.includes('--json');
const [file, limit = file ? Infinity : 100000] = args;
const C = zlib.constants;
const now = () => process.hrtime.bigint();

function* fileEvents(path) {
  const fd = fs.openSync(path, 'r');
  const buf = Buffer.alloc(4 << 20);
  let rest = '';
  for (let n; (n = fs.readSync(fd, buf, 0, buf.length, null)) > 0; ) {
    const lines = (rest + buf.toString('utf8', 0, n)).split('\n');
    rest = lines.pop();
    for (const l of lines) yield JSON.parse(l);
  }
  if (rest) yield JSON.parse(rest);
}

// A zlib stream driven the way the ws library drives permessage-deflate: write, flush, collect.
function stream(s, flushFlag) {
  const chunks = [];
  s.on('data', (c) => chunks.push(c));
  return (buf) => new Promise((resolve) => {
    s.write(buf);
    s.flush(flushFlag, () => resolve(Buffer.concat(chunks.splice(0))));
  });
}

const zstdParams = { [C.ZSTD_c_compressionLevel]: 6, [C.ZSTD_c_windowLog]: 18, [C.ZSTD_c_hashLog]: 16, [C.ZSTD_c_chainLog]: 16 };
const deflate = stream(zlib.createDeflateRaw(), C.Z_SYNC_FLUSH), inflate = stream(zlib.createInflateRaw(), C.Z_SYNC_FLUSH);
const hasZstd = typeof zlib.createZstdCompress === 'function';
const zstd = hasZstd && stream(zlib.createZstdCompress({ params: zstdParams }), C.ZSTD_e_flush);
const unzstd = hasZstd && stream(zlib.createZstdDecompress(), C.ZSTD_e_flush);

const hub = new Hub();
const rx = new Receiver();
const steady = { frames: [], send(f) { this.frames.push(f); } };
hub.subscribe('room', steady);
let joins = 0, joinErrors = 0;

// Each mode: encode(text, event) -> bytes on the wire, decode(bytes) -> text.
const modes = [
  { name: 'json', encode: (s) => Buffer.from(s), decode: (b) => b.toString() },
  { name: 'deflate per message', encode: (s) => zlib.deflateRawSync(s), decode: (b) => zlib.inflateRawSync(b).toString() },
  // permessage-deflate drops the 4-byte tail of every flush
  { name: 'deflate stream', encode: async (s) => deflate(Buffer.from(s)), decode: async (b) => (await inflate(b)).toString(), overhead: -4 },
  hasZstd && { name: 'zstd stream', encode: async (s) => zstd(Buffer.from(s)), decode: async (b) => (await unzstd(b)).toString() },
].filter(Boolean).map((m) => ({ overhead: 0, ...m, bytes: 0, enc: 0n, dec: 0n, errors: 0 }));
const tinywire = { name: 'tinywire', bytes: 0, enc: 0n, dec: 0n, errors: 0 };

// A newcomer must be able to decode the message published right after it joined.
function publishWithJoin(event) {
  const newcomer = { frames: [], send(f) { this.frames.push(f); } };
  hub.subscribe('room', newcomer);
  hub.publish('room', event);
  const r = new Receiver();
  try {
    assert.deepStrictEqual(newcomer.frames.map((f) => r.decode(f)).at(-1).data, event);
  } catch {
    joinErrors++;
  }
  r.close();
  hub.remove(newcomer);
  joins++;
}

let done = 0;
async function run(events) {
  const texts = events.map((e) => JSON.stringify(e));
  for (const m of modes) {
    const wire = new Array(events.length);
    let t = now();
    for (let i = 0; i < events.length; i++) wire[i] = await m.encode(JSON.stringify(events[i]));
    m.enc += now() - t;
    for (const b of wire) m.bytes += b.length + m.overhead;
    t = now();
    for (let i = 0; i < events.length; i++) {
      const s = await m.decode(wire[i]);
      JSON.parse(s);
      if (s !== texts[i]) m.errors++;
    }
    m.dec += now() - t;
  }

  steady.frames = [];
  let t = now(), paused = 0n;
  for (let i = 0; i < events.length; i++) {
    if ((done + i) % 1000 === 0 && done + i > 0) {
      const t0 = now();
      publishWithJoin(events[i]);
      paused += now() - t0;
    } else hub.publish('room', events[i]);
  }
  tinywire.enc += now() - t - paused;
  for (const f of steady.frames) tinywire.bytes += f.length;
  t = now();
  const got = steady.frames.map((f) => rx.decode(f)).filter(Boolean);
  tinywire.dec += now() - t;
  got.forEach((ev, i) => {
    try { assert.deepStrictEqual(ev.data, events[i]); } catch { tinywire.errors++; }
  });
  if (got.length !== events.length) tinywire.errors++;
  done += events.length;
}

const rows = () => [...modes, tinywire].map((m) => ({
  mode: m.name, messages: done, bytes: m.bytes, bytes_per_msg: m.bytes / done,
  enc_us: Number(m.enc) / 1000 / done, dec_us: Number(m.dec) / 1000 / done, errors: m.errors,
}));

const marks = new Set([1, 1000, 100000, 1000000]);
let batch = [];
for (const event of file ? fileEvents(file) : syntheticChat(+limit)) {
  if (done + batch.length >= limit) break;
  batch.push(event);
  if (batch.length === 256 || marks.has(done + batch.length)) {
    await run(batch);
    batch = [];
    if (asJson && marks.has(done)) for (const r of rows()) console.log(JSON.stringify(r));
  }
}
if (batch.length) await run(batch);

if (asJson) {
  if (!marks.has(done)) for (const r of rows()) console.log(JSON.stringify(r));
} else {
  console.log(`${done} messages${file ? ' from ' + file : ' of synthetic chat'}, ${joins} joins (${joinErrors} failed)`);
  console.table(Object.fromEntries(rows().map((r) => [r.mode, {
    'bytes/msg': +r.bytes_per_msg.toFixed(1), 'encode µs': +r.enc_us.toFixed(2), 'decode µs': +r.dec_us.toFixed(2), mismatches: r.errors,
  }])));
}
