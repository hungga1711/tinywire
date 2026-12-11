// Cross-language check of the wire format (see cmd/interop in the Go module).
//   node test/interop.mjs gen file.json     a JS hub records what each peer is sent
//   node test/interop.mjs check file.json   a JS receiver decodes what a Go hub recorded
import fs from 'node:fs';
import assert from 'node:assert/strict';
import { Hub, Receiver } from '../src/index.js';

const [mode, file] = process.argv.slice(2);
if (mode === 'check') {
  const peers = JSON.parse(fs.readFileSync(file, 'utf8'));
  let total = 0;
  peers.forEach((p, n) => {
    const rx = new Receiver();
    const got = [];
    for (const f of p.frames) {
      const ev = rx.decode(Buffer.from(f, 'base64'));
      if (ev) got.push(ev);
    }
    assert.deepEqual(got, p.events, `peer ${n}`);
    total += got.length;
    rx.close();
  });
  console.log(`js receiver: ${peers.length} peers, ${total} events match`);
} else {
  let seed = 7;
  const rnd = (n) => (seed = (seed * 1103515245 + 12345) >>> 0) % n;
  const words = 'alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron'.split(' ');
  const hub = new Hub({ dictAfter: 400, contexts: 2 });
  const peers = [];
  const add = () => {
    const p = { frames: [], events: [], subs: new Set(), send(f) { p.frames.push(Buffer.from(f).toString('base64')); } };
    for (let i = 0; i < 4; i++) if (i === 0 || rnd(2) === 0) { hub.subscribe('room:' + i, p); p.subs.add(i); }
    peers.push(p);
  };
  add(); add();
  for (let seq = 1; seq <= 1500; seq++) {
    if (seq % 150 === 0) add();
    const i = rnd(4), u = rnd(9);
    let content = '';
    for (let k = 0, n = 2 + rnd(14); k < n; k++) content += (k ? ' ' : '') + words[rnd(words.length)];
    const ev = {
      t: 'MESSAGE_CREATE', s: seq, ratio: seq / 7,
      d: {
        id: String(1100000000000000000n + BigInt(seq) * 4194304n), content, ts: 1700000000000 + seq * 41, pinned: seq % 9 === 0,
        author: { id: '11000000000000000' + (10 + u), username: 'usér' + u },
        mentions: [], ref: null, tags: ['a', seq % 3],
      },
    };
    hub.publish('room:' + i, ev);
    for (const p of peers) if (p.subs.has(i)) p.events.push({ channel: 'room:' + i, data: ev });
  }
  fs.writeFileSync(file, JSON.stringify(peers.map(({ frames, events }) => ({ frames, events }))));
  console.log(`js hub: ${peers.length} peers recorded`);
}
