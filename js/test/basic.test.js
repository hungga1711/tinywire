import test from 'node:test';
import assert from 'node:assert/strict';
import { Hub, Receiver } from '../src/index.js';
import { Receiver as SmallReceiver } from '../src/receiver.js';

// A connection that decodes every frame as it arrives.
function peer(R = Receiver) {
  const rx = new R();
  const p = { rx, got: [], bytes: 0, send(f) { p.bytes += f.length; const ev = rx.decode(f); if (ev) p.got.push(ev); } };
  return p;
}

let seed = 42;
const rnd = (n) => (seed = (seed * 1103515245 + 12345) >>> 0) % n;
const words = 'the quick brown fox jumps over lazy dog and runs far away from here today'.split(' ');
function event(seq, ch) {
  const u = rnd(8);
  let text = '';
  for (let i = 0, n = 3 + rnd(12); i < n; i++) text += (i ? ' ' : '') + words[rnd(words.length)];
  return {
    t: 'MESSAGE_CREATE', s: seq,
    d: {
      id: String(1100000000000000000n + BigInt(seq) * 4194304n), channel_id: '118740265933624' + (1000 + ch),
      author: { id: '11000000000000000' + (10 + u), username: 'user' + u, bot: u === 3 },
      content: text, ts: 1700000000000 + seq * 37, score: seq / 8, mentions: u === 1 ? ['a', 'b'] : [], ref: null,
    },
  };
}

for (const contexts of [16, 2, 0]) {
  test(`round trip, contexts=${contexts}`, () => {
    seed = 42;
    const hub = new Hub({ dictAfter: 500, contexts });
    const nch = 6;
    const peers = [], subs = new Map(), wants = new Map();
    const join = (p, ch) => { hub.subscribe(ch, p); subs.get(p).add(ch); };
    const newPeer = (R) => {
      const p = peer(R);
      peers.push(p); subs.set(p, new Set()); wants.set(p, []);
      for (let i = 0; i < nch; i++) if (rnd(2) === 0) join(p, 'room:' + i);
      return p;
    };
    for (let i = 0; i < 5; i++) newPeer();
    for (let seq = 1; seq <= 3000; seq++) {
      if (seq % 97 === 0) newPeer(seq % 2 ? Receiver : SmallReceiver);
      if (seq % 211 === 0) {
        const p = peers[rnd(peers.length)], ch = 'room:' + rnd(nch);
        if (subs.get(p).has(ch)) { hub.unsubscribe(ch, p); p.rx.forget(ch); subs.get(p).delete(ch); } else join(p, ch);
      }
      const i = rnd(nch), ch = 'room:' + i, ev = event(seq, i);
      hub.publish(ch, ev);
      for (const p of peers) if (subs.get(p).has(ch)) wants.get(p).push({ channel: ch, data: ev });
    }
    for (const p of peers) assert.deepEqual(p.got, wants.get(p));
    const st = hub.getStats();
    assert.ok(st.dictBytes > 0, 'dictionary was sent');
    console.log(`  ${peers.length} peers, ${st.deliveries} deliveries, ${(st.messageBytes / st.deliveries).toFixed(1)} bytes each` +
      ` (${((st.messageBytes + st.catchupBytes + st.dictBytes) / st.deliveries).toFixed(1)} with catch-up and dictionary)`);
    for (const p of peers) p.rx.close();
    hub.close();
  });
}

test('values', () => {
  const hub = new Hub();
  const a = peer();
  hub.subscribe('x', a);
  const big = 9007199254740993n;
  const evs = [
    { n: 1, neg: -5, f: 1.5, ok: true, s: 'hello', u: 'héllo wörld ✓ 😀', long: 'x'.repeat(5000) },
    { list: [1, 'two', null, { a: 1 }], none: null, empty: {}, 'a.b': { c: 1 }, d: new Date(0) },
    { big, id: '9223372036854775807', id0: '0123', huge: '99999999999999999999', nan: NaN },
    { n: -(2 ** 53) + 1, m: 2 ** 53 - 1 }, { n: 2 ** 53 - 1, m: -(2 ** 53) + 1 },
  ];
  for (const e of evs) hub.publish('x', e);
  assert.deepEqual(a.got[0].data, evs[0]);
  assert.deepEqual(a.got[1].data, { ...evs[1], d: '1970-01-01T00:00:00.000Z' });
  assert.deepEqual(a.got[2].data, { ...evs[2], nan: null });
  assert.deepEqual(a.got[3].data, evs[3]);
  assert.deepEqual(a.got[4].data, evs[4]);
  assert.equal(hub.publish('nobody', { a: 1 }), 0);
  let dropped;
  const hub2 = new Hub({ onDrop: (c) => (dropped = c) });
  const bad = { send() { throw new Error('closed'); } };
  hub2.subscribe('x', bad);
  hub2.publish('x', { a: 1 });
  assert.equal(dropped, bad);
  assert.equal(hub2.getStats().channels, 0);
});

test('a reconnecting client keeps its dictionary', () => {
  const hub = new Hub({ dictAfter: 50 });
  const first = peer();
  hub.subscribe('x', first);
  for (let i = 0; i < 60; i++) hub.publish('x', event(i, 0));
  assert.ok(first.rx.dictId !== 0);
  hub.remove(first);

  first.rx.reset();
  const again = { bytes: 0, got: [], send(f) { this.bytes += f.length; const ev = first.rx.decode(f); if (ev) this.got.push(ev); } };
  hub.resume(again, first.rx.dictId);
  hub.subscribe('x', again);
  const fresh = peer();
  hub.subscribe('x', fresh);
  const ev = event(61, 0);
  hub.publish('x', ev);
  assert.deepEqual(again.got[0].data, ev);
  assert.deepEqual(fresh.got[0].data, ev);
  assert.ok(fresh.bytes - again.bytes > 1000, 'the dictionary was not sent again');

  const stale = peer();
  stale.rx.dict = first.rx.dict;
  const other = new Hub();
  other.resume(stale, 12345);
  other.subscribe('x', stale);
  other.publish('x', ev);
  assert.deepEqual(stale.got[0].data, ev);
});

test('a slow consumer is dropped', () => {
  let dropped;
  const hub = new Hub({ maxBuffered: 1000, onDrop: (c, err) => (dropped = [c, err.message]) });
  const slow = { bufferedAmount: 5000, send() {} }, ok = peer();
  hub.subscribe('x', slow);
  hub.subscribe('x', ok);
  assert.equal(hub.publish('x', { a: 1 }), 1);
  assert.deepEqual(dropped, [slow, 'tinywire: slow consumer']);
});

test('damaged frames are rejected, not trusted', () => {
  seed = 7;
  const hub = new Hub({ dictAfter: 100 });
  const frames = [];
  hub.subscribe('x', { send: (f) => frames.push(f) });
  for (let i = 0; i < 300; i++) hub.publish('x', event(i, 0));
  let rejected = 0;
  for (let round = 0; round < 4000; round++) {
    const rx = new Receiver();
    try {
      for (const f of frames.slice(0, 120 + rnd(180))) {
        let g = f;
        if (rnd(40) === 0) {
          g = f.slice(0, rnd(3) === 0 ? rnd(f.length) : f.length);
          for (let k = rnd(4); k >= 0 && g.length > 0; k--) g[rnd(g.length)] = rnd(256);
        }
        rx.decode(g);
      }
    } catch (err) {
      assert.match(err.message, /^tinywire: |JSON|Unexpected/);
      rejected++;
    }
    rx.close();
  }
  assert.ok(rejected > 1000);
  assert.ok(process.memoryUsage().rss < 1 << 30);
});
