// Shared by the benchmarks: the events, who subscribes to what, and which
// event is message number seq of a channel.
import fs from 'node:fs';

export const CHANNELS = +(process.env.NCH || 200);

function random(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Chat events with a skewed vocabulary and a few dozen authors.
export function syntheticChat(n, seed = 1) {
  const rnd = random(seed);
  const syllables = 'ka to mi ren sol va de li no ra chi ban gu pe ze fo ti lu ma ne'.split(' ');
  const word = () => Array.from({ length: 1 + Math.floor(rnd() * 3) }, () => syllables[Math.floor(rnd() * syllables.length)]).join('');
  const words = Array.from({ length: 3000 }, word);
  const hex = () => Array.from({ length: 32 }, () => '0123456789abcdef'[Math.floor(rnd() * 16)]).join('');
  const users = Array.from({ length: 50 }, (_, i) => ({ id: String(1100000000000000000n + BigInt(Math.floor(rnd() * 1e15))), username: word() + i, avatar: hex() }));
  const out = [];
  let ts = 1700000000000;
  for (let i = 0; i < n; i++) {
    ts += 20 + Math.floor(rnd() * 60);
    const id = (BigInt(ts - 1420070400000) << 22n) | BigInt(i & 0xfff);
    const content = Array.from({ length: 3 + Math.floor(rnd() * rnd() * 30) }, () => words[Math.floor(rnd() ** 3 * words.length)]).join(' ');
    out.push({
      t: 'MESSAGE_CREATE', s: i + 1, op: 0,
      d: {
        id: String(id), channel_id: '1187402659336241235', guild_id: '1187402658040193064',
        author: users[Math.floor(rnd() ** 2 * users.length)], content, ts, nonce: String(id + 4194304n),
        type: 0, flags: 0, pinned: false, tts: false, mention_everyone: false, mentions: [],
      },
    });
  }
  return out;
}

// Events from a JSON-lines file, or synthetic chat when no file is given.
export function loadEvents(path, limit = 5000) {
  if (!path) return syntheticChat(limit);
  return fs.readFileSync(path, 'utf8').split('\n', limit).filter(Boolean).map((l) => JSON.parse(l));
}

// Connection id subscribes to 5-20 of the channels.
export function subscriptionsOf(id) {
  const rnd = random(id * 7919 + 13);
  const want = Math.min(CHANNELS, 5 + Math.floor(rnd() * 16));
  const set = new Set();
  while (set.size < want) set.add(Math.floor(rnd() * CHANNELS));
  return [...set];
}

// Channel activity is skewed: a few busy channels and a long quiet tail.
export function channelPicker(seed) {
  const rnd = random(seed);
  const cumulative = [];
  let sum = 0;
  for (let i = 0; i < CHANNELS; i++) cumulative.push((sum += (i + 4) ** -1.2));
  return () => {
    const x = rnd() * sum;
    return cumulative.findIndex((c) => c >= x);
  };
}

export function eventFor(events, channel, seq, sent) {
  return { ...events[(channel * 25 + seq) % events.length], s: seq, ch: channel, sent };
}
