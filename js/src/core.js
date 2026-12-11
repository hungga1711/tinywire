import { Encoder, Decoder, Writer } from './codec.js';

// Frame types, the first byte of every frame.
const FRAME_START = 1; // a message that starts a new compressed stream from dictionary + history
const FRAME_CATCHUP = 2; // a channel's name, encoder state and history, for a new subscriber
const FRAME_DICT = 3; // the dictionary; an empty one tells the receiver to drop its own
const FRAME_CONTINUE = 4; // a message that continues the channel's stream

const MAX_MESSAGE = 4 << 20;
const NONE = new Uint8Array(0);
const utf8 = new TextEncoder();
const text = new TextDecoder();

function uvarint(v) {
  const out = [];
  for (; v >= 0x80; v = Math.floor(v / 0x80)) out.push((v % 0x80) | 0x80);
  out.push(v);
  return out;
}

function readUvarint(p, at) {
  let v = 0, mul = 1;
  for (let i = at; i < p.length && i < at + 8; i++, mul *= 0x80) {
    v += (p[i] & 0x7f) * mul;
    if (p[i] < 0x80) return [v, i + 1];
  }
  throw new Error('tinywire: malformed frame');
}

function concat(head, body) {
  const out = new Uint8Array(head.length + body.length);
  out.set(head);
  out.set(body, head.length);
  return out;
}

const dictIdOf = (dict) => (dict ? new DataView(dict.buffer, dict.byteOffset).getUint32(4, true) : 0);

// The most recent bytes of a channel, in one buffer that is compacted when full.
class History {
  constructor(keep) {
    this.keep = keep;
    this.buf = new Uint8Array(2 * keep + 8192);
    this.len = 0;
  }
  tail() {
    return this.buf.subarray(Math.max(0, this.len - this.keep), this.len);
  }
  push(p) {
    if (this.len + p.length > this.buf.length) {
      const t = this.tail();
      if (t.length + p.length > this.buf.length) {
        const bigger = new Uint8Array(2 * (t.length + p.length));
        bigger.set(t);
        this.buf = bigger;
      } else {
        this.buf.copyWithin(0, this.len - t.length, this.len);
      }
      this.len = t.length;
    }
    this.buf.set(p, this.len);
    this.len += p.length;
  }
}

export function makeHub(z) {
  return class Hub {
    constructor(opt = {}) {
      this.history = opt.history || 2048;
      this.stringTable = opt.stringTable || 256;
      this.dictSize = opt.dictSize === false ? 0 : opt.dictSize || 16384;
      this.dictAfter = opt.dictAfter || 2000;
      this.contexts = opt.contexts ?? 16;
      this.maxBuffered = opt.maxBuffered || 1 << 20;
      this.onDrop = opt.onDrop;

      this.channels = new Map();
      this.conns = new Map();
      this.lastId = 0;
      this.stats = { messages: 0, deliveries: 0, messageBytes: 0, catchupBytes: 0, dictBytes: 0 };

      this.shared = z.encNew(); // for channels without a stream of their own
      this.catchup = z.encNew();
      this.hot = []; // channels that hold a stream
      this.idle = [];
      this.clock = 0;

      this.dict = null;
      this.dictFrame = null;
      this.dictVer = 0;
      this.samples = this.dictSize > 0 ? [] : null;
      this.w = new Writer(4096);
    }

    _conn(conn) {
      let state = this.conns.get(conn);
      if (!state) this.conns.set(conn, (state = { dictVer: 0, channels: new Set() }));
      return state;
    }

    subscribe(name, conn) {
      let ch = this.channels.get(name);
      if (!ch) {
        ch = {
          name, id: ++this.lastId, enc: new Encoder(this.stringTable), history: new History(this.history),
          subs: new Map(), unsynced: 0, stream: 0, dictVer: 0, lastUse: 0,
        };
        this.channels.set(name, ch);
      }
      if (ch.subs.has(conn)) return;
      const state = this._conn(conn);
      state.channels.add(ch);
      ch.subs.set(conn, { state, synced: false });
      ch.unsynced++;
    }

    unsubscribe(name, conn) {
      const ch = this.channels.get(name);
      if (ch) this._leave(ch, conn);
    }

    remove(conn) {
      const state = this.conns.get(conn);
      if (!state) return;
      for (const ch of [...state.channels]) this._leave(ch, conn);
      this.conns.delete(conn);
    }

    resume(conn, dictId) {
      if (!dictId) return;
      if (dictId === dictIdOf(this.dict)) this._conn(conn).dictVer = this.dictVer;
      else conn.send(Uint8Array.of(FRAME_DICT));
    }

    _leave(ch, conn) {
      const sub = ch.subs.get(conn);
      if (!sub) return;
      if (!sub.synced) ch.unsynced--;
      sub.state.channels.delete(ch);
      ch.subs.delete(conn);
      if (ch.subs.size > 0) return;
      // A channel nobody listens to keeps no state.
      this.channels.delete(ch.name);
      if (ch.stream) {
        this.idle.push(ch.stream);
        this.hot.splice(this.hot.indexOf(ch), 1);
      }
    }

    _start(stream, history) {
      if (this.dict) z.encReset(stream, [this.dict, history], true);
      else z.encReset(stream, [history], false);
    }

    // Returns the stream ch should use and whether it already carries ch's
    // messages. When every stream is taken, the least recently used channel
    // gives up its own.
    _streamFor(ch) {
      if (this.contexts <= 0) return [this.shared, false];
      ch.lastUse = ++this.clock;
      if (ch.stream) return [ch.stream, true];
      if (this.idle.length > 0) ch.stream = this.idle.pop();
      else if (this.hot.length < this.contexts) ch.stream = z.encNew();
      else {
        const oldest = this.hot.reduce((a, b) => (b.lastUse < a.lastUse ? b : a));
        ch.stream = oldest.stream;
        oldest.stream = 0;
        this.hot[this.hot.indexOf(oldest)] = ch;
        return [ch.stream, false];
      }
      this.hot.push(ch);
      return [ch.stream, false];
    }

    // What a new subscriber needs before its first message: the channel as it is now.
    _catchupFrame(ch) {
      const snapshot = new Writer(1024);
      ch.enc.snapshot(snapshot);
      const name = utf8.encode(ch.name);
      const w = this.w;
      w.len = 0;
      w.bytes(uvarint(name.length));
      w.bytes(name);
      w.bytes(uvarint(snapshot.len));
      w.bytes(snapshot.buf.subarray(0, snapshot.len));
      w.bytes(ch.history.tail());
      this._start(this.catchup, NONE);
      return concat([FRAME_CATCHUP, ...uvarint(ch.id)], z.enc(this.catchup, w.buf, w.len));
    }

    publish(name, event) {
      const ch = this.channels.get(name);
      if (!ch) return 0;
      const blob = ch.unsynced > 0 ? this._catchupFrame(ch) : null;

      const w = this.w;
      w.len = 0;
      ch.enc.event(w, event);
      const payload = w.buf.subarray(0, w.len);
      const [stream, live] = this._streamFor(ch);
      let kind = FRAME_CONTINUE;
      if (!live || blob || ch.dictVer !== this.dictVer) {
        kind = FRAME_START;
        this._start(stream, ch.history.tail());
        ch.dictVer = this.dictVer;
      }
      // One fresh buffer per publish: every subscriber is handed the same bytes.
      const frame = concat([kind, ...uvarint(ch.id)], z.enc(stream, w.buf, w.len));
      ch.history.push(payload);

      const stats = this.stats;
      const failed = [];
      for (const [conn, sub] of ch.subs) {
        try {
          if (conn.bufferedAmount > this.maxBuffered) throw new Error('tinywire: slow consumer');
          if (sub.state.dictVer !== this.dictVer) {
            conn.send(this.dictFrame);
            sub.state.dictVer = this.dictVer;
            stats.dictBytes += this.dictFrame.length;
          }
          if (!sub.synced) {
            conn.send(blob);
            sub.synced = true;
            stats.catchupBytes += blob.length;
          }
          conn.send(frame);
        } catch (err) {
          failed.push([conn, err]);
        }
      }
      const sent = ch.subs.size - failed.length;
      ch.unsynced = 0;
      stats.messages++;
      stats.deliveries += sent;
      stats.messageBytes += sent * frame.length;
      for (const [conn, err] of failed) {
        this.remove(conn);
        this.onDrop?.(conn, err);
      }
      if (this.samples) this._learn(payload);
      return sent;
    }

    // Collects the first dictAfter payloads, then trains the dictionary once.
    // From then on every stream starts from it, and each connection is sent
    // the dictionary just before the first frame that needs it.
    _learn(payload) {
      this.samples.push(payload.slice());
      if (this.samples.length < this.dictAfter) return;
      for (const ch of this.channels.values()) {
        const w = new Writer(1024);
        ch.enc.snapshot(w);
        this.samples.push(w.buf.subarray(0, w.len));
      }
      const dict = z.train(this.samples, this.dictSize);
      this.samples = null;
      if (!dict) return; // too little traffic to learn from; carry on without
      this.dict = dict;
      this.dictVer = 1;
      this.dictFrame = concat([FRAME_DICT], z.compress(dict, 9));
    }

    getStats() {
      return { ...this.stats, channels: this.channels.size };
    }

    close() {
      for (const stream of [this.shared, this.catchup, ...this.idle, ...this.hot.map((ch) => ch.stream)]) z.encFree(stream);
      this.channels.clear();
      this.conns.clear();
      this.hot = [];
      this.idle = [];
    }
  };
}

export function makeReceiver(z) {
  return class Receiver {
    constructor(opt = {}) {
      this.history = opt.history || 2048;
      this.stringTable = opt.stringTable || 256;
      this.sources = new Map();
      this.dict = null;
      this.catchup = z.decNew();
    }

    get dictId() {
      return dictIdOf(this.dict);
    }

    _start(stream, history) {
      if (this.dict) z.decReset(stream, [this.dict, history], true);
      else z.decReset(stream, [history], false);
    }

    decode(frame) {
      const p = frame instanceof Uint8Array ? frame : new Uint8Array(frame);
      if (p.length === 0) throw new Error('tinywire: malformed frame');
      const kind = p[0];
      if (kind === FRAME_DICT) {
        this.dict = p.length > 1 ? z.decompress(p.subarray(1), MAX_MESSAGE) : null;
        if (this.dict && this.dict.length < 8) throw new Error('tinywire: malformed frame');
        return null;
      }
      const [id, at] = readUvarint(p, 1);
      const body = p.subarray(at);
      if (kind === FRAME_CATCHUP) return this._join(id, body);
      if (kind === FRAME_START || kind === FRAME_CONTINUE) return this._message(id, body, kind === FRAME_START);
      throw new Error('tinywire: malformed frame');
    }

    _join(id, body) {
      this._start(this.catchup, NONE);
      const b = z.dec(this.catchup, body, MAX_MESSAGE);
      const [nameLen, a] = readUvarint(b, 0);
      const [snapLen, c] = readUvarint(b, a + nameLen);
      if (c + snapLen > b.length) throw new Error('tinywire: malformed frame');
      const src = {
        name: text.decode(b.subarray(a, a + nameLen)),
        dec: new Decoder(this.stringTable),
        history: new History(this.history),
        stream: 0,
      };
      src.dec.decode(b.subarray(c, c + snapLen));
      src.history.push(b.subarray(c + snapLen));
      this._drop(id);
      this.sources.set(id, src);
      return null;
    }

    _message(id, body, start) {
      const src = this.sources.get(id);
      if (!src || (!start && !src.stream)) throw new Error('tinywire: message for unknown channel ' + id);
      if (start) {
        src.stream ||= z.decNew();
        this._start(src.stream, src.history.tail());
      }
      const payload = z.dec(src.stream, body, MAX_MESSAGE);
      const data = src.dec.decode(payload);
      if (!data) throw new Error('tinywire: malformed frame');
      src.history.push(payload);
      return { channel: src.name, data };
    }

    _drop(id) {
      const src = this.sources.get(id);
      if (src?.stream) z.decFree(src.stream);
      this.sources.delete(id);
    }

    forget(channel) {
      for (const [id, src] of this.sources) if (src.name === channel) this._drop(id);
    }

    reset() {
      for (const id of [...this.sources.keys()]) this._drop(id);
    }

    close() {
      this.reset();
      z.decFree(this.catchup);
    }
  };
}
