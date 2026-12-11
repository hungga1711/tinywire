// tinywire's schemaless binary encoding.
//
// The first event of a given structure sends its field names once (a
// "shape"); later events send only values. Integers are sent as the
// difference from the previous event of the same shape, and short strings
// that were seen before as an index into a table. Encoder and Decoder must
// see the same sequence of payloads; a Decoder that starts late is brought up
// to date with a snapshot.

export const SEP = '\x1f'; // joins the keys of a nested field into a path

const TAG_DEFINE = 1, TAG_EVENT = 2, TAG_SNAPSHOT = 4;
const TABLE_STR_MAX = 32; // strings up to this many bytes go into the string table

// Field kinds, as bytes on the wire.
const INT = 0x69; // 'i'
const NUM_STR = 0x6e; // 'n': a string of decimal digits, sent as an integer
const STRING = 0x73; // 's'
const FLOAT = 0x66; // 'f'
const BOOL = 0x62; // 'b'
const JSON_TEXT = 0x6a; // 'j': anything else JSON can express

const SAFE = Number.MAX_SAFE_INTEGER;
const EXACT = 2 ** 51; // below this, the difference of two integers is exact in a double
const INT64_MAX = (1n << 63n) - 1n;
const INT64_MIN = -(1n << 63n);

const utf8 = new TextEncoder();
const text = new TextDecoder();
const malformed = () => new Error('tinywire: malformed payload');

export class Writer {
  constructor(size = 1024) {
    this.buf = new Uint8Array(size);
    this.len = 0;
  }

  reserve(n) {
    if (this.len + n <= this.buf.length) return;
    const bigger = new Uint8Array(Math.max(this.buf.length * 2, this.len + n));
    bigger.set(this.buf.subarray(0, this.len));
    this.buf = bigger;
  }

  byte(b) {
    this.reserve(1);
    this.buf[this.len++] = b;
  }

  bytes(p) {
    this.reserve(p.length);
    this.buf.set(p, this.len);
    this.len += p.length;
  }

  uvarint(v) {
    this.reserve(10);
    if (typeof v === 'bigint') {
      for (; v >= 0x80n; v >>= 7n) this.buf[this.len++] = Number(v & 0x7fn) | 0x80;
    } else {
      for (; v >= 0x80; v = Math.floor(v / 0x80)) this.buf[this.len++] = (v % 0x80) | 0x80;
    }
    this.buf[this.len++] = Number(v);
  }

  // A signed integer, zigzag-encoded.
  varint(v) {
    if (typeof v === 'bigint') this.uvarint(BigInt.asUintN(64, (v << 1n) ^ (v >> 63n)));
    else this.uvarint(v >= 0 ? v * 2 : -v * 2 - 1);
  }

  float(x) {
    this.reserve(8);
    new DataView(this.buf.buffer).setFloat64(this.len, x, true);
    this.len += 8;
  }

  // A string as its UTF-8 length and bytes; returns the length.
  string(s) {
    this.reserve(s.length * 3 + 5);
    // The length prefix comes first but is only known after encoding: guess
    // its size, encode, and shift the bytes if the guess was wrong.
    const guess = s.length < 0x80 ? 1 : 2;
    const n = utf8.encodeInto(s, this.buf.subarray(this.len + guess)).written;
    const prefix = n < 0x80 ? 1 : n < 0x4000 ? 2 : n < 0x200000 ? 3 : 4;
    if (prefix !== guess) this.buf.copyWithin(this.len + prefix, this.len + guess, this.len + guess + n);
    this.uvarint(n);
    this.len += n;
    return n;
  }
}

// The integer a string of decimal digits stands for, or undefined.
function parseNumStr(s) {
  if (s.length === 0 || s.length > 19 || (s.length > 1 && s.charCodeAt(0) === 48)) return undefined;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 48 || c > 57) return undefined;
  }
  if (s.length <= 15) return +s;
  const n = BigInt(s);
  return n > INT64_MAX ? undefined : n;
}

// A ring of the most recent short strings.
class StringTable {
  constructor(size, indexed) {
    this.ring = [];
    this.next = 0;
    this.size = size;
    this.index = indexed ? new Map() : null; // encoder only
  }

  add(s) {
    const slot = this.next++ % this.size;
    if (this.index) {
      if (this.index.get(this.ring[slot]) === slot) this.index.delete(this.ring[slot]);
      this.index.set(s, slot);
    }
    this.ring[slot] = s;
  }
}

const isNested = (v) => {
  if (v === null || typeof v !== 'object' || Array.isArray(v) || typeof v.toJSON === 'function') return false;
  for (const _ in v) return true;
  return false;
};

// Shapes are found by walking a trie along the event's keys and kinds, so a
// known shape is recognised without building a key string.
const trieNode = () => ({ next: new Map(), afterObject: null, shape: null });
const NESTED = 0;

function step(node, key, kind) {
  let byKind = node.next.get(key);
  if (!byKind) node.next.set(key, (byKind = []));
  return (byKind[kind] ||= trieNode());
}

export class Encoder {
  constructor(tableSize = 256) {
    this.strings = new StringTable(tableSize, true);
    this.shapes = [];
    this.root = trieNode();
    this.values = [];
    this.kinds = [];
    this.count = 0;
  }

  // Collects the fields of obj into values/kinds and returns the trie node reached.
  collect(obj, node) {
    for (const key in obj) {
      let value = obj[key];
      let kind;
      switch (typeof value) {
        case 'string': {
          const n = parseNumStr(value);
          kind = n === undefined ? STRING : NUM_STR;
          if (n !== undefined) value = n;
          break;
        }
        case 'number':
          if (Number.isInteger(value) && Math.abs(value) <= SAFE) kind = INT;
          else if (Number.isFinite(value)) kind = FLOAT;
          else [kind, value] = [JSON_TEXT, 'null'];
          break;
        case 'boolean':
          kind = BOOL;
          break;
        case 'bigint':
          if (value > INT64_MAX || value < INT64_MIN) throw new RangeError('tinywire: bigint does not fit in 64 bits');
          kind = INT;
          break;
        case 'object':
          if (isNested(value)) {
            const inner = this.collect(value, step(node, key, NESTED));
            node = inner.afterObject ||= trieNode();
            continue;
          }
          [kind, value] = [JSON_TEXT, JSON.stringify(value)];
          break;
        default:
          continue; // undefined, functions and symbols are left out, as in JSON
      }
      node = step(node, key, kind);
      this.values[this.count] = value;
      this.kinds[this.count++] = kind;
    }
    return node;
  }

  // The paths of obj's fields, in the order collect visits them.
  paths(obj, prefix = '', out = []) {
    for (const key in obj) {
      if (key.includes(SEP)) throw new TypeError('tinywire: key contains U+001F');
      const value = obj[key];
      if (value === undefined || typeof value === 'function' || typeof value === 'symbol') continue;
      if (isNested(value)) this.paths(value, prefix + key + SEP, out);
      else out.push(prefix + key);
    }
    return out;
  }

  define(w, event, node) {
    const shape = { id: this.shapes.length, paths: this.paths(event), kinds: this.kinds.slice(0, this.count), prev: new Array(this.count).fill(0) };
    this.shapes.push(shape);
    w.byte(TAG_DEFINE);
    w.uvarint(this.count);
    shape.paths.forEach((path, j) => {
      w.string(path);
      w.byte(shape.kinds[j]);
    });
    return (node.shape = shape);
  }

  tableString(w, s) {
    const slot = s.length <= TABLE_STR_MAX ? this.strings.index.get(s) : undefined;
    if (slot !== undefined) return w.uvarint(slot + 1);
    w.byte(0);
    if (w.string(s) <= TABLE_STR_MAX) this.strings.add(s);
  }

  // Appends the payload for one event to w.
  event(w, event) {
    this.count = 0;
    const node = this.collect(event, this.root);
    const shape = node.shape || this.define(w, event, node);
    w.byte(TAG_EVENT);
    w.uvarint(shape.id);
    for (let j = 0; j < this.count; j++) {
      const value = this.values[j];
      switch (this.kinds[j]) {
        case INT:
        case NUM_STR: {
          const prev = shape.prev[j];
          const exact = typeof value === 'number' && typeof prev === 'number' && Math.abs(value) < EXACT && Math.abs(prev) < EXACT;
          w.varint(exact ? value - prev : BigInt.asIntN(64, BigInt(value) - BigInt(prev)));
          shape.prev[j] = value;
          break;
        }
        case FLOAT:
          w.float(value);
          break;
        case BOOL:
          w.byte(value ? 1 : 0);
          break;
        default:
          this.tableString(w, value);
      }
    }
  }

  // Appends a payload that brings a fresh Decoder up to date.
  snapshot(w) {
    w.byte(TAG_SNAPSHOT);
    w.uvarint(this.shapes.length);
    for (const shape of this.shapes) {
      w.uvarint(shape.paths.length);
      shape.paths.forEach((path, j) => {
        w.string(path);
        w.byte(shape.kinds[j]);
        w.varint(BigInt(shape.prev[j]));
      });
    }
    w.uvarint(this.strings.next);
    w.uvarint(this.strings.ring.length);
    for (const s of this.strings.ring) w.string(s);
  }
}

class Reader {
  constructor(p) {
    this.p = p;
    this.at = 0;
  }

  get done() {
    return this.at >= this.p.length;
  }

  byte() {
    if (this.done) throw malformed();
    return this.p[this.at++];
  }

  // A number when the value fits in 49 bits, otherwise a bigint.
  uvarint() {
    let v = 0, scale = 1;
    for (let i = 0; i < 7; i++, scale *= 0x80) {
      const b = this.byte();
      v += (b & 0x7f) * scale;
      if (b < 0x80) return v;
    }
    let big = BigInt(v);
    for (let shift = 49n; shift < 64n; shift += 7n) {
      const b = this.byte();
      big |= BigInt(b & 0x7f) << shift;
      if (b < 0x80) return big;
    }
    throw malformed();
  }

  // A count of items that each take at least one byte.
  count() {
    const n = this.uvarint();
    if (typeof n !== 'number' || n > this.p.length - this.at) throw malformed();
    return n;
  }

  varint() {
    const u = this.uvarint();
    if (typeof u === 'number') return u % 2 === 0 ? u / 2 : -(u + 1) / 2;
    return BigInt.asIntN(64, (u >> 1n) ^ -(u & 1n));
  }

  float() {
    if (this.at + 8 > this.p.length) throw malformed();
    this.at += 8;
    return new DataView(this.p.buffer, this.p.byteOffset + this.at - 8, 8).getFloat64(0, true);
  }

  string() {
    const n = (this.lastStringBytes = this.count());
    const start = this.at;
    this.at += n;
    if (n < 48) {
      // Short ASCII strings are the common case and faster to build by hand.
      let s = '';
      for (let i = start; i < this.at; i++) {
        if (this.p[i] >= 0x80) return text.decode(this.p.subarray(start, this.at));
        s += String.fromCharCode(this.p[i]);
      }
      return s;
    }
    return text.decode(this.p.subarray(start, this.at));
  }
}

// prev + delta in 64-bit arithmetic; a number when that is exact.
function add(prev, delta) {
  if (typeof prev === 'number' && typeof delta === 'number' && Math.abs(prev) < EXACT && Math.abs(delta) < EXACT) return prev + delta;
  const sum = BigInt.asIntN(64, BigInt(prev) + BigInt(delta));
  return sum >= -SAFE && sum <= SAFE ? Number(sum) : sum;
}

function decodedShape(paths, kinds, prev) {
  return { keys: paths.map((p) => p.split(SEP)), kinds, prev };
}

function setPath(obj, keys, value) {
  for (let i = 0; i < keys.length - 1; i++) obj = obj[keys[i]] ??= {};
  obj[keys[keys.length - 1]] = value;
}

export class Decoder {
  constructor(tableSize = 256) {
    this.strings = new StringTable(tableSize, false);
    this.shapes = [];
  }

  tableString(r) {
    const ref = r.uvarint();
    if (ref !== 0) {
      if (typeof ref !== 'number' || ref > this.strings.ring.length) throw malformed();
      return this.strings.ring[ref - 1];
    }
    const s = r.string();
    if (r.lastStringBytes <= TABLE_STR_MAX) this.strings.add(s);
    return s;
  }

  event(r) {
    const shape = this.shapes[r.uvarint()];
    if (!shape) throw malformed();
    const event = {};
    for (let j = 0; j < shape.kinds.length; j++) {
      let value;
      switch (shape.kinds[j]) {
        case INT:
          value = shape.prev[j] = add(shape.prev[j], r.varint());
          break;
        case NUM_STR:
          value = String((shape.prev[j] = add(shape.prev[j], r.varint())));
          break;
        case FLOAT:
          value = r.float();
          break;
        case BOOL:
          value = r.byte() !== 0;
          break;
        case JSON_TEXT:
          value = JSON.parse(this.tableString(r));
          break;
        default:
          value = this.tableString(r);
      }
      setPath(event, shape.keys[j], value);
    }
    return event;
  }

  fields(r, withPrev) {
    const paths = [], kinds = [], prev = [];
    for (let n = r.count(); n > 0; n--) {
      paths.push(r.string());
      kinds.push(r.byte());
      prev.push(withPrev ? add(0, r.varint()) : 0);
    }
    return decodedShape(paths, kinds, prev);
  }

  snapshot(r) {
    this.shapes = [];
    for (let n = r.count(); n > 0; n--) this.shapes.push(this.fields(r, true));
    this.strings = new StringTable(this.strings.size, false);
    this.strings.next = r.uvarint();
    for (let n = r.count(); n > 0; n--) this.strings.ring.push(r.string());
  }

  // Applies one payload and returns the event it carried, if any.
  decode(payload) {
    const r = new Reader(payload);
    let event;
    while (!r.done) {
      const tag = r.byte();
      if (tag === TAG_DEFINE) this.shapes.push(this.fields(r, false));
      else if (tag === TAG_EVENT) event = this.event(r);
      else if (tag === TAG_SNAPSHOT) this.snapshot(r);
      else throw malformed();
    }
    return event;
  }
}
