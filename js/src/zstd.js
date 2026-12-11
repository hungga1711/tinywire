// libzstd compiled to WebAssembly (see wasm/zc.c): streams that are flushed
// after every message and can be restarted from a prefix, plus dictionary
// training in the full build.

const FAILED = 0xffffffff;

function fromBase64(b64) {
  if (typeof Buffer !== 'undefined') return Buffer.from(b64, 'base64');
  return Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
}

export async function loadZstd(wasmBase64) {
  let grew = false;
  const { instance } = await WebAssembly.instantiate(fromBase64(wasmBase64), {
    env: { emscripten_notify_memory_growth: () => (grew = true) },
    wasi_snapshot_preview1: { clock_time_get: () => 0, fd_close: () => 0, fd_write: () => 0, fd_seek: () => 0 },
  });
  const c = instance.exports;
  c._initialize();
  const heap = () => new Uint8Array(c.memory.buffer);
  const u32 = (ptr) => new DataView(c.memory.buffer).getUint32(ptr, true);
  const check = (result, message) => {
    if (result >>> 0 === FAILED) throw new Error('tinywire: ' + message);
    return result >>> 0;
  };

  // Growing a WebAssembly memory can cost time proportional to its size, and
  // the allocator asks for one small step at a time. After it had to grow,
  // add half as much again so that growths stay rare.
  const headroom = () => {
    if (!grew) return;
    try {
      c.memory.grow(c.memory.buffer.byteLength >> 17);
    } catch {}
    grew = false;
  };

  // Two scratch buffers inside the WebAssembly memory: input and output.
  const input = { ptr: 0, size: 0 }, output = { ptr: 0, size: 0 };
  const fit = (buf, n, keep = 0) => {
    if (buf.size >= n) return;
    const size = Math.max(n, buf.size * 2, 4096);
    const ptr = c.malloc(size);
    if (keep) heap().copyWithin(ptr, buf.ptr, buf.ptr + keep);
    c.free(buf.ptr);
    Object.assign(buf, { ptr, size });
  };
  const load = (parts) => {
    const total = parts.reduce((n, p) => n + p.length, 0);
    fit(input, total);
    let at = input.ptr;
    for (const p of parts) {
      heap().set(p, at);
      at += p.length;
    }
    return total;
  };
  const consumed = c.malloc(4);

  const z = {
    decNew() {
      headroom();
      return c.zc_dec_new();
    },
    decFree: c.zc_dec_free,

    // Starts a stream whose history is the concatenation of parts; with dict
    // set, the first part is a trained dictionary.
    decReset(stream, parts, dict) {
      const n = load(parts);
      if (c.zc_dec_reset(stream, input.ptr, n, dict) !== 0) throw new Error('tinywire: bad dictionary');
      headroom();
    },

    // Decodes one flushed message of at most limit bytes. The result is a
    // view into WebAssembly memory, valid until the next call.
    dec(stream, src, limit) {
      load([src]);
      fit(output, Math.max(4096, src.length * 8));
      let read = 0, written = 0;
      for (;;) {
        const n = check(c.zc_dec(stream, output.ptr + written, output.size - written, input.ptr + read, src.length - read, consumed), 'corrupt frame');
        written += n;
        read += u32(consumed);
        if (written > limit) throw new Error('tinywire: message too large');
        if (read >= src.length && written < output.size) return heap().subarray(output.ptr, output.ptr + written);
        if (n === 0 && u32(consumed) === 0) throw new Error('tinywire: corrupt frame');
        fit(output, output.size * 2, written);
      }
    },

    // Decodes a standard zstd frame of at most limit bytes into a new array.
    decompress(src, limit) {
      load([src]);
      const size = check(c.zc_frame_size(input.ptr, src.length), 'corrupt frame');
      if (size > limit) throw new Error('tinywire: message too large');
      fit(output, size + 1);
      const n = check(c.zc_decompress(output.ptr, output.size, input.ptr, src.length), 'corrupt frame');
      return heap().slice(output.ptr, output.ptr + n);
    },
  };
  if (!c.zc_enc_new) return z;

  return Object.assign(z, {
    encNew() {
      headroom();
      return c.zc_enc_new();
    },
    encFree: c.zc_enc_free,

    encReset(stream, parts, dict) {
      const n = load(parts);
      if (c.zc_enc_reset(stream, input.ptr, n, dict) !== 0) throw new Error('tinywire: bad dictionary');
    },

    // Compresses src[0..n) and flushes. The result is a view into WebAssembly
    // memory, valid until the next call.
    enc(stream, src, n) {
      load([src.subarray(0, n)]);
      fit(output, c.zc_bound(n) >>> 0);
      const written = check(c.zc_enc(stream, output.ptr, output.size, input.ptr, n), 'compression failed');
      return heap().subarray(output.ptr, output.ptr + written);
    },

    // Compresses src into a standard zstd frame in a new array.
    compress(src, level) {
      load([src]);
      fit(output, c.zc_bound(src.length) >>> 0);
      const n = check(c.zc_compress(output.ptr, output.size, input.ptr, src.length, level), 'compression failed');
      return heap().slice(output.ptr, output.ptr + n);
    },

    // A dictionary of at most size bytes learned from samples, or null when
    // there is too little to learn from.
    train(samples, size) {
      const total = load(samples);
      const sizes = c.malloc(4 * samples.length);
      new Uint32Array(c.memory.buffer, sizes, samples.length).set(samples.map((s) => s.length));
      fit(output, size);
      const n = c.zc_train(output.ptr, size, input.ptr, sizes, samples.length) >>> 0;
      c.free(sizes);
      return n === FAILED ? null : heap().slice(output.ptr, output.ptr + n);
    },
  });
}
