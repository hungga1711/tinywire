// Receiver only, with the decoder-only WebAssembly build: for browsers and other clients.
import wasm from './wasm-dec.js';
import { loadZstd } from './zstd.js';
import { makeReceiver } from './core.js';

export const Receiver = makeReceiver(await loadZstd(wasm));
