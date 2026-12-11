import wasm from './wasm-full.js';
import { loadZstd } from './zstd.js';
import { makeHub, makeReceiver } from './core.js';

const z = await loadZstd(wasm);

export const Hub = makeHub(z);
export const Receiver = makeReceiver(z);
