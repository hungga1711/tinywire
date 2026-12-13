// Broadcast benchmark on this machine, no Docker: a ws server and its clients
// for each mode, synthetic chat.
//
//   node bench/fanout.mjs            1,000 connections
//   CONNS=300 RATES=500,2000 node bench/fanout.mjs
//
// For numbers that can be compared between runs, pin the server to one core
// as bench/node.sh in the repository does.
import { fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import readline from 'node:readline';
import zlib from 'node:zlib';

const dir = new URL('.', import.meta.url).pathname;
const names = { plain: 'ws, no compression', deflate: 'ws + permessage-deflate', zstd: 'ws + JSON + zstd', tinywire: 'ws + tinywire' };
if (!zlib.createZstdCompress) delete names.zstd; // Node 22.15+
const table = {};

for (const mode of Object.keys(names)) {
  const env = { ...process.env, MODE: mode, HOST: 'localhost', WARM: 5000, DUR: 4, RATES: process.env.RATES || '250,500,1000,2000' };
  const server = fork(dir + 'server.mjs', { env, stdio: 'ignore' });
  const client = spawn(process.execPath, [dir + 'client.mjs'], { env, stdio: ['ignore', 'pipe', 'inherit'] });
  const row = (table[names[mode]] = { 'max msg/s': 0, 'bytes/msg': '', 'server MB': '', mismatches: 0 });
  for await (const line of readline.createInterface({ input: client.stdout })) {
    const r = JSON.parse(line);
    if (r.error) throw new Error(r.error);
    if (r.warmup) continue;
    row.mismatches += r.verify_errs;
    if (!r.pass) continue;
    row['max msg/s'] = r.rate;
    row['bytes/msg'] = +r.wire_bytes_per_msg.toFixed(1);
    row['server MB'] = Math.round(r.rss_mb);
  }
  server.kill();
  await once(server, 'exit');
}
console.table(table);
