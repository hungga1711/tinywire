// Runs the receiver in real browser engines and compares every decoded event.
//
//   docker run --rm -v "$PWD":/js -w /js mcr.microsoft.com/playwright:v1.49.0-noble \
//     sh -c 'npm i --prefix /tmp/pw playwright@1.49.0 >/dev/null && PLAYWRIGHT=/tmp/pw node test/browser.mjs'
import http from 'node:http';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import { WebSocketServer } from 'ws';
import { Hub } from '../src/index.js';
import { syntheticChat } from '../bench/workload.mjs';

const playwright = createRequire((process.env.PLAYWRIGHT || process.cwd()) + '/')('playwright');
const root = new URL('..', import.meta.url).pathname;
const events = syntheticChat(20000);
const channels = 12;

const page = `<!doctype html><script type="module">
import { Receiver } from '/src/receiver.js';
const expected = await (await fetch('/events.json')).json();
const rx = new Receiver();
const ws = new WebSocket('ws://' + location.host);
ws.binaryType = 'arraybuffer';
let n = 0, wrong = 0, bytes = 0, ms = 0;
ws.onmessage = (m) => {
  if (typeof m.data === 'string') return (window.result = { n, wrong, bytes, usPerMessage: (1000 * ms) / n });
  const t = performance.now();
  const ev = rx.decode(m.data);
  ms += performance.now() - t;
  bytes += m.data.byteLength;
  if (!ev) return;
  if (JSON.stringify(ev.data) !== JSON.stringify(expected[n]) || ev.channel !== 'room:' + (n % ${channels})) wrong++;
  n++;
};
</script>`;

const server = http.createServer((req, res) => {
  if (req.url === '/') return res.end(page);
  if (req.url === '/events.json') return res.end(JSON.stringify(events));
  const file = root + req.url.slice(1);
  if (!req.url.startsWith('/src/') || !fs.existsSync(file)) return res.writeHead(404).end();
  res.writeHead(200, { 'content-type': 'text/javascript' }).end(fs.readFileSync(file));
});
new WebSocketServer({ server, perMessageDeflate: false }).on('connection', (ws) => {
  const hub = new Hub();
  for (let c = 0; c < channels; c++) hub.subscribe('room:' + c, ws);
  events.forEach((ev, i) => hub.publish('room:' + (i % channels), ev));
  ws.send('done');
});
await new Promise((r) => server.listen(0, r));

// Key order differs between an encoder and JSON.stringify, so compare canonical text.
const canonical = (v) => (v && typeof v === 'object' && !Array.isArray(v) ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, canonical(v[k])])) : v);
events.forEach((ev, i) => (events[i] = canonical(ev)));

let failed = false;
for (const name of ['chromium', 'firefox', 'webkit']) {
  const browser = await playwright[name].launch();
  const tab = await browser.newPage();
  tab.on('pageerror', (e) => console.log(name, 'page error:', e.message));
  await tab.goto(`http://localhost:${server.address().port}/`);
  const r = await tab.waitForFunction(() => window.result, null, { timeout: 60000 }).then((h) => h.jsonValue());
  const ok = r.n === events.length && r.wrong === 0;
  failed ||= !ok;
  console.log(`${name.padEnd(9)} ${ok ? 'ok  ' : 'FAIL'} ${r.n} events, ${r.wrong} wrong, ${(r.bytes / r.n).toFixed(1)} bytes/msg, ${r.usPerMessage.toFixed(1)} µs/decode`);
  await browser.close();
}
server.close();
process.exit(failed ? 1 : 0);
