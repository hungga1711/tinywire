// A chat-style server on the ws library: every client joins "room:lobby"
// and receives one event per second.
//
//   node example/server.mjs
import { WebSocketServer } from 'ws';
import { Hub } from 'tinywire';

const hub = new Hub({ onDrop: (ws) => ws.terminate() });
const wss = new WebSocketServer({ port: 8080, perMessageDeflate: false });

wss.on('connection', (ws, req) => {
  const dictId = +new URL(req.url, 'http://localhost').searchParams.get('dict');
  hub.resume(ws, dictId); // a returning client keeps its dictionary
  hub.subscribe('room:lobby', ws);
  ws.on('close', () => hub.remove(ws));
});

let seq = 0;
setInterval(() => {
  hub.publish('room:lobby', {
    type: 'message',
    seq: ++seq,
    author: { id: '1100000000000000042', name: 'ada' },
    text: 'hello from the server',
    mentions: [],
    ts: Date.now(),
  });
}, 1000);

console.log('listening on :8080');
