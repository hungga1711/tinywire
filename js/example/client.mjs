// Prints every event the example server sends, and reconnects if the
// connection drops.
//
//   node example/client.mjs
import { WebSocket } from 'ws';
import { Receiver } from 'tinywire/receiver';

const rx = new Receiver();

function connect() {
  rx.reset();
  const ws = new WebSocket(`ws://localhost:8080/?dict=${rx.dictId}`, { perMessageDeflate: false });
  ws.on('message', (frame) => {
    const ev = rx.decode(frame);
    if (ev) console.log(`${ev.channel} (${frame.length} bytes on the wire)`, ev.data);
  });
  ws.on('error', () => {});
  ws.on('close', () => setTimeout(connect, 1000));
}

connect();
