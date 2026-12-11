/** Anything a frame can be handed to: a `ws` WebSocket works as is. */
export interface Conn {
  send(frame: Uint8Array): void;
  /** Bytes queued but not yet sent, if the transport reports it. */
  readonly bufferedAmount?: number;
}

export interface HubOptions {
  /** Bytes of a channel's recent traffic a new message may refer to, and what a new subscriber downloads. Default 2048. */
  history?: number;
  /** Size of the dictionary learned from the hub's own traffic. Default 16384; `false` disables it. */
  dictSize?: number | false;
  /** Number of published messages the dictionary is learned from. Default 2000. */
  dictAfter?: number;
  /** Short strings each channel remembers. Default 256. */
  stringTable?: number;
  /** Channels that keep a long-lived compression context (about 1.4 MB each). Default 16; 0 for none. */
  contexts?: number;
  /** A connection with more than this many bytes queued is dropped. Default 1 MiB. */
  maxBuffered?: number;
  /** Called for a connection that was dropped: its `send` threw or it fell too far behind. The hub has already removed it. */
  onDrop?: (conn: Conn, err: unknown) => void;
}

export interface HubStats {
  messages: number;
  deliveries: number;
  messageBytes: number;
  catchupBytes: number;
  dictBytes: number;
  channels: number;
}

/** Sending side. Encodes each event once per channel and hands the same bytes to every subscriber. */
export class Hub {
  constructor(options?: HubOptions);
  /** Adds a connection to a channel. It receives nothing until the next publish on that channel. */
  subscribe(channel: string, conn: Conn): void;
  unsubscribe(channel: string, conn: Conn): void;
  /** Takes a connection out of every channel; call it when the connection closes. */
  remove(conn: Conn): void;
  /**
   * Tells the hub that a reconnecting client still holds the dictionary with this id
   * (`Receiver.dictId`), so it is not sent again. Call it before subscribing the connection.
   */
  resume(conn: Conn, dictId: number): void;
  /**
   * Sends one event to every subscriber of a channel and returns the number of deliveries.
   * The event may hold anything JSON can express; `bigint` is sent as a 64-bit integer.
   */
  publish(channel: string, event: Record<string, unknown>): number;
  getStats(): HubStats;
  /** Releases the hub's compression contexts. */
  close(): void;
}

export interface ReceiverOptions {
  /** Must match the hub. Default 2048. */
  history?: number;
  /** Must match the hub. Default 256. */
  stringTable?: number;
}

export interface ReceivedEvent {
  channel: string;
  /** Integers beyond Number.MAX_SAFE_INTEGER arrive as bigint. */
  data: Record<string, unknown>;
}

/** Receiving side of one connection. Feed it every frame in the order it arrived. */
export class Receiver {
  constructor(options?: ReceiverOptions);
  /** Identifies the dictionary this receiver holds, or 0. Pass it to `Hub.resume` when reconnecting. */
  readonly dictId: number;
  /** Returns the event, or null for a frame that only carried state. Throws on a damaged frame; close the connection then. */
  decode(frame: Uint8Array | ArrayBuffer): ReceivedEvent | null;
  /** Drops what is known about a channel; call it after unsubscribing. */
  forget(channel: string): void;
  /** Forgets every channel but keeps the dictionary; call it before feeding frames from a new connection. */
  reset(): void;
  /** Releases the decompression contexts. */
  close(): void;
}
