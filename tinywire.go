// Package tinywire compresses real-time events once per channel and sends the
// same bytes to every subscriber, so compression costs neither CPU nor memory
// per connection.
//
//	hub := tinywire.NewHub(tinywire.Options{})
//	hub.Subscribe("room:42", conn)
//	hub.Publish("room:42", map[string]any{"type": "message", "text": "hi"})
//
//	rx := tinywire.NewReceiver(tinywire.Options{})
//	ev, err := rx.Decode(frame) // ev is nil for frames that only carry state
package tinywire

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/hungga1711/tinywire/internal/codec"
	"github.com/hungga1711/tinywire/internal/zstd"
)

// Conn is one subscriber's connection. Send must write the frame as one
// binary message and must not keep the slice after it returns. A Conn is used
// as a map key, so it must be comparable; use a pointer.
type Conn interface {
	Send(frame []byte) error
}

// Options tune a Hub and its Receivers. The zero value is ready to use; a
// Receiver only reads History and StringTable, which must match the Hub's.
type Options struct {
	// History is how many bytes of a channel's recent traffic a new message
	// may refer to, and what a new subscriber downloads. Default 2048.
	History int
	// StringTable is how many short strings each channel remembers. Default 256.
	StringTable int
	// DictSize is the size of the dictionary learned from the hub's own
	// traffic. Default 16384; negative disables it.
	DictSize int
	// DictAfter is how many messages the dictionary is learned from. Default 2000.
	DictAfter int
	// Contexts is how many channels keep a long-lived compression context
	// (about 1.4 MB each); the most recently active ones hold them.
	// Default 16; negative keeps none.
	Contexts int
	// OnDrop is called, with the hub locked, for a connection whose Send
	// failed. The hub has already removed it from every channel.
	OnDrop func(Conn, error)
}

func (o Options) withDefaults() Options {
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	def(&o.History, 2048)
	def(&o.StringTable, 256)
	def(&o.DictSize, 16384)
	def(&o.DictAfter, 2000)
	def(&o.Contexts, 16)
	return o
}

// Stats counts what a hub has sent.
type Stats struct {
	Messages     int64 // Publish calls that reached a channel with subscribers
	Deliveries   int64 // message frames handed to connections
	MessageBytes int64
	CatchupBytes int64 // per-channel state sent to new subscribers
	DictBytes    int64
	Channels     int // channels that currently hold state
}

// Frame types, the first byte of every frame.
const (
	frameStart    = 1 // a message that starts a new compressed stream from dictionary + history
	frameCatchup  = 2 // a channel's name, encoder state and history, for a new subscriber
	frameDict     = 3 // the dictionary; an empty one tells the receiver to drop its own
	frameContinue = 4 // a message that continues the channel's stream
)

// maxMessage bounds what a Receiver will decompress from one frame.
const maxMessage = 4 << 20

// ErrUnsupported is returned by Publish for an event JSON cannot express.
var ErrUnsupported = errors.New("tinywire: event holds a value that cannot be expressed as JSON")

var errFrame = errors.New("tinywire: malformed frame")

type connState struct {
	dictVer  int // version of the dictionary this connection holds
	channels map[*channel]struct{}
}

type subscriber struct {
	conn   Conn
	state  *connState
	synced bool // has received the channel's catch-up frame
}

type channel struct {
	name     string
	id       uint64
	enc      *codec.Encoder
	history  []byte
	subs     []subscriber
	index    map[Conn]int
	unsynced int

	stream  *zstd.Encoder // held while the channel is among the most active
	dictVer int           // dictionary the stream was started with
	lastUse uint64
}

// Hub is the sending side. Its methods are safe for concurrent use and share
// one lock; run several hubs to use several cores.
type Hub struct {
	mu       sync.Mutex
	opt      Options
	channels map[string]*channel
	conns    map[Conn]*connState
	lastID   uint64
	stats    Stats

	shared  *zstd.Encoder // for channels without a stream of their own
	catchup *zstd.Encoder
	hot     []*channel // channels that hold a stream
	idle    []*zstd.Encoder
	clock   uint64

	dict      []byte
	dictFrame []byte
	dictVer   int
	samples   [][]byte

	payload, frame, blob, prefix []byte
}

func NewHub(opt Options) *Hub {
	return &Hub{
		opt:      opt.withDefaults(),
		channels: map[string]*channel{},
		conns:    map[Conn]*connState{},
		shared:   zstd.NewEncoder(true),
		catchup:  zstd.NewEncoder(true),
	}
}

func (h *Hub) conn(c Conn) *connState {
	s := h.conns[c]
	if s == nil {
		s = &connState{channels: map[*channel]struct{}{}}
		h.conns[c] = s
	}
	return s
}

// Subscribe adds conn to a channel. The connection receives nothing until
// the next Publish on that channel.
func (h *Hub) Subscribe(name string, conn Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch := h.channels[name]
	if ch == nil {
		h.lastID++
		ch = &channel{name: name, id: h.lastID, enc: codec.NewEncoder(h.opt.StringTable), index: map[Conn]int{}}
		h.channels[name] = ch
	}
	if _, ok := ch.index[conn]; ok {
		return
	}
	state := h.conn(conn)
	state.channels[ch] = struct{}{}
	ch.index[conn] = len(ch.subs)
	ch.subs = append(ch.subs, subscriber{conn: conn, state: state})
	ch.unsynced++
}

func (h *Hub) Unsubscribe(name string, conn Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ch := h.channels[name]; ch != nil {
		h.leave(ch, conn)
	}
}

// Remove takes conn out of every channel; call it when a connection closes.
func (h *Hub) Remove(conn Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.remove(conn)
}

// Resume tells the hub that a reconnecting client still holds the dictionary
// with the given id (Receiver.DictID), so it need not be sent again. Call it
// before subscribing the connection.
func (h *Hub) Resume(conn Conn, dictID uint32) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case dictID == 0:
	case h.dict != nil && dictID == binary.LittleEndian.Uint32(h.dict[4:]):
		h.conn(conn).dictVer = h.dictVer
	default:
		conn.Send([]byte{frameDict})
	}
}

func (h *Hub) remove(conn Conn) {
	state := h.conns[conn]
	if state == nil {
		return
	}
	for ch := range state.channels {
		h.leave(ch, conn)
	}
	delete(h.conns, conn)
}

func (h *Hub) leave(ch *channel, conn Conn) {
	i, ok := ch.index[conn]
	if !ok {
		return
	}
	if !ch.subs[i].synced {
		ch.unsynced--
	}
	delete(ch.subs[i].state.channels, ch)
	last := len(ch.subs) - 1
	ch.subs[i] = ch.subs[last]
	ch.index[ch.subs[i].conn] = i
	ch.subs = ch.subs[:last]
	delete(ch.index, conn)
	if last > 0 {
		return
	}
	// A channel nobody listens to keeps no state.
	delete(h.channels, ch.name)
	if ch.stream != nil {
		h.idle = append(h.idle, ch.stream)
		for i, c := range h.hot {
			if c == ch {
				h.hot = append(h.hot[:i], h.hot[i+1:]...)
				break
			}
		}
	}
}

func valid(event map[string]any) bool {
	for k, v := range event {
		if strings.Contains(k, codec.Sep) {
			return false
		}
		switch x := v.(type) {
		case string, bool, int, int32, int64, uint32, uint64, float64, nil:
		case map[string]any:
			if !valid(x) {
				return false
			}
		default:
			if _, err := json.Marshal(v); err != nil {
				return false
			}
		}
	}
	return true
}

func tail(history []byte, n int) []byte {
	if len(history) > n {
		return history[len(history)-n:]
	}
	return history
}

// appendHistory keeps at least keep bytes without growing forever.
func appendHistory(history, payload []byte, keep int) []byte {
	if len(history) > 2*keep+4096 {
		history = history[:copy(history, tail(history, keep))]
	}
	return append(history, payload...)
}

// start begins a stream that can refer to the dictionary and to history.
func (h *Hub) start(stream *zstd.Encoder, history []byte) error {
	if h.dict == nil {
		return stream.Reset(history, false)
	}
	h.prefix = append(append(h.prefix[:0], h.dict...), history...)
	return stream.Reset(h.prefix, true)
}

// streamFor returns the stream ch should use and whether it already carries
// ch's messages. When every stream is taken, the least recently used channel
// gives up its own.
func (h *Hub) streamFor(ch *channel) (*zstd.Encoder, bool) {
	if h.opt.Contexts < 0 {
		return h.shared, false
	}
	h.clock++
	ch.lastUse = h.clock
	if ch.stream != nil {
		return ch.stream, true
	}
	switch {
	case len(h.idle) > 0:
		ch.stream, h.idle = h.idle[len(h.idle)-1], h.idle[:len(h.idle)-1]
	case len(h.hot) < h.opt.Contexts:
		ch.stream = zstd.NewEncoder(true)
	default:
		oldest := 0
		for i, c := range h.hot {
			if c.lastUse < h.hot[oldest].lastUse {
				oldest = i
			}
		}
		ch.stream, h.hot[oldest].stream = h.hot[oldest].stream, nil
		h.hot[oldest] = ch
		return ch.stream, false
	}
	h.hot = append(h.hot, ch)
	return ch.stream, false
}

// catchupFrame is what a new subscriber needs before its first message: the
// channel as it is now.
func (h *Hub) catchupFrame(ch *channel) ([]byte, error) {
	snapshot := ch.enc.AppendSnapshot(nil)
	body := binary.AppendUvarint(nil, uint64(len(ch.name)))
	body = append(body, ch.name...)
	body = binary.AppendUvarint(body, uint64(len(snapshot)))
	body = append(body, snapshot...)
	body = append(body, tail(ch.history, h.opt.History)...)
	if err := h.start(h.catchup, nil); err != nil {
		return nil, err
	}
	h.blob = binary.AppendUvarint(append(h.blob[:0], frameCatchup), ch.id)
	return h.catchup.Compress(h.blob, body)
}

// Publish sends one event to every subscriber of a channel. It does nothing
// when the channel has no subscribers.
func (h *Hub) Publish(name string, event map[string]any) error {
	if !valid(event) {
		return ErrUnsupported
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	ch := h.channels[name]
	if ch == nil {
		return nil
	}
	var blob []byte
	var err error
	if ch.unsynced > 0 {
		if blob, err = h.catchupFrame(ch); err != nil {
			return err
		}
		h.blob = blob
	}

	h.payload = ch.enc.AppendEvent(h.payload[:0], event)
	stream, live := h.streamFor(ch)
	kind := byte(frameContinue)
	if !live || blob != nil || ch.dictVer != h.dictVer {
		kind = frameStart
		if err = h.start(stream, tail(ch.history, h.opt.History)); err != nil {
			return err
		}
		ch.dictVer = h.dictVer
	}
	h.frame = binary.AppendUvarint(append(h.frame[:0], kind), ch.id)
	if h.frame, err = stream.Compress(h.frame, h.payload); err != nil {
		return err
	}
	ch.history = appendHistory(ch.history, h.payload, h.opt.History)

	var failed []Conn
	var failure error
	for i := range ch.subs {
		s := &ch.subs[i]
		if err := h.deliver(s, blob); err != nil {
			failed, failure = append(failed, s.conn), err
		}
	}
	ch.unsynced = 0
	for _, c := range failed {
		h.remove(c)
		if h.opt.OnDrop != nil {
			h.opt.OnDrop(c, failure)
		}
	}
	h.stats.Messages++
	h.learn()
	return nil
}

func (h *Hub) deliver(s *subscriber, blob []byte) error {
	if s.state.dictVer != h.dictVer {
		if err := s.conn.Send(h.dictFrame); err != nil {
			return err
		}
		s.state.dictVer = h.dictVer
		h.stats.DictBytes += int64(len(h.dictFrame))
	}
	if !s.synced {
		if err := s.conn.Send(blob); err != nil {
			return err
		}
		s.synced = true
		h.stats.CatchupBytes += int64(len(blob))
	}
	if err := s.conn.Send(h.frame); err != nil {
		return err
	}
	h.stats.Deliveries++
	h.stats.MessageBytes += int64(len(h.frame))
	return nil
}

// learn collects the first DictAfter payloads and then trains the dictionary
// once. From then on every stream starts from it, and each connection is
// sent the dictionary just before the first frame that needs it.
func (h *Hub) learn() {
	if h.opt.DictSize < 0 || h.dictVer > 0 || int(h.stats.Messages) > h.opt.DictAfter {
		return
	}
	h.samples = append(h.samples, append([]byte(nil), h.payload...))
	if len(h.samples) < h.opt.DictAfter {
		return
	}
	for _, ch := range h.channels {
		h.samples = append(h.samples, ch.enc.AppendSnapshot(nil))
	}
	dict, err := zstd.Train(h.samples, h.opt.DictSize)
	h.samples = nil
	if err != nil {
		return // too little traffic to learn from; carry on without
	}
	h.dict, h.dictVer = dict, 1
	h.dictFrame = append([]byte{frameDict}, zstd.Compress(dict, 19)...)
}

func (h *Hub) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.stats
	s.Channels = len(h.channels)
	return s
}

// Event is one decoded message. Integers arrive as int64; arrays, null and
// empty objects arrive as encoding/json would decode them.
type Event struct {
	Channel string
	Data    map[string]any
}

type source struct {
	name    string
	dec     *codec.Decoder
	history []byte
	stream  *zstd.Decoder
}

// Receiver is the receiving side of one connection. Feed it every frame in
// the order it arrived. It is not safe for concurrent use. After Decode
// returns an error the connection should be closed.
type Receiver struct {
	opt     Options
	sources map[uint64]*source
	dict    []byte
	catchup *zstd.Decoder
	prefix  []byte
	payload []byte
}

// NewReceiver creates a receiver for a hub with the same History and StringTable.
func NewReceiver(opt Options) *Receiver {
	r := &Receiver{opt: opt.withDefaults(), sources: map[uint64]*source{}, catchup: zstd.NewDecoder(true)}
	r.catchup.Limit = maxMessage
	return r
}

func (r *Receiver) start(stream *zstd.Decoder, history []byte) error {
	if r.dict == nil {
		return stream.Reset(history, false)
	}
	r.prefix = append(append(r.prefix[:0], r.dict...), history...)
	return stream.Reset(r.prefix, true)
}

// Decode handles one frame. It returns a nil Event for frames that only
// carry state.
func (r *Receiver) Decode(frame []byte) (*Event, error) {
	if len(frame) == 0 {
		return nil, errFrame
	}
	kind, body := frame[0], frame[1:]
	if kind == frameDict {
		return nil, r.setDict(body)
	}
	id, n := binary.Uvarint(body)
	if n <= 0 {
		return nil, errFrame
	}
	body = body[n:]
	switch kind {
	case frameCatchup:
		return nil, r.join(id, body)
	case frameStart, frameContinue:
		return r.message(id, body, kind == frameStart)
	}
	return nil, errFrame
}

func (r *Receiver) setDict(body []byte) error {
	if len(body) == 0 {
		r.dict = nil
		return nil
	}
	dict, err := zstd.Decompress(body, maxMessage)
	if err != nil || len(dict) < 8 {
		return errFrame
	}
	r.dict = dict
	return nil
}

func (r *Receiver) join(id uint64, body []byte) error {
	if err := r.start(r.catchup, nil); err != nil {
		return err
	}
	b, err := r.catchup.Decompress(nil, body)
	if err != nil {
		return err
	}
	field := func() []byte {
		n, k := binary.Uvarint(b)
		if k <= 0 || n > uint64(len(b)-k) {
			err = errFrame
			return nil
		}
		f := b[k : k+int(n)]
		b = b[k+int(n):]
		return f
	}
	name, snapshot := field(), field()
	if err != nil {
		return err
	}
	src := &source{name: string(name), dec: codec.NewDecoder(r.opt.StringTable), history: append([]byte(nil), b...)}
	if _, err := src.dec.Decode(snapshot); err != nil {
		return err
	}
	r.drop(id)
	r.sources[id] = src
	return nil
}

func (r *Receiver) message(id uint64, body []byte, start bool) (*Event, error) {
	src := r.sources[id]
	if src == nil || (!start && src.stream == nil) {
		return nil, fmt.Errorf("tinywire: message for unknown channel %d", id)
	}
	if start {
		if src.stream == nil {
			src.stream = zstd.NewDecoder(true)
			src.stream.Limit = maxMessage
		}
		if err := r.start(src.stream, tail(src.history, r.opt.History)); err != nil {
			return nil, err
		}
	}
	var err error
	if r.payload, err = src.stream.Decompress(r.payload[:0], body); err != nil {
		return nil, err
	}
	data, err := src.dec.Decode(r.payload)
	if err != nil || data == nil {
		return nil, errFrame
	}
	src.history = appendHistory(src.history, r.payload, r.opt.History)
	return &Event{Channel: src.name, Data: data}, nil
}

func (r *Receiver) drop(id uint64) {
	if src := r.sources[id]; src != nil && src.stream != nil {
		src.stream.Free()
	}
	delete(r.sources, id)
}

// Forget drops what the receiver knows about a channel; call it after
// unsubscribing.
func (r *Receiver) Forget(channel string) {
	for id, src := range r.sources {
		if src.name == channel {
			r.drop(id)
		}
	}
}

// DictID identifies the dictionary the receiver holds, or 0. Pass it to
// Hub.Resume when reconnecting.
func (r *Receiver) DictID() uint32 {
	if r.dict == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(r.dict[4:])
}

// Reset forgets every channel but keeps the dictionary; call it before
// feeding frames from a new connection.
func (r *Receiver) Reset() {
	for id := range r.sources {
		r.drop(id)
	}
}

// Close releases the receiver's decompression streams.
func (r *Receiver) Close() {
	r.Reset()
	r.catchup.Free()
}
