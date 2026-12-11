package tinywire

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/hungga1711/tinywire/bench/gen"
)

// peer is a connection that decodes every frame as it arrives.
type peer struct {
	rx     *Receiver
	got    []*Event
	frames int
	bytes  int
	fail   bool
}

func (p *peer) Send(f []byte) error {
	if p.fail {
		return errors.New("closed")
	}
	p.frames++
	p.bytes += len(f)
	ev, err := p.rx.Decode(append([]byte(nil), f...))
	if err != nil {
		panic(err)
	}
	if ev != nil {
		p.got = append(p.got, ev)
	}
	return nil
}

func event(m *gen.Message, seq int) map[string]any {
	return map[string]any{
		"t": "MESSAGE_CREATE", "s": int64(seq),
		"d": map[string]any{
			"id": m.ID, "channel_id": m.ChannelID, "content": m.Content, "ts": m.Ts, "pinned": m.Pinned,
			"author": map[string]any{"id": m.Author.ID, "username": m.Author.Username, "avatar": m.Author.Avatar},
		},
	}
}

func TestRoundTrip(t *testing.T) {
	for _, k := range []int{16, 2, -1} {
		t.Run(fmt.Sprint("contexts=", k), func(t *testing.T) { roundTrip(t, k) })
	}
}

func roundTrip(t *testing.T, contexts int) {
	hub := NewHub(Options{DictAfter: 500, Contexts: contexts})
	rng := rand.New(rand.NewSource(1))
	const nch = 6
	chats := make([]*gen.Chat, nch)
	for i := range chats {
		chats[i] = gen.NewChatCh(i)
	}
	type want struct {
		ch string
		ev map[string]any
	}
	peers := []*peer{}
	subs := map[*peer]map[string]bool{}
	wants := map[*peer][]want{}
	join := func(p *peer, ch string) { hub.Subscribe(ch, p); subs[p][ch] = true }
	newPeer := func() *peer {
		p := &peer{rx: NewReceiver(Options{})}
		peers = append(peers, p)
		subs[p] = map[string]bool{}
		for i := 0; i < nch; i++ {
			if rng.Intn(2) == 0 {
				join(p, fmt.Sprint("room:", i))
			}
		}
		return p
	}
	for i := 0; i < 5; i++ {
		newPeer()
	}
	ts := int64(1700000000000000)
	for seq := 1; seq <= 3000; seq++ {
		if seq%97 == 0 {
			newPeer() // late joiners, before and after the dictionary exists
		}
		if seq%211 == 0 {
			p := peers[rng.Intn(len(peers))]
			ch := fmt.Sprint("room:", rng.Intn(nch))
			if subs[p][ch] {
				hub.Unsubscribe(ch, p)
				p.rx.Forget(ch)
				delete(subs[p], ch)
			} else {
				join(p, ch)
			}
		}
		i := rng.Intn(nch)
		ch := fmt.Sprint("room:", i)
		ts += int64(rng.Intn(500000))
		ev := event(chats[i].Next(ts), seq)
		if err := hub.Publish(ch, ev); err != nil {
			t.Fatal(err)
		}
		for _, p := range peers {
			if subs[p][ch] {
				wants[p] = append(wants[p], want{ch, ev})
			}
		}
	}
	for n, p := range peers {
		if len(p.got) != len(wants[p]) {
			t.Fatalf("peer %d: got %d events, want %d", n, len(p.got), len(wants[p]))
		}
		for j, w := range wants[p] {
			if p.got[j].Channel != w.ch || !reflect.DeepEqual(p.got[j].Data, w.ev) {
				t.Fatalf("peer %d event %d differs:\n got %v\nwant %v", n, j, p.got[j], w)
			}
		}
	}
	st := hub.Stats()
	if st.DictBytes == 0 {
		t.Fatal("dictionary was never sent")
	}
	t.Logf("%d peers, %d deliveries, %.1f bytes per delivery (%.1f with catch-up and dictionary)",
		len(peers), st.Deliveries, float64(st.MessageBytes)/float64(st.Deliveries),
		float64(st.MessageBytes+st.CatchupBytes+st.DictBytes)/float64(st.Deliveries))
}

func TestDropAndUnsupported(t *testing.T) {
	var dropped Conn
	hub := NewHub(Options{OnDrop: func(c Conn, err error) { dropped = c }})
	a, b := &peer{rx: NewReceiver(Options{})}, &peer{rx: NewReceiver(Options{}), fail: true}
	hub.Subscribe("x", a)
	hub.Subscribe("x", b)
	if err := hub.Publish("x", map[string]any{"n": 1, "ok": true, "f": 1.5, "s": "hello"}); err != nil {
		t.Fatal(err)
	}
	if dropped != Conn(b) || len(a.got) != 1 {
		t.Fatalf("dropped=%v got=%d", dropped, len(a.got))
	}
	if !reflect.DeepEqual(a.got[0].Data, map[string]any{"n": int64(1), "ok": true, "f": 1.5, "s": "hello"}) {
		t.Fatalf("got %v", a.got[0].Data)
	}
	ev := map[string]any{"list": []any{1.0, "two", nil}, "none": nil, "empty": map[string]any{}, "a.b": map[string]any{"c": int64(1)}}
	if err := hub.Publish("x", ev); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a.got[1].Data, ev) {
		t.Fatalf("got %v", a.got[1].Data)
	}
	if err := hub.Publish("x", map[string]any{"ch": make(chan int)}); err != ErrUnsupported {
		t.Fatalf("err = %v", err)
	}
	if err := hub.Publish("nobody", map[string]any{"a": 1}); err != nil {
		t.Fatal(err)
	}
	hub.Remove(a)
	if hub.Stats().Channels != 0 {
		t.Fatal("channel state kept without subscribers")
	}
}

type sink struct{ n int }

func (s *sink) Send(f []byte) error { s.n += len(f); return nil }

// BenchmarkPublish64 is one Publish to a channel with 64 subscribers,
// transport excluded.
func BenchmarkPublish64(b *testing.B) {
	hub := NewHub(Options{})
	for i := 0; i < 64; i++ {
		hub.Subscribe("room", &sink{})
	}
	chat := gen.NewChatCh(0)
	evs := make([]map[string]any, 4096)
	for i := range evs {
		evs[i] = event(chat.Next(int64(1700000000000000+i*40000)), i+1)
	}
	for i := 0; i < 3000; i++ {
		hub.Publish("room", evs[i%len(evs)])
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hub.Publish("room", evs[i%len(evs)])
	}
}

func BenchmarkDecode(b *testing.B) {
	hub := NewHub(Options{})
	var frames [][]byte
	hub.Subscribe("room", &rec{&frames})
	chat := gen.NewChatCh(0)
	for i := 0; i < 20000; i++ {
		hub.Publish("room", event(chat.Next(int64(1700000000000000+i*40000)), i+1))
	}
	b.ResetTimer()
	for i := 0; i < b.N; {
		rx := NewReceiver(Options{})
		for _, f := range frames {
			if _, err := rx.Decode(f); err != nil {
				b.Fatal(err)
			}
			i++
		}
	}
}

type rec struct{ frames *[][]byte }

func (r *rec) Send(p []byte) error {
	*r.frames = append(*r.frames, append([]byte(nil), p...))
	return nil
}

func TestResume(t *testing.T) {
	hub := NewHub(Options{DictAfter: 50})
	chat := gen.NewChatCh(0)
	first := &peer{rx: NewReceiver(Options{})}
	hub.Subscribe("x", first)
	for i := 0; i < 60; i++ {
		hub.Publish("x", event(chat.Next(int64(i)*1e6), i))
	}
	if first.rx.DictID() == 0 {
		t.Fatal("no dictionary after training")
	}
	hub.Remove(first)

	first.rx.Reset()
	again, fresh := &peer{rx: first.rx}, &peer{rx: NewReceiver(Options{})}
	hub.Resume(again, first.rx.DictID())
	hub.Subscribe("x", again)
	hub.Subscribe("x", fresh)
	ev := event(chat.Next(61e6), 61)
	hub.Publish("x", ev)
	if !reflect.DeepEqual(again.got[0].Data, ev) || !reflect.DeepEqual(fresh.got[0].Data, ev) {
		t.Fatal("event differs after resume")
	}
	if fresh.bytes-again.bytes < 1000 {
		t.Fatal("the dictionary was sent again")
	}

	stale := &peer{rx: first.rx}
	first.rx.Reset()
	other := NewHub(Options{})
	other.Resume(stale, 12345)
	other.Subscribe("x", stale)
	other.Publish("x", ev)
	if !reflect.DeepEqual(stale.got[0].Data, ev) {
		t.Fatal("event differs after resuming against another hub")
	}
}

// FuzzDecode feeds a receiver some genuine frames and then an arbitrary one.
func FuzzDecode(f *testing.F) {
	hub := NewHub(Options{DictAfter: 100})
	var frames [][]byte
	hub.Subscribe("x", &rec{&frames})
	chat := gen.NewChatCh(0)
	for i := 0; i < 300; i++ {
		hub.Publish("x", event(chat.Next(int64(i)*1e6), i))
	}
	for i, fr := range frames {
		if i%20 == 0 || i > 100 && i < 106 {
			f.Add(uint16(i), fr)
		}
	}
	f.Fuzz(func(t *testing.T, n uint16, frame []byte) {
		rx := NewReceiver(Options{})
		defer rx.Close()
		for _, fr := range frames[:int(n)%len(frames)] {
			if _, err := rx.Decode(fr); err != nil {
				t.Fatal(err)
			}
		}
		rx.Decode(frame)
	})
}
