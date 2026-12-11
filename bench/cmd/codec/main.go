// One stream: bytes and CPU per message for JSON, zstd and tinywire, at 1,
// 1k, 100k, 10M messages and at the end. One long-lived receiver; a new
// subscriber joins every 1,000 messages.
//
//	codec -src chat|irc|trades [-n messages] [-data dir]
//	codec -src irc -dump       the events as JSON lines, for js/bench/codec.mjs
package main

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hungga1711/tinywire"
	"github.com/hungga1711/tinywire/bench/gen"
	"github.com/hungga1711/tinywire/internal/zstd"
)

var (
	src     = flag.String("src", "chat", "chat (synthetic), irc or trades")
	total   = flag.Int("n", 10_000_000, "")
	dataDir = flag.String("data", "/data", "")
	dump    = flag.Bool("dump", false, "")
)

// loadIRC turns public IRC logs into chat events with the same envelope as
// the synthetic workload. Nick, text and order are real; ids and avatars are
// derived from them.
func loadIRC() []map[string]any {
	files, _ := filepath.Glob(filepath.Join(*dataDir, "irc-*.txt"))
	sort.Strings(files)
	var out []map[string]any
	users := map[string]map[string]any{}
	for _, f := range files {
		day, err := time.Parse("2006-01-02", strings.TrimSuffix(strings.TrimPrefix(filepath.Base(f), "irc-"), ".txt"))
		if err != nil {
			continue
		}
		fh, err := os.Open(f)
		if err != nil {
			log.Fatal(err)
		}
		sc := bufio.NewScanner(fh)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		lastMin, inMin := -1, 0
		for sc.Scan() {
			l := sc.Text()
			if len(l) < 10 || l[0] != '[' || l[6] != ']' || l[8] != '<' {
				continue
			}
			e := strings.Index(l, "> ")
			if e < 0 {
				continue
			}
			hh, _ := strconv.Atoi(l[1:3])
			mm, _ := strconv.Atoi(l[4:6])
			nick, text := l[9:e], l[e+2:]
			if hh*60+mm != lastMin {
				lastMin, inMin = hh*60+mm, 0
			}
			inMin++
			ms := day.UnixMilli() + int64(hh*3600+mm*60)*1000 + int64(inMin*1371%60000)
			u := users[nick]
			if u == nil {
				h := md5.Sum([]byte(nick))
				u = map[string]any{
					"id":       strconv.FormatUint(1100000000000000000+binary.BigEndian.Uint64(h[:8])%100000000000000000, 10),
					"username": nick, "global_name": nick, "avatar": hex.EncodeToString(h[:]),
				}
				users[nick] = u
			}
			id := uint64(ms-1420070400000+3e11)<<22 | uint64(len(out)&0xfff)
			out = append(out, map[string]any{
				"t": "MESSAGE_CREATE", "s": int64(len(out) + 1), "op": int64(0),
				"d": map[string]any{
					"id": strconv.FormatUint(id, 10), "channel_id": "1187402659336241235", "guild_id": "1187402658040193064",
					"author": u, "content": text, "ts": ms * 1000, "nonce": strconv.FormatUint(id+4194304, 10),
					"type": int64(0), "flags": int64(0), "pinned": false, "tts": false, "mention_everyone": false,
				},
			})
		}
		fh.Close()
	}
	return out
}

// loadTrades turns a public aggregated-trades dump into the events an
// exchange stream sends for them.
func loadTrades() []map[string]any {
	b, err := os.ReadFile(filepath.Join(*dataDir, "trades.csv"))
	if err != nil {
		log.Fatal(err)
	}
	var out []map[string]any
	for _, l := range bytes.Split(b, []byte("\n")) {
		f := strings.Split(string(l), ",")
		if len(f) < 7 {
			continue
		}
		a, _ := strconv.ParseInt(f[0], 10, 64)
		first, _ := strconv.ParseInt(f[3], 10, 64)
		last, _ := strconv.ParseInt(f[4], 10, 64)
		ts, _ := strconv.ParseInt(f[5], 10, 64)
		out = append(out, map[string]any{
			"e": "aggTrade", "E": ts + 3, "s": "ETHUSDT", "a": a, "p": f[1], "q": f[2],
			"f": first, "l": last, "T": ts, "m": f[6] == "True", "M": true,
		})
	}
	return out
}

// events yields the workload one event at a time.
func events() func() map[string]any {
	var real []map[string]any
	switch *src {
	case "irc":
		real = loadIRC()
	case "trades":
		real = loadTrades()
	default:
		chat, ts, seq := gen.NewChat(1), time.Now().UnixMicro(), uint64(0)
		return func() map[string]any {
			seq++
			ts += 20_000 + int64(seq%7)*9_000
			return chat.Next(ts).Map(seq)
		}
	}
	*total = min(*total, len(real))
	i := 0
	return func() map[string]any { i++; return real[i-1] }
}

type capture struct{ frames [][]byte }

func (c *capture) Send(f []byte) error {
	c.frames = append(c.frames, append([]byte(nil), f...))
	return nil
}

type mode struct {
	name     string
	bytes    int64
	enc, dec time.Duration
	errs     int
	// encode turns JSON text into wire bytes, decode turns them back.
	encode, decode func([]byte) []byte
}

func main() {
	flag.Parse()
	next := events()
	if *dump {
		w := bufio.NewWriterSize(os.Stdout, 1<<20)
		defer w.Flush()
		for i := 0; i < *total; i++ {
			b, _ := json.Marshal(next())
			w.Write(append(b, '\n'))
		}
		return
	}

	must := func(b []byte, err error) []byte {
		if err != nil {
			return nil
		}
		return b
	}
	streamEnc, streamDec := zstd.NewEncoder(false), zstd.NewDecoder(false)
	modes := []*mode{
		{name: "json", encode: func(b []byte) []byte { return b }, decode: func(b []byte) []byte { return b }},
		{name: "zstd per message",
			encode: func(b []byte) []byte { return zstd.Compress(b, 6) },
			decode: func(b []byte) []byte { return must(zstd.Decompress(b, 1<<24)) }},
		{name: "zstd stream",
			encode: func(b []byte) []byte { return must(streamEnc.Compress(nil, b)) },
			decode: func(b []byte) []byte { return must(streamDec.Decompress(nil, b)) }},
	}
	lib := &mode{name: "tinywire"}
	hub, rx, steady := tinywire.NewHub(tinywire.Options{}), tinywire.NewReceiver(tinywire.Options{}), &capture{}
	hub.Subscribe("room", steady)
	joins, joinErrs := 0, 0

	// A newcomer must be able to decode the message published right after it joined.
	publishWithJoin := func(event map[string]any) {
		newcomer, r := &capture{}, tinywire.NewReceiver(tinywire.Options{})
		hub.Subscribe("room", newcomer)
		hub.Publish("room", event)
		var last *tinywire.Event
		for _, f := range newcomer.frames {
			if ev, _ := r.Decode(f); ev != nil {
				last = ev
			}
		}
		if last == nil || !reflect.DeepEqual(last.Data, event) {
			joinErrs++
		}
		r.Close()
		hub.Remove(newcomer)
		joins++
	}

	done := 0
	run := func(batch []map[string]any) {
		texts := make([][]byte, len(batch))
		for i, ev := range batch {
			texts[i], _ = json.Marshal(ev)
		}
		for _, m := range modes {
			wire := make([][]byte, len(batch))
			t := time.Now()
			for i, ev := range batch {
				b, _ := json.Marshal(ev)
				wire[i] = m.encode(b)
			}
			m.enc += time.Since(t)
			t = time.Now()
			for i, w := range wire {
				b := m.decode(w)
				var ev map[string]any
				if json.Unmarshal(b, &ev) != nil || !bytes.Equal(b, texts[i]) {
					m.errs++
				}
				m.bytes += int64(len(w))
			}
			m.dec += time.Since(t)
		}

		steady.frames = steady.frames[:0]
		var paused time.Duration
		t := time.Now()
		for i, ev := range batch {
			if n := done + i; n > 0 && n%1000 == 0 {
				t0 := time.Now()
				publishWithJoin(ev)
				paused += time.Since(t0)
			} else if err := hub.Publish("room", ev); err != nil {
				log.Fatal(err)
			}
		}
		lib.enc += time.Since(t) - paused
		var got []map[string]any
		t = time.Now()
		for _, f := range steady.frames {
			lib.bytes += int64(len(f))
			if ev, err := rx.Decode(f); err != nil {
				lib.errs++
			} else if ev != nil {
				got = append(got, ev.Data)
			}
		}
		lib.dec += time.Since(t)
		if len(got) != len(batch) {
			lib.errs++
		}
		for i := range min(len(got), len(batch)) {
			if !reflect.DeepEqual(got[i], batch[i]) {
				lib.errs++
			}
		}
		done += len(batch)
	}

	report := func() {
		for _, m := range append(modes, lib) {
			row := map[string]any{
				"src": *src, "n": done, "mode": m.name, "bytes": m.bytes, "bytes_per_msg": float64(m.bytes) / float64(done),
				"enc_us": float64(m.enc.Microseconds()) / float64(done), "dec_us": float64(m.dec.Microseconds()) / float64(done),
				"errors": m.errs,
			}
			if m == lib {
				st := hub.Stats()
				row["joins"], row["join_errors"] = joins, joinErrs
				row["catchup_bytes_avg"] = float64(st.CatchupBytes) / float64(joins+1)
			}
			b, _ := json.Marshal(row)
			fmt.Println(string(b))
		}
	}

	marks := map[int]bool{1: true, 1000: true, 100_000: true, 10_000_000: true}
	var batch []map[string]any
	for done+len(batch) < *total {
		batch = append(batch, next())
		if n := done + len(batch); len(batch) == 256 || marks[n] || n == *total {
			run(batch)
			batch = batch[:0]
			if marks[done] || done == *total {
				report()
			}
		}
	}
}
