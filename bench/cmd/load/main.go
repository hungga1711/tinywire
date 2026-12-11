// Load generator for bench/cmd/server: opens the connections, asks the
// server to publish at each rate, and reports one JSON line per run. A subset
// of the connections decodes every message and compares it with a replay of
// the server's generators.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/hungga1711/tinywire"
	"github.com/hungga1711/tinywire/bench/deflate"
	"github.com/hungga1711/tinywire/bench/gen"
	"github.com/hungga1711/tinywire/internal/zstd"
)

var (
	host     = flag.String("host", "bench-server", "")
	ports    = flag.Int("ports", 1, "")
	mode     = flag.String("mode", "none", "")
	conns    = flag.Int("conns", 1000, "")
	channels = flag.Int("channels", 200, "")
	verify   = flag.Int("verify", 32, "connections that check every message")
	joinRate = flag.Float64("joinrate", 10, "new connections per second during a run")
	rates    = flag.String("rates", "500:20s,1000,2000", "messages per second, each optionally with :duration")
	dur      = flag.Duration("dur", 3*time.Second, "")
	warm     = flag.Duration("warm", 10*time.Second, "")
	label    = flag.String("label", "", "copied into every output line")
)

type conn struct {
	ws    *websocket.Conn
	subs  []int
	msgs  atomic.Int64
	errs  atomic.Int64
	mu    sync.Mutex
	lat   []int64
	first string // first verification error
}

type serverResult struct {
	Updates    int   `json:"updates"`
	Counts     []int `json:"counts"`
	Deliveries int64 `json:"deliveries"`
	WireBytes  int64 `json:"wire_bytes"`
	CPUUs      int64 `json:"cpu_us"`
	WallUs     int64 `json:"wall_us"`
	Aborted    bool  `json:"aborted"`
	Dead       int64 `json:"dead"`
	Joins      int64 `json:"joins"`
	RSS        int64 `json:"rss"`
}

func dial(id int) (*conn, error) {
	d := websocket.Dialer{HandshakeTimeout: 10 * time.Second, ReadBufferSize: 2048, WriteBufferSize: 256}
	ws, _, err := d.Dial(fmt.Sprintf("ws://%s:%d/ws?id=%d", *host, 8080+id%*ports, id), nil)
	if err != nil {
		return nil, err
	}
	return &conn{ws: ws, subs: gen.Subs(id, *channels)}, nil
}

// count reads messages without decoding them.
func (c *conn) count() {
	for {
		_, frame, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		// tinywire frames 2 and 3 carry state, not a message
		if *mode != "tinywire" || frame[0] == 1 || frame[0] == 4 {
			c.msgs.Add(1)
		}
	}
}

func (c *conn) fail(format string, a ...any) {
	c.errs.Add(1)
	c.mu.Lock()
	if c.first == "" {
		c.first = fmt.Sprintf(format, a...)
	}
	c.mu.Unlock()
}

func number(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case float64:
		return int64(x)
	}
	return -1
}

// decoder returns the function that turns a frame into an event for this mode.
func decoder() func(frame []byte) (map[string]any, error) {
	fromJSON := func(b []byte, err error) (map[string]any, error) {
		var ev map[string]any
		if err == nil {
			err = json.Unmarshal(b, &ev)
		}
		return ev, err
	}
	switch *mode {
	case "tinywire":
		rx := tinywire.NewReceiver(tinywire.Options{})
		return func(frame []byte) (map[string]any, error) {
			ev, err := rx.Decode(frame)
			if ev == nil {
				return nil, err
			}
			return ev.Data, nil
		}
	case "zstd":
		d, buf := zstd.NewDecoder(false), []byte(nil)
		return func(frame []byte) (map[string]any, error) {
			var err error
			buf, err = d.Decompress(buf[:0], frame)
			return fromJSON(buf, err)
		}
	case "deflate", "deflate0":
		d := deflate.NewDec()
		return func(frame []byte) (map[string]any, error) { return fromJSON(d.Decompress(frame, *mode == "deflate0")) }
	}
	return func(frame []byte) (map[string]any, error) { return fromJSON(frame, nil) }
}

// check decodes every message and compares it with what the server's
// generator for that channel must have produced.
func (c *conn) check() {
	type replay struct {
		chat *gen.Chat
		seq  int64
		want *gen.Message
	}
	chans := map[int64]*replay{}
	for _, i := range c.subs {
		chans[int64(i)] = &replay{chat: gen.NewChatCh(i)}
	}
	decode := decoder()
	for {
		_, frame, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		now := time.Now().UnixMicro()
		ev, err := decode(frame)
		if err != nil {
			c.fail("%v", err)
			return
		}
		if ev == nil {
			continue
		}
		d, _ := ev["d"].(map[string]any)
		author, _ := d["author"].(map[string]any)
		r, seq := chans[number(ev["ch"])], number(ev["s"])
		switch {
		case r == nil:
			c.fail("message for a channel this connection did not join")
		case seq <= r.seq || (r.seq > 0 && seq != r.seq+1):
			c.fail("channel %v: message %d after %d", ev["ch"], seq, r.seq)
		default:
			// a connection that joined late starts at the channel's current message
			for ; r.seq < seq; r.seq++ {
				r.want = r.chat.Next(0)
			}
			if d["content"] != r.want.Content || author["id"] != r.want.Author.ID || author["avatar"] != r.want.Author.Avatar {
				c.fail("channel %v message %d differs", ev["ch"], seq)
			}
		}
		c.mu.Lock()
		c.lat = append(c.lat, now-number(d["ts"]))
		c.mu.Unlock()
		c.msgs.Add(1)
	}
}

func get(path string, out any) error {
	client := http.Client{Timeout: 5 * time.Minute}
	resp, err := client.Get(fmt.Sprintf("http://%s:8080%s", *host, path))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func emit(row map[string]any) {
	row["label"], row["mode"], row["conns"], row["channels"] = *label, *mode, *conns, *channels
	b, _ := json.Marshal(row)
	fmt.Println(string(b))
}

func fatal(msg string, err error) {
	emit(map[string]any{"error": msg + ": " + err.Error()})
	os.Exit(1)
}

func connectAll() []*conn {
	all := make([]*conn, *conns)
	var wg sync.WaitGroup
	var failed atomic.Int64
	slots := make(chan struct{}, 128)
	for id := range all {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			for try := 0; try < 5 && all[id] == nil; try++ {
				if all[id], _ = dial(id); all[id] == nil {
					time.Sleep(200 * time.Millisecond)
				}
			}
			if all[id] == nil {
				failed.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := failed.Load(); n > 0 {
		fatal("connect", fmt.Errorf("%d of %d connections failed", n, *conns))
	}
	every := *conns / *verify
	for id, c := range all {
		if id%every == 0 && id/every < *verify {
			go c.check()
		} else {
			go c.count()
		}
	}
	return all
}

// joinDuring opens verifying connections at joinRate until stop is closed.
func joinDuring(stop chan struct{}, nextID *int) []*conn {
	if *joinRate <= 0 {
		<-stop
		return nil
	}
	var joined []*conn
	tick := time.NewTicker(time.Duration(float64(time.Second) / *joinRate))
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return joined
		case <-tick.C:
			if c, err := dial(*nextID); err == nil {
				go c.check()
				joined = append(joined, c)
			}
			*nextID++
		}
	}
}

func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return -1
	}
	return sorted[min(int(float64(len(sorted))*p), len(sorted)-1)]
}

func main() {
	flag.Parse()
	// Keep one thread awake so that latency is not dominated by how long an
	// idle virtual CPU takes to wake up.
	go func() {
		for {
			runtime.Gosched()
		}
	}()
	for try := 0; get("/ready", nil) != nil; try++ {
		if try > 600 {
			fatal("server", fmt.Errorf("not ready"))
		}
		time.Sleep(200 * time.Millisecond)
	}
	all := connectAll()
	time.Sleep(time.Second)
	var res serverResult
	if err := get(fmt.Sprintf("/run?rate=400&dur=%s", *warm), &res); err != nil {
		fatal("warm-up", err)
	}
	time.Sleep(time.Second)

	nextID, failures := *conns, 0
	for _, spec := range strings.Split(*rates, ",") {
		rateText, durText, hasDur := strings.Cut(spec, ":")
		rate, _ := strconv.ParseFloat(rateText, 64)
		runFor := *dur
		if hasDur {
			runFor, _ = time.ParseDuration(durText)
		}
		for attempt := 0; attempt < 2 && failures < 2; attempt++ {
			for _, c := range all {
				c.msgs.Store(0)
				c.mu.Lock()
				c.lat = c.lat[:0]
				c.mu.Unlock()
			}
			stop, joined := make(chan struct{}), make(chan []*conn)
			go func() { joined <- joinDuring(stop, &nextID) }()
			err := get(fmt.Sprintf("/run?rate=%g&dur=%s", rate, runFor), &res)
			close(stop)
			newcomers := <-joined
			if err != nil {
				fatal("run", err)
			}

			// Give deliveries up to five seconds to arrive, then count the
			// connections that are still missing messages.
			short := 0
			for wait := 0; wait < 50; wait++ {
				time.Sleep(100 * time.Millisecond)
				short = 0
				for _, c := range all {
					want := int64(0)
					for _, ch := range c.subs {
						want += int64(res.Counts[ch])
					}
					if c.msgs.Load() != want {
						short++
					}
				}
				if short == 0 && wait >= 2 {
					break
				}
			}
			all = append(all, newcomers...) // complete from the next run on

			var lat []int64
			var errs int64
			first := ""
			for _, c := range all {
				errs += c.errs.Load()
				c.mu.Lock()
				lat = append(lat, c.lat...)
				if first == "" {
					first = c.first
				}
				c.mu.Unlock()
			}
			slices.Sort(lat)
			p99 := percentile(lat, 0.99)
			pass := !res.Aborted && short == 0 && errs == 0 && res.Dead == 0 && p99 >= 0 && p99 <= 50000
			deliveries := float64(max(res.Deliveries, 1))
			emit(map[string]any{
				"rate": rate, "dur_s": runFor.Seconds(), "attempt": attempt, "pass": pass, "short": short,
				"verify_errs": errs, "first_err": first, "aborted": res.Aborted, "dead": res.Dead, "joins": res.Joins,
				"updates": res.Updates, "deliveries": res.Deliveries, "p50_us": percentile(lat, 0.5), "p99_us": p99,
				"bytes_per_msg":  float64(res.WireBytes) / deliveries,
				"cpu_pct":        100 * float64(res.CPUUs) / float64(max(res.WallUs, 1)),
				"cpu_us_per_msg": float64(res.CPUUs) / deliveries,
				"rss_mb":         float64(res.RSS) / (1 << 20),
			})
			if pass {
				failures = 0
				break
			}
			failures++
		}
		if failures >= 2 {
			break
		}
	}
}
