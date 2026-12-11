// Benchmark server: every connection subscribes to 5-20 channels and every
// message goes to one channel. Driven by bench/cmd/load.
//
//	-mode none      JSON, no compression
//	      deflate0  permessage-deflate without context takeover (compressed once, shared)
//	      deflate   permessage-deflate with context takeover (one zlib stream per connection)
//	      zstd      one zstd stream per connection
//	      tinywire   this library
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"github.com/hungga1711/tinywire"
	"github.com/hungga1711/tinywire/bench/deflate"
	"github.com/hungga1711/tinywire/bench/gen"
	"github.com/hungga1711/tinywire/internal/zstd"
)

var (
	mode     = flag.String("mode", "none", "")
	channels = flag.Int("channels", 200, "")
	ports    = flag.Int("ports", 1, "listen on 8080..8080+ports-1")
)

type client struct {
	ws      *websocket.Conn
	mu      sync.Mutex
	zstd    *zstd.Encoder
	deflate *deflate.Enc
	buf     []byte
	dead    bool
}

func (c *client) Send(frame []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ws.WriteMessage(websocket.BinaryMessage, frame)
}

type channel struct {
	name string
	chat *gen.Chat
	seq  uint64
	subs []*client
}

type result struct {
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

type server struct {
	mu       sync.Mutex // guards channels and the shared encoder
	channels []*channel
	hub      *tinywire.Hub
	shared   *deflate.Enc
	pick     *rand.Zipf
	payload  []byte

	deliveries, wireBytes int64
	dead, joins           atomic.Int64
}

func (s *server) join(id int, c *client) {
	switch *mode {
	case "zstd":
		c.zstd = zstd.NewEncoder(false)
	case "deflate":
		c.deflate = deflate.NewEnc()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, i := range gen.Subs(id, *channels) {
		if s.hub != nil {
			s.hub.Subscribe(s.channels[i].name, c)
		} else {
			s.channels[i].subs = append(s.channels[i].subs, c)
		}
	}
	s.joins.Add(1)
}

// perConn compresses the payload on c's own stream and writes it.
func (c *client) perConn(payload []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	if c.zstd != nil {
		c.buf, err = c.zstd.Compress(c.buf[:0], payload)
	} else {
		c.buf, err = c.deflate.Compress(c.buf[:0], payload, false)
	}
	if err != nil {
		return 0, err
	}
	return len(c.buf), c.ws.WriteMessage(websocket.BinaryMessage, c.buf)
}

func (s *server) publish(i int, ts int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := s.channels[i]
	ch.seq++
	event := ch.chat.Next(ts).Map(ch.seq)
	event["ch"] = i
	if s.hub != nil {
		if err := s.hub.Publish(ch.name, event); err != nil {
			log.Fatal(err)
		}
		return
	}
	payload, _ := json.Marshal(event)
	var shared *websocket.PreparedMessage
	switch *mode {
	case "deflate0":
		s.payload, _ = s.shared.Compress(s.payload[:0], payload, true)
		payload = s.payload
		fallthrough
	case "none":
		shared, _ = websocket.NewPreparedMessage(websocket.BinaryMessage, payload)
	}
	for _, c := range ch.subs {
		if c.dead {
			continue
		}
		n, err := len(payload), error(nil)
		if shared != nil {
			err = c.ws.WritePreparedMessage(shared)
		} else {
			n, err = c.perConn(payload)
		}
		if err != nil {
			c.dead = true
			s.dead.Add(1)
			continue
		}
		s.deliveries++
		s.wireBytes += int64(n)
	}
}

// totals returns deliveries and bytes on the wire so far.
func (s *server) totals() (int64, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hub == nil {
		return s.deliveries, s.wireBytes
	}
	st := s.hub.Stats()
	return st.Deliveries, st.MessageBytes + st.CatchupBytes + st.DictBytes
}

func cpuMicros() int64 {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return ru.Utime.Sec*1e6 + int64(ru.Utime.Usec) + ru.Stime.Sec*1e6 + int64(ru.Stime.Usec)
}

func rss() int64 {
	b, _ := os.ReadFile("/proc/self/statm")
	if f := strings.Fields(string(b)); len(f) > 1 {
		pages, _ := strconv.ParseInt(f[1], 10, 64)
		return pages * int64(os.Getpagesize())
	}
	return 0
}

// run publishes at a fixed rate; a message is never sent early, and the run
// is abandoned when it falls a second behind.
func (s *server) run(rate float64, dur time.Duration) result {
	res := result{Counts: make([]int, *channels)}
	interval := time.Duration(float64(time.Second) / rate)
	d0, w0 := s.totals()
	j0, cpu0, start := s.joins.Load(), cpuMicros(), time.Now()
	for i := 0; i < int(rate*dur.Seconds()); i++ {
		due := start.Add(time.Duration(i) * interval)
		time.Sleep(time.Until(due))
		if time.Since(due) > time.Second {
			res.Aborted = true
			break
		}
		ch := int(s.pick.Uint64())
		s.publish(ch, due.UnixMicro())
		res.Counts[ch]++
		res.Updates++
	}
	d1, w1 := s.totals()
	res.Deliveries, res.WireBytes = d1-d0, w1-w0
	res.WallUs, res.CPUUs = time.Since(start).Microseconds(), cpuMicros()-cpu0
	res.Dead, res.Joins, res.RSS = s.dead.Load(), s.joins.Load()-j0, rss()
	return res
}

func main() {
	flag.Parse()
	s := &server{shared: deflate.NewEnc()}
	if *mode == "tinywire" {
		s.hub = tinywire.NewHub(tinywire.Options{OnDrop: func(tinywire.Conn, error) { s.dead.Add(1) }})
	}
	for i := 0; i < *channels; i++ {
		s.channels = append(s.channels, &channel{name: "c" + strconv.Itoa(i), chat: gen.NewChatCh(i)})
	}
	// A few busy channels and a long quiet tail.
	s.pick = rand.NewZipf(rand.New(rand.NewSource(99)), 1.2, 4, uint64(*channels-1))

	var running sync.Mutex
	upgrader := websocket.Upgrader{ReadBufferSize: 512, WriteBufferSize: 1024}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.Atoi(r.URL.Query().Get("id"))
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		s.join(id, &client{ws: ws})
		for {
			if _, _, err := ws.NextReader(); err != nil {
				return
			}
		}
	})
	mux.HandleFunc("/run", func(w http.ResponseWriter, r *http.Request) {
		rate, _ := strconv.ParseFloat(r.URL.Query().Get("rate"), 64)
		dur, _ := time.ParseDuration(r.URL.Query().Get("dur"))
		if rate <= 0 || dur <= 0 {
			http.Error(w, "bad rate or dur", http.StatusBadRequest)
			return
		}
		running.Lock()
		defer running.Unlock()
		json.NewEncoder(w).Encode(s.run(rate, dur))
	})
	mux.HandleFunc("/ready", func(http.ResponseWriter, *http.Request) {})
	for p := 1; p < *ports; p++ {
		go func() { log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", 8080+p), mux)) }()
	}
	log.Fatal(http.ListenAndServe(":8080", mux))
}
