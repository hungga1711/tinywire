// Cross-language check of the wire format.
//
//	interop gen file.json     a Go hub records what each peer is sent
//	interop check file.json   a Go receiver decodes what another hub recorded
package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"reflect"

	"github.com/hungga1711/tinywire"
	"github.com/hungga1711/tinywire/bench/gen"
)

type rec struct {
	Channel string         `json:"channel"`
	Data    map[string]any `json:"data"`
}

type peerFile struct {
	Frames []string `json:"frames"`
	Events []rec    `json:"events"`
}

type peer struct{ f peerFile }

func (p *peer) Send(b []byte) error {
	p.f.Frames = append(p.f.Frames, base64.StdEncoding.EncodeToString(b))
	return nil
}

func norm(v any) any {
	b, _ := json.Marshal(v)
	var x any
	json.Unmarshal(b, &x)
	return x
}

func main() {
	if len(os.Args) != 3 {
		log.Fatal("usage: interop gen|check file")
	}
	if os.Args[1] == "gen" {
		hub := tinywire.NewHub(tinywire.Options{DictAfter: 400, Contexts: 2})
		rng := rand.New(rand.NewSource(7))
		chats := []*gen.Chat{gen.NewChatCh(0), gen.NewChatCh(1), gen.NewChatCh(2), gen.NewChatCh(3)}
		var peers []*peer
		subs := map[*peer]map[int]bool{}
		add := func() {
			p := &peer{}
			peers = append(peers, p)
			subs[p] = map[int]bool{}
			for i := range chats {
				if rng.Intn(2) == 0 || i == 0 {
					hub.Subscribe(fmt.Sprint("room:", i), p)
					subs[p][i] = true
				}
			}
		}
		add()
		add()
		ts := int64(1700000000000000)
		for seq := 1; seq <= 1500; seq++ {
			if seq%150 == 0 {
				add()
			}
			i := rng.Intn(len(chats))
			ts += int64(rng.Intn(400000))
			m := chats[i].Next(ts)
			ev := map[string]any{
				"t": "MESSAGE_CREATE", "s": int64(seq), "ratio": float64(seq) / 7,
				"d": map[string]any{
					"id": m.ID, "content": m.Content, "ts": m.Ts, "pinned": seq%9 == 0,
					"author":   map[string]any{"id": m.Author.ID, "username": m.Author.Username},
					"mentions": []any{}, "ref": nil, "tags": []any{"a", float64(seq % 3)},
				},
			}
			if err := hub.Publish(fmt.Sprint("room:", i), ev); err != nil {
				log.Fatal(err)
			}
			for _, p := range peers {
				if subs[p][i] {
					p.f.Events = append(p.f.Events, rec{fmt.Sprint("room:", i), ev})
				}
			}
		}
		var out []peerFile
		for _, p := range peers {
			out = append(out, p.f)
		}
		b, _ := json.Marshal(out)
		if err := os.WriteFile(os.Args[2], b, 0o644); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("go hub: %d peers recorded\n", len(out))
		return
	}
	b, err := os.ReadFile(os.Args[2])
	if err != nil {
		log.Fatal(err)
	}
	var in []peerFile
	if err := json.Unmarshal(b, &in); err != nil {
		log.Fatal(err)
	}
	total := 0
	for n, p := range in {
		rx := tinywire.NewReceiver(tinywire.Options{})
		k := 0
		for _, f := range p.Frames {
			raw, _ := base64.StdEncoding.DecodeString(f)
			ev, err := rx.Decode(raw)
			if err != nil {
				log.Fatalf("peer %d: %v", n, err)
			}
			if ev == nil {
				continue
			}
			if k >= len(p.Events) || ev.Channel != p.Events[k].Channel || !reflect.DeepEqual(norm(ev.Data), norm(p.Events[k].Data)) {
				log.Fatalf("peer %d event %d differs:\n got %v\nwant %v", n, k, ev.Data, p.Events[k].Data)
			}
			k++
		}
		if k != len(p.Events) {
			log.Fatalf("peer %d: %d events, want %d", n, k, len(p.Events))
		}
		total += k
		rx.Close()
	}
	fmt.Printf("go receiver: %d peers, %d events match\n", len(in), total)
}
