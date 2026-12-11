// Package gen produces the synthetic chat workload. It is driven by a seeded
// PRNG so a client can replay the same sequence and check what it decoded.
package gen

import (
	_ "embed"
	"math/rand"
	"strconv"
	"strings"
)

//go:embed words.txt
var wordsRaw string

var words []string

func init() {
	words = strings.Fields(wordsRaw)
	r := rand.New(rand.NewSource(7))
	r.Shuffle(len(words), func(i, j int) { words[i], words[j] = words[j], words[i] })
}

type User struct {
	ID         string `json:"id"`
	Username   string `json:"username"`
	GlobalName string `json:"global_name"`
	Avatar     string `json:"avatar"`
}

type Message struct {
	ID              string `json:"id"`
	ChannelID       string `json:"channel_id"`
	GuildID         string `json:"guild_id"`
	Author          User   `json:"author"`
	Content         string `json:"content"`
	Ts              int64  `json:"ts"`
	Nonce           string `json:"nonce"`
	Type            int    `json:"type"`
	Flags           int    `json:"flags"`
	Pinned          bool   `json:"pinned"`
	Tts             bool   `json:"tts"`
	MentionEveryone bool   `json:"mention_everyone"`
}

type Chat struct {
	rng   *rand.Rand
	wz    *rand.Zipf
	uz    *rand.Zipf
	users []User
	n     uint64
	// Channel, when set, replaces the default channel id.
	Channel string
}

const chanBase = 1187402659336241235

// NewChatCh is the generator for channel ch of a multi-channel server.
func NewChatCh(ch int) *Chat {
	g := NewChat(int64(1000 + ch))
	g.Channel = strconv.FormatUint(chanBase+uint64(ch), 10)
	return g
}

// Subs is the set of channels connection id subscribes to: between 5 and 20
// of nch, chosen uniformly.
func Subs(id, nch int) []int {
	r := rand.New(rand.NewSource(int64(7919*id + 13)))
	k := 5 + r.Intn(16)
	if k > nch {
		k = nch
	}
	return r.Perm(nch)[:k]
}

const hexd = "0123456789abcdef"

func NewChat(seed int64) *Chat {
	g := &Chat{rng: rand.New(rand.NewSource(seed))}
	g.wz = rand.NewZipf(g.rng, 1.1, 1, uint64(len(words)-1))
	g.uz = rand.NewZipf(g.rng, 1.2, 1, 49)
	for i := 0; i < 50; i++ {
		av := make([]byte, 32)
		for j := range av {
			av[j] = hexd[g.rng.Intn(16)]
		}
		name := words[g.rng.Intn(len(words))] + strconv.Itoa(g.rng.Intn(100))
		g.users = append(g.users, User{
			ID:         strconv.FormatUint(1100000000000000000+uint64(g.rng.Int63n(100000000000000000)), 10),
			Username:   name,
			GlobalName: strings.ToUpper(name[:1]) + name[1:],
			Avatar:     string(av),
		})
	}
	return g
}

// Next produces one chat message. ts is in microseconds.
func (g *Chat) Next(ts int64) *Message {
	g.n++
	nw := 3 + int(g.rng.ExpFloat64()*8)
	if nw > 40 {
		nw = 40
	}
	var sb strings.Builder
	for i := 0; i < nw; i++ {
		if i > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString(words[g.wz.Uint64()])
	}
	u := g.users[g.uz.Uint64()]
	id := uint64(ts/1000-1420070400000)<<22 | (g.n & 0xfff)
	ch := "1187402659336241235"
	if g.Channel != "" {
		ch = g.Channel
	}
	return &Message{
		ID:        strconv.FormatUint(id, 10),
		ChannelID: ch,
		GuildID:   "1187402658040193064",
		Author:    u,
		Content:   sb.String(),
		Ts:        ts,
		Nonce:     strconv.FormatUint(id+4194304, 10),
	}
}

// Map is the same message as the nested object an application would hand to
// the library.
func (m *Message) Map(seq uint64) map[string]any {
	return map[string]any{
		"t": "MESSAGE_CREATE", "s": int64(seq), "op": int64(0),
		"d": map[string]any{
			"id": m.ID, "channel_id": m.ChannelID, "guild_id": m.GuildID,
			"author": map[string]any{
				"id": m.Author.ID, "username": m.Author.Username,
				"global_name": m.Author.GlobalName, "avatar": m.Author.Avatar,
			},
			"content": m.Content, "ts": m.Ts, "nonce": m.Nonce,
			"type": int64(m.Type), "flags": int64(m.Flags), "pinned": m.Pinned, "tts": m.Tts,
			"mention_everyone": m.MentionEveryone,
		},
	}
}
