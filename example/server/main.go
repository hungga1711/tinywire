// A chat-style server: every WebSocket client joins "room:lobby" and
// receives one event per second.
//
//	go run ./example/server
package main

import (
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/hungga1711/tinywire"
)

// wsConn adapts a WebSocket connection to tinywire.Conn.
type wsConn struct {
	mu sync.Mutex
	ws *websocket.Conn
}

func (c *wsConn) Send(frame []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ws.WriteMessage(websocket.BinaryMessage, frame)
}

func main() {
	hub := tinywire.NewHub(tinywire.Options{})
	up := websocket.Upgrader{}

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := &wsConn{ws: ws}
		hub.Subscribe("room:lobby", c)
		defer hub.Remove(c)
		for { // read until the client goes away
			if _, _, err := ws.NextReader(); err != nil {
				return
			}
		}
	})

	go func() {
		for n := int64(1); ; n++ {
			time.Sleep(time.Second)
			hub.Publish("room:lobby", map[string]any{
				"type": "message",
				"seq":  n,
				"author": map[string]any{
					"id":   "1100000000000000042",
					"name": "ada",
				},
				"text": "hello from the server",
				"ts":   time.Now().UnixMilli(),
			})
		}
	}()

	log.Println("listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
