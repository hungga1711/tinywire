// Prints every event the example server sends.
//
//	go run ./example/client
package main

import (
	"log"

	"github.com/gorilla/websocket"

	"github.com/hungga1711/tinywire"
)

func main() {
	ws, _, err := websocket.DefaultDialer.Dial("ws://localhost:8080/ws", nil)
	if err != nil {
		log.Fatal(err)
	}
	rx := tinywire.NewReceiver(tinywire.Options{})
	for {
		_, frame, err := ws.ReadMessage()
		if err != nil {
			log.Fatal(err)
		}
		ev, err := rx.Decode(frame)
		if err != nil {
			log.Fatal(err)
		}
		if ev != nil { // nil: a frame that only carried state
			log.Printf("%s %d bytes on the wire -> %v", ev.Channel, len(frame), ev.Data)
		}
	}
}
