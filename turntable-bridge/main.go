package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var (
	upgrader = websocket.Upgrader{
		CheckOrigin:     func(r *http.Request) bool { return true },
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
	}

	clients   = make(map[*websocket.Conn]bool)
	clientsMu sync.RWMutex
	broadcast = make(chan []byte, 256)

	pongWait   = 60 * time.Second
	pingPeriod = (pongWait * 9) / 10
	writeWait  = 10 * time.Second
)

type RpmMessage struct {
	Type        string  `json:"type"`
	SensorID    string  `json:"sensor_id"`
	Timestamp   float64 `json:"timestamp"`
	RPM         float64 `json:"rpm"`
	StandardRPM float64 `json:"standard_rpm"`
	Deviation   float64 `json:"deviation"`
}

func removeClient(conn *websocket.Conn) {
	clientsMu.Lock()
	delete(clients, conn)
	count := len(clients)
	clientsMu.Unlock()
	log.Printf("[bridge] client removed (total: %d)", count)
}

func handleSensor(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[bridge] sensor upgrade error: %v", err)
		return
	}
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	go func() {
		ticker := time.NewTicker(pingPeriod)
		defer ticker.Stop()
		for range ticker.C {
			conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				conn.Close()
				return
			}
		}
	}()

	log.Printf("[bridge] sensor connected from %s", conn.RemoteAddr())

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			log.Printf("[bridge] sensor read error: %v", err)
			break
		}

		var msg RpmMessage
		if err := json.Unmarshal(message, &msg); err != nil {
			log.Printf("[bridge] invalid message from sensor: %v", err)
			continue
		}

		log.Printf("[bridge] sensor: rpm=%.3f dev=%+.3f", msg.RPM, msg.Deviation)
		broadcast <- message
	}

	log.Printf("[bridge] sensor disconnected")
}

func handleClient(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[bridge] client upgrade error: %v", err)
		return
	}
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	conn.SetCloseHandler(func(code int, text string) error {
		log.Printf("[bridge] client close handler: code=%d text=%s", code, text)
		return nil
	})

	clientsMu.Lock()
	clients[conn] = true
	count := len(clients)
	clientsMu.Unlock()

	log.Printf("[bridge] client connected from %s (total: %d)", conn.RemoteAddr(), count)

	go func() {
		ticker := time.NewTicker(pingPeriod)
		defer ticker.Stop()
		for range ticker.C {
			conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				removeClient(conn)
				conn.Close()
				return
			}
		}
	}()

	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				log.Printf("[bridge] client read error: %v", err)
			}
			break
		}
	}

	removeClient(conn)
}

func broadcaster() {
	for msg := range broadcast {
		var dead []*websocket.Conn

		clientsMu.RLock()
		for client := range clients {
			client.SetWriteDeadline(time.Now().Add(writeWait))
			err := client.WriteMessage(websocket.TextMessage, msg)
			if err != nil {
				log.Printf("[bridge] write error to %s: %v", client.RemoteAddr(), err)
				dead = append(dead, client)
			}
		}
		clientsMu.RUnlock()

		if len(dead) > 0 {
			clientsMu.Lock()
			for _, c := range dead {
				delete(clients, c)
				c.Close()
			}
			count := len(clients)
			clientsMu.Unlock()
			log.Printf("[bridge] removed %d dead clients (total: %d)", len(dead), count)
		}
	}
}

func main() {
	http.HandleFunc("/ws/sensor", handleSensor)
	http.HandleFunc("/ws/client", handleClient)

	go broadcaster()

	addr := ":8080"
	log.Printf("[bridge] Turntable Bridge listening on %s", addr)
	log.Printf("[bridge]   sensor endpoint: ws://localhost%s/ws/sensor", addr)
	log.Printf("[bridge]   client endpoint: ws://localhost%s/ws/client", addr)

	if err := http.ListenAndServe(addr, nil); err != nil {
		log.Fatalf("[bridge] server error: %v", err)
	}
}
