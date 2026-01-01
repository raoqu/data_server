package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"data_server/internal/model"
)

func main() {
	wsURL := flag.String("url", "ws://localhost:8080/ws", "websocket url")
	view := flag.String("view", "view1", "view name")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)

	u, err := url.Parse(*wsURL)
	if err != nil {
		logger.Fatalf("invalid url: %v", err)
	}

	req := model.SubscribeRequest{
		View: *view,
		Source: []model.Source{
			{Name: "mqtt1"},
			{Name: "mqtt2"},
		},
		Data: []model.DataSpec{
			{Name: "data1", Source: "mqtt1", Point: "$.data.active_energy_abs_total", Interval: 3000},
			{Name: "data2", Source: "mqtt2", Point: "$", Interval: 5000},
		},
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	backoff := 500 * time.Millisecond
	for {
		select {
		case sig := <-sigCh:
			logger.Printf("exit signal: %s", sig.String())
			return
		default:
		}

		logger.Printf("connecting to %s", u.String())
		c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
		if err != nil {
			logger.Printf("dial failed: %v", err)
			time.Sleep(backoff)
			if backoff < 5*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 500 * time.Millisecond
		logger.Printf("connected")

		b, _ := json.Marshal(req)
		if err := c.WriteMessage(websocket.TextMessage, b); err != nil {
			logger.Printf("send subscribe failed: %v", err)
			_ = c.Close()
			continue
		}
		logger.Printf("sent subscribe: %s", string(b))

		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				_, msg, err := c.ReadMessage()
				if err != nil {
					logger.Printf("read error: %v", err)
					return
				}
				fmt.Println(string(msg))
			}
		}()

		ticker := time.NewTicker(20 * time.Second)
		for {
			select {
			case <-sigCh:
				_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
				_ = c.Close()
				return
			case <-done:
				_ = c.Close()
				ticker.Stop()
				goto RECONNECT
			case <-ticker.C:
				_ = c.WriteMessage(websocket.PingMessage, nil)
			}
		}
	RECONNECT:
	}
}
