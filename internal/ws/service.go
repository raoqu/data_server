package ws

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"data_server/internal/cache"
	"data_server/internal/config"
	"data_server/internal/model"
	"data_server/internal/upstream"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 20 * time.Second
	maxMsgSize = 2 << 20
)

type Service struct {
	cfg    config.Config
	cache  cache.Cache
	mqtt   upstream.Manager
	logger *log.Logger

	upgrader websocket.Upgrader

	mu          sync.RWMutex
	clients     map[*client]struct{}
	viewRefCnt  map[string]int
	sourceIndex map[string]model.Source
}

type client struct {
	conn        *websocket.Conn
	send        chan []byte
	view        string
	cancel      context.CancelFunc
	remoteAddr  string
	connectedAt time.Time
}

type ClientInfo struct {
	RemoteAddr  string `json:"remote_addr"`
	View        string `json:"view"`
	ConnectedAt string `json:"connected_at"`
}

func NewService(cfg config.Config, c cache.Cache, mm upstream.Manager, logger *log.Logger) *Service {
	s := &Service{
		cfg:    cfg,
		cache:  c,
		mqtt:   mm,
		logger: logger,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		},
		clients:     map[*client]struct{}{},
		viewRefCnt:  map[string]int{},
		sourceIndex: map[string]model.Source{},
	}
	for _, src := range cfg.MQTTSources {
		s.sourceIndex[src.Name] = src
	}
	return s
}

func (s *Service) HandleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.logger.Printf("ws upgrade error: %v", err)
		return
	}

	c := &client{conn: conn, send: make(chan []byte, 256), remoteAddr: r.RemoteAddr, connectedAt: time.Now()}
	s.register(c)

	go s.writePump(c)
	s.readPump(c)
}

func (s *Service) Stats() (clients int, views int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.clients), len(s.viewRefCnt)
}

func (s *Service) ListClients() []ClientInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ClientInfo, 0, len(s.clients))
	for c := range s.clients {
		out = append(out, ClientInfo{
			RemoteAddr:  c.remoteAddr,
			View:        c.view,
			ConnectedAt: c.connectedAt.UTC().Format(time.RFC3339Nano),
		})
	}
	return out
}

func (s *Service) register(c *client) {
	s.mu.Lock()
	s.clients[c] = struct{}{}
	s.mu.Unlock()
}

func (s *Service) unregister(c *client) {
	s.mu.Lock()
	delete(s.clients, c)
	view := c.view
	if view != "" {
		if n, ok := s.viewRefCnt[view]; ok {
			if n <= 1 {
				delete(s.viewRefCnt, view)
				go s.mqtt.RemoveView(view)
			} else {
				s.viewRefCnt[view] = n - 1
			}
		}
	}
	s.mu.Unlock()
}

func (s *Service) readPump(c *client) {
	defer func() {
		s.unregister(c)
		_ = c.conn.Close()
		if c.cancel != nil {
			c.cancel()
		}
		close(c.send)
	}()

	c.conn.SetReadLimit(maxMsgSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				s.logger.Printf("ws read error: %v", err)
			}
			return
		}
		var req model.SubscribeRequest
		if err := json.Unmarshal(message, &req); err != nil {
			s.sendJSON(c, model.ErrorMessage{Type: "error", Message: "invalid json"})
			continue
		}
		if err := s.applySubscription(c, req); err != nil {
			s.logger.Printf("apply subscription error: %v", err)
			s.sendJSON(c, model.ErrorMessage{Type: "error", Message: err.Error()})
			continue
		}
	}
}

func (s *Service) writePump(c *client) {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		_ = c.conn.Close()
	}()

	for {
		select {
		case msg, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (s *Service) sendJSON(c *client, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	select {
	case c.send <- b:
	default:
	}
}

func (s *Service) applySubscription(c *client, req model.SubscribeRequest) error {
	if req.View == "" {
		return errors.New("missing view")
	}
	if len(req.Data) == 0 {
		return errors.New("missing data")
	}

	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}

	s.mu.Lock()
	oldView := c.view
	newView := req.View
	c.view = newView
	if oldView != "" && oldView != newView {
		if n, ok := s.viewRefCnt[oldView]; ok {
			if n <= 1 {
				delete(s.viewRefCnt, oldView)
				go s.mqtt.RemoveView(oldView)
			} else {
				s.viewRefCnt[oldView] = n - 1
			}
		}
	}
	if oldView == "" {
		s.viewRefCnt[newView] = s.viewRefCnt[newView] + 1
	} else if oldView != newView {
		s.viewRefCnt[newView] = s.viewRefCnt[newView] + 1
	}
	s.mu.Unlock()

	sources := map[string]model.Connection{}
	for _, src := range req.Source {
		if src.Name == "" {
			continue
		}
		if src.Connection != nil {
			sources[src.Name] = *src.Connection
			continue
		}
		cfgSrc, ok := s.sourceIndex[src.Name]
		if !ok || cfgSrc.Connection == nil {
			return errors.New("unknown source: " + src.Name)
		}
		sources[src.Name] = *cfgSrc.Connection
	}

	for _, d := range req.Data {
		connCfg, ok := sources[d.Source]
		if !ok {
			cfgSrc, ok := s.sourceIndex[d.Source]
			if !ok || cfgSrc.Connection == nil {
				return errors.New("unknown source: " + d.Source)
			}
			connCfg = *cfgSrc.Connection
		}
		key, err := s.mqtt.EnsureConnection(d.Source, connCfg)
		if err != nil {
			return err
		}
		s.mqtt.AddBinding(key, upstream.Binding{View: req.View, DataName: d.Name, Point: d.Point})
	}

	byInterval := map[int64][]model.DataSpec{}
	var names []string
	for _, d := range req.Data {
		if d.Name == "" || d.Interval <= 0 {
			continue
		}
		names = append(names, d.Name)
		byInterval[d.Interval] = append(byInterval[d.Interval], d)
	}
	if len(byInterval) == 0 {
		return errors.New("no valid data specs")
	}

	snapshot := s.cache.Snapshot(req.View, names)
	if len(snapshot) > 0 {
		out := model.PushMessage{View: req.View, Timestamp: time.Now().UTC().Format(time.RFC3339Nano)}
		for _, n := range names {
			if e, ok := snapshot[n]; ok {
				out.Data = append(out.Data, model.PushData{Name: n, Value: e.Value})
			}
		}
		if len(out.Data) > 0 {
			s.sendJSON(c, out)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	for interval, specs := range byInterval {
		interval := interval
		specs := append([]model.DataSpec(nil), specs...)
		go s.runIntervalLoop(ctx, c, req.View, interval, specs)
	}

	return nil
}

func (s *Service) runIntervalLoop(ctx context.Context, c *client, view string, intervalMs int64, specs []model.DataSpec) {
	t := time.NewTicker(time.Duration(intervalMs) * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			var out model.PushMessage
			out.View = view
			out.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)

			for _, d := range specs {
				e, ok := s.cache.Get(view, d.Name)
				if !ok {
					continue
				}
				out.Data = append(out.Data, model.PushData{Name: d.Name, Value: e.Value})
			}
			if len(out.Data) == 0 {
				continue
			}
			b, err := json.Marshal(out)
			if err != nil {
				continue
			}
			select {
			case c.send <- b:
			case <-ctx.Done():
				return
			default:
			}
		}
	}
}
