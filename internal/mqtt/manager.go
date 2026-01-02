package mqtt

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/tidwall/gjson"

	"data_server/internal/cache"
	"data_server/internal/model"
	"data_server/internal/upstream"
)

type Manager struct {
	mu      sync.RWMutex
	conns   map[string]*conn
	c       cache.Cache
	logger  *log.Logger
	qos     byte
	clientN int
}

type conn struct {
	key     string
	cfg     model.Connection
	srcName string
	client  mqtt.Client

	mu       sync.RWMutex
	bindings map[string]map[string]upstream.Binding // view -> dataName -> binding

	online bool
}

type ConnectionInfo struct {
	Key      string `json:"key"`
	Source   string `json:"source"`
	Type     string `json:"type"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Topic    string `json:"topic"`
	Online   bool   `json:"online"`
	Bindings int    `json:"bindings"`
}

func NewManager(c cache.Cache, logger *log.Logger) *Manager {
	return &Manager{conns: map[string]*conn{}, c: c, logger: logger, qos: 0}
}

func (m *Manager) Stats() (connections int, bindings int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	connections = len(m.conns)
	for _, c := range m.conns {
		c.mu.RLock()
		for _, byName := range c.bindings {
			bindings += len(byName)
		}
		c.mu.RUnlock()
	}
	return connections, bindings
}

func (m *Manager) ListConnections() []ConnectionInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ConnectionInfo, 0, len(m.conns))
	for _, c := range m.conns {
		bN := 0
		c.mu.RLock()
		for _, byName := range c.bindings {
			bN += len(byName)
		}
		c.mu.RUnlock()
		out = append(out, ConnectionInfo{
			Key:      c.key,
			Source:   c.srcName,
			Type:     c.cfg.Type,
			Host:     c.cfg.Host,
			Port:     c.cfg.Port,
			Topic:    c.cfg.Topic,
			Online:   c.online,
			Bindings: bN,
		})
	}
	return out
}

func (m *Manager) EnsureConnection(srcName string, cfg model.Connection) (string, error) {
	key := connKey(srcName, cfg)

	m.mu.Lock()
	existing, ok := m.conns[key]
	if ok {
		m.mu.Unlock()
		return existing.key, nil
	}

	mcfg := cfg
	m.clientN++
	clientID := fmt.Sprintf("data_server_%s_%d", srcName, m.clientN)

	opts := mqtt.NewClientOptions()
	opts.AddBroker(fmt.Sprintf("tcp://%s:%d", mcfg.Host, mcfg.Port))
	if mcfg.Username != "" {
		opts.SetUsername(mcfg.Username)
		if mcfg.Password != "" {
			opts.SetPassword(mcfg.Password)
		}
	}
	opts.SetClientID(clientID)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(2 * time.Second)

	c := &conn{key: key, cfg: mcfg, srcName: srcName, bindings: map[string]map[string]upstream.Binding{}}
	opts.SetDefaultPublishHandler(func(_ mqtt.Client, msg mqtt.Message) {
		c.handleMessage(m.c, msg.Payload())
	})

	client := mqtt.NewClient(opts)
	tok := client.Connect()
	connectTimeout := 30 * time.Second
	if !tok.WaitTimeout(connectTimeout) {
		client.Disconnect(250)
		m.mu.Unlock()
		return "", fmt.Errorf("mqtt connect timeout: source=%s broker=%s:%d clientID=%s", srcName, mcfg.Host, mcfg.Port, clientID)
	}
	if err := tok.Error(); err != nil {
		client.Disconnect(250)
		m.mu.Unlock()
		return "", fmt.Errorf("mqtt connect error: %w", err)
	}
	c.client = client
	c.online = true

	st := client.Subscribe(mcfg.Topic, m.qos, nil)
	subscribeTimeout := 30 * time.Second
	if !st.WaitTimeout(subscribeTimeout) {
		client.Disconnect(250)
		m.mu.Unlock()
		return "", fmt.Errorf("mqtt subscribe timeout: %s", mcfg.Topic)
	}
	if err := st.Error(); err != nil {
		client.Disconnect(250)
		m.mu.Unlock()
		return "", fmt.Errorf("mqtt subscribe error: %w", err)
	}

	m.conns[key] = c
	m.mu.Unlock()
	m.logger.Printf("mqtt connected source=%s host=%s port=%d topic=%s", srcName, mcfg.Host, mcfg.Port, mcfg.Topic)
	return key, nil
}

func (m *Manager) AddBinding(connKey string, b upstream.Binding) {
	m.mu.RLock()
	c := m.conns[connKey]
	m.mu.RUnlock()
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	byName, ok := c.bindings[b.View]
	if !ok {
		byName = map[string]upstream.Binding{}
		c.bindings[b.View] = byName
	}
	byName[b.DataName] = b
}

func (m *Manager) RemoveView(view string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, c := range m.conns {
		c.mu.Lock()
		delete(c.bindings, view)
		c.mu.Unlock()
	}
}

func (c *conn) handleMessage(cache cache.Cache, payload []byte) {
	c.mu.RLock()
	bindingsByView := make(map[string]map[string]upstream.Binding, len(c.bindings))
	for v, byName := range c.bindings {
		copyByName := make(map[string]upstream.Binding, len(byName))
		for k, b := range byName {
			copyByName[k] = b
		}
		bindingsByView[v] = copyByName
	}
	c.mu.RUnlock()

	now := time.Now()
	for view, byName := range bindingsByView {
		for _, b := range byName {
			val := extract(payload, b.Point)
			if val == nil {
				continue
			}
			cache.Set(view, b.DataName, val, now)
		}
	}
}

func extract(payload []byte, point string) interface{} {
	if point == "" {
		return nil
	}
	if point == "$" {
		return json.RawMessage(append([]byte(nil), payload...))
	}
	path := point
	if len(path) >= 2 && path[0:2] == "$." {
		path = path[2:]
	} else if path == "$" {
		path = ""
	}
	if path == "" {
		return nil
	}
	res := gjson.GetBytes(payload, path)
	if !res.Exists() {
		return nil
	}
	return res.Value()
}

func connKey(srcName string, cfg model.Connection) string {
	h := sha1.New()
	_, _ = h.Write([]byte(fmt.Sprintf("%s|%s|%d|%s|%s|%s", srcName, cfg.Host, cfg.Port, cfg.Username, cfg.Topic, cfg.Type)))
	return srcName + "_" + hex.EncodeToString(h.Sum(nil))
}
