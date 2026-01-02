package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"data_server/internal/cache"
	"data_server/internal/config"
	"data_server/internal/mqtt"
	"data_server/internal/ws"
)

type status struct {
	Timestamp string                `json:"timestamp"`
	Clients   []ws.ClientInfo       `json:"clients"`
	Upstreams []mqtt.ConnectionInfo `json:"upstreams"`
}

type metrics struct {
	UptimeSeconds int64 `json:"uptime_seconds"`

	Clients int `json:"clients"`
	Views   int `json:"views"`

	MQTTConnections int `json:"mqtt_connections"`
	MQTTBindings    int `json:"mqtt_bindings"`

	CacheViews int `json:"cache_views"`
	CacheKeys  int `json:"cache_keys"`

	GoVersion string `json:"go_version"`
	NumGor    int    `json:"num_goroutine"`
	MemAlloc  uint64 `json:"mem_alloc"`
	MemSys    uint64 `json:"mem_sys"`
}

func main() {
	cfgPath := flag.String("config", "./config.yaml", "config path")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Fatalf("load config failed: %v", err)
	}

	c := cache.NewMemoryCache()
	mm := mqtt.NewManager(c, logger)
	wss := ws.NewService(cfg, c, mm, logger)

	mux := http.NewServeMux()
	mux.HandleFunc(cfg.Server.WSPath, wss.HandleWS)

	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		out := status{
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Clients:   wss.ListClients(),
			Upstreams: mm.ListConnections(),
		}
		b, _ := json.MarshalIndent(out, "", "  ")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})

	fs := http.FileServer(http.Dir(cfg.Server.StaticDir))
	mux.Handle("/", fs)

	startedAt := time.Now()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		clients, views := wss.Stats()
		mc, mb := mm.Stats()
		cs := c.Stats()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)

		out := metrics{
			UptimeSeconds:   int64(time.Since(startedAt).Seconds()),
			Clients:         clients,
			Views:           views,
			MQTTConnections: mc,
			MQTTBindings:    mb,
			CacheViews:      cs.Views,
			CacheKeys:       cs.Keys,
			GoVersion:       runtime.Version(),
			NumGor:          runtime.NumGoroutine(),
			MemAlloc:        ms.Alloc,
			MemSys:          ms.Sys,
		}

		b, _ := json.MarshalIndent(out, "", "  ")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok"))
	})

	h := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Printf("http listening on %s (ws=%s static=%s)", cfg.Server.Listen, cfg.Server.WSPath, cfg.Server.StaticDir)
		errCh <- h.ListenAndServe()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Printf("shutdown signal: %s", sig.String())
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed {
			logger.Printf("http server error: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.Shutdown(ctx); err != nil {
		logger.Printf("shutdown error: %v", err)
	} else {
		logger.Printf("shutdown complete")
	}

	fmt.Println()
}
