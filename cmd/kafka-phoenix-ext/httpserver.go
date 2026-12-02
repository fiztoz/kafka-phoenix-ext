package main

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/config"
	srvhttp "github.com/fiztoz/kafka-phoenix-ext/internal/http"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 30 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 60 * time.Second
)

// newHTTPServer wires the dashboard/API server deps from environment config.
func newHTTPServer(cfg *config.Config, m *poller.Manager, st store.Store, log *slog.Logger) (*srvhttp.Server, error) {
	return srvhttp.New(srvhttp.Deps{
		BasePath:      cfg.BasePath,
		UIToken:       cfg.UIToken,
		Clusters:      m,
		Store:         st,
		Log:           log,
		LegacyCluster: cfg.LegacyCluster,
	})
}

// newNetHTTPServer bounds every phase in which a client can retain a
// connection. Handler request-body limits provide a second, size-based bound.
func newNetHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}
}
