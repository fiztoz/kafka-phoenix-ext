package main

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/config"
	srvhttp "github.com/fiztoz/kafka-phoenix-ext/internal/http"
	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

// version is stamped at build time: -ldflags "-X main.version=0.1.0".
var version = "dev"

const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 30 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 60 * time.Second
)

// newHTTPServer wires the dashboard/API server deps from environment config.
func newHTTPServer(cfg *config.Config, m *poller.Manager, st store.Store, log *slog.Logger) (*srvhttp.Server, error) {
	deps := srvhttp.Deps{
		BasePath:          cfg.BasePath,
		Launch:            cfg.Launch,
		UIToken:           cfg.UIToken,
		UnsafeAllowNoAuth: cfg.UIUnsafeAllowNoAuth,
		Version:           version,
		ExtensionID:       cfg.PhoenixExtensionID,
		Clusters:          m,
		Store:             st,
		Log:               log,
		LegacyCluster:     cfg.LegacyCluster,
	}
	if cfg.PhoenixIdentitySecret != "" {
		v, err := identity.NewVerifier(cfg.PhoenixIdentitySecret, cfg.PhoenixExtensionID)
		if err != nil {
			return nil, err
		}
		deps.Identity = v
	}
	return srvhttp.New(deps)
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
