package main

import (
	"log/slog"

	"github.com/fiztoz/kafka-phoenix-ext/internal/config"
	srvhttp "github.com/fiztoz/kafka-phoenix-ext/internal/http"
	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

// version is stamped at build time: -ldflags "-X main.version=0.1.0".
var version = "dev"

// newHTTPServer wires the dashboard/API server deps from environment config.
func newHTTPServer(cfg *config.Config, m *poller.Manager, st store.Store, log *slog.Logger) (*srvhttp.Server, error) {
	deps := srvhttp.Deps{
		BasePath:          cfg.BasePath,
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
