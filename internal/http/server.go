// Package http serves the kafka-phoenix-ext dashboard, wallboard, JSON API
// and health endpoints. It renders server-side Go templates — no JS framework.
//
// Routes are cluster-scoped: /c/{cluster}/... for the UI and
// /health/c/{cluster}/... for Phoenix monitors. The unprefixed routes
// (/health/ready, /topic/{name}, ...) stay bound to one legacy cluster so
// monitors written for the single-cluster layout keep working.
package http

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/launchticket"
	"github.com/fiztoz/kafka-phoenix-ext/internal/mcp"
	"github.com/fiztoz/kafka-phoenix-ext/internal/ops"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

//go:embed views/styles.html views/dashboard.html views/topic.html views/wallboard.html views/broker.html views/overview.html views/clusternav.html views/icon.svg
var assets embed.FS

// ClusterSource is what the HTTP layer reads from the poller manager.
type ClusterSource interface {
	// Clusters returns the configured cluster ids in declaration order.
	Clusters() []string
	// Health returns fixed-size health state; false when the cluster is unknown.
	Health(cluster string) (poller.HealthSnapshot, bool)
	// TopicHealth returns one topic's compact threshold state.
	TopicHealth(cluster, topic string) (poller.TopicHealth, bool)
	// Snapshot returns one cluster's last observation; false when unknown.
	Snapshot(cluster string) (poller.Snapshot, bool)
	// StaleThreshold is how old a sample must be before the UI flags it stale.
	StaleThreshold() time.Duration
}

// thresholdRefresher is optionally implemented by ClusterSource (the poller
// manager does) so threshold mutations become visible without waiting for
// the next poll.
type thresholdRefresher interface {
	RefreshThresholds(ctx context.Context, cluster string)
}

func (s *Server) refreshThresholds(r *http.Request, cluster string) {
	if rf, ok := s.deps.Clusters.(thresholdRefresher); ok {
		rf.RefreshThresholds(r.Context(), cluster)
	}
}

// Deps wires the server.
type Deps struct {
	Launch            *launchticket.Receiver
	BasePath          string // e.g. "/kafka"; "/" for local dev
	UIToken           string // empty = protected UI routes unavailable by default
	UnsafeAllowNoAuth bool   // explicit loopback-development opt-in; aggregate health is always open
	// Identity verifies X-Phoenix-Identity from the Phoenix extension
	// gateway; nil means the header is refused (PHOENIX_IDENTITY_SECRET
	// unset). See callerAuth.
	Identity *identity.Verifier
	Version  string // reported as MCP serverInfo.version
	// ExtensionID is this extension's id in Phoenix's catalog; the usage
	// guide builds the gateway URL from it.
	ExtensionID string
	Clusters    ClusterSource
	Store       store.Store
	Log         *slog.Logger
	// LegacyCluster serves the unprefixed routes. Empty means the first
	// configured cluster.
	LegacyCluster string
}

// Server is the kafka-phoenix-ext HTTP server.
type Server struct {
	deps         Deps
	tmpl         *template.Template
	icon         []byte
	ops          *ops.Service
	mcp          *mcp.Server
	uiSessionKey [uiSessionKeyBytes]byte
}

// Requests only carry a UI token or a small threshold form/JSON object. Keep
// the cap generous for those inputs while bounding work before authentication.
const maxRequestBodyBytes int64 = 1 << 20

// New parses templates and builds the server.
func New(deps Deps) (*Server, error) {
	funcs := template.FuncMap{
		"bytes":  HumanBytes,
		"pct":    pct,
		"ts":     ts,
		"age":    age,
		"growth": Growth,
		"join":   joinInts,
		"rf":     replicationFactor,
		"num":    func(p *int64) string { return formatNum(p) },
		"numv":   func(p *int64) int64 { return numValue(p) },
		"pskew":  partSkew,
		"stale":  func(f bool) string { return map[bool]string{true: "stale", false: ""}[f] },
		"path":   JoinPath,
	}
	tmpl, err := template.New("").Funcs(funcs).ParseFS(assets,
		"views/styles.html", "views/clusternav.html", "views/dashboard.html",
		"views/topic.html", "views/wallboard.html", "views/broker.html",
		"views/overview.html")
	if err != nil {
		return nil, fmt.Errorf("http: parse templates: %w", err)
	}
	icon, err := assets.ReadFile("views/icon.svg")
	if err != nil {
		return nil, fmt.Errorf("http: read icon: %w", err)
	}
	if deps.LegacyCluster == "" {
		if ids := deps.Clusters.Clusters(); len(ids) > 0 {
			deps.LegacyCluster = ids[0]
		}
	}
	svc := &ops.Service{Source: deps.Clusters, Store: deps.Store}
	version := deps.Version
	if version == "" {
		version = "dev"
	}
	s := &Server{deps: deps, tmpl: tmpl, icon: icon, ops: svc,
		mcp: mcp.New(svc, deps.Log, "kafka-phoenix-ext", version)}
	if deps.UIToken != "" {
		if _, err := rand.Read(s.uiSessionKey[:]); err != nil {
			return nil, fmt.Errorf("http: generate UI session key: %w", err)
		}
	}
	return s, nil
}

// clusterHandler is a handler bound to one configured cluster id.
type clusterHandler func(w http.ResponseWriter, r *http.Request, cluster string)

// scoped binds a cluster id to a handler. Legacy routes bind the legacy
// cluster; /c/{id}/ routes bind the id from the route table.
func scoped(cluster string, h clusterHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { h(w, r, cluster) }
}

// Handler returns the mux with routes registered under BASE_PATH and, when
// BASE_PATH != "/", also at the root (local `go run` convenience and so
// probes work with or without the Ingress prefix).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.register(mux, s.deps.BasePath)
	if launch := s.deps.Launch; launch != nil {
		session := s.deps.BasePath + "/session"
		mux.HandleFunc("POST "+session, s.securityHeaders(launch.Exchange))
		mux.HandleFunc("GET "+session, s.securityHeaders(launch.Exchange))
	}
	if s.deps.BasePath != "/" {
		s.register(mux, "/")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.deps.Launch != nil && r.URL.Query().Has("ui_token") {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			http.Error(w, "Open this dashboard again from Phoenix.", http.StatusBadRequest)
			return
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) register(mux *http.ServeMux, prefix string) {
	p := strings.TrimRight(prefix, "/")

	// Open routes that are not cluster-specific.
	mux.HandleFunc("GET "+p+"/icon.svg", s.securityHeaders(s.handleIcon))
	mux.HandleFunc("GET "+p+"/health/live", s.securityHeaders(s.handleLive))
	mux.HandleFunc("GET "+p+"/health/clusters", s.securityHeaders(s.handleHealthClusters))

	// Landing: the single cluster's dashboard, or the overview when several
	// clusters are polled.
	mux.HandleFunc("GET "+p+"/", s.securityHeaders(s.uiAuth(s.handleLanding)))
	if s.deps.Launch != nil && prefix == s.deps.BasePath {
		mux.HandleFunc("GET "+p+"/{$}", s.securityHeaders(s.dashboardAuth(s.handleLanding)))
	}

	// Programmatic API and MCP: per-caller scopes (see callerAuth). These
	// are registered under BASE_PATH and, like every route, at the root.
	read := func(h http.HandlerFunc) http.HandlerFunc {
		return s.securityHeaders(s.callerAuth(identity.ScopeRead, h))
	}
	write := func(h http.HandlerFunc) http.HandlerFunc {
		return s.securityHeaders(s.callerAuth(identity.ScopeWrite, h))
	}
	mux.HandleFunc("GET "+p+"/api/v1/whoami", read(s.handleV1WhoAmI))
	mux.HandleFunc("GET "+p+"/api/v1/clusters", read(s.handleV1Clusters))
	mux.HandleFunc("GET "+p+"/api/v1/c/{cluster}", read(s.handleV1Cluster))
	mux.HandleFunc("GET "+p+"/api/v1/c/{cluster}/topics", read(s.handleV1Topics))
	mux.HandleFunc("GET "+p+"/api/v1/c/{cluster}/topics/{topic}", read(s.handleV1Topic))
	mux.HandleFunc("GET "+p+"/api/v1/c/{cluster}/brokers", read(s.handleV1Brokers))
	// The threshold write carries one small JSON object; bound the body
	// before callerAuth or decoding, like the legacy /api/thresholds routes.
	mux.HandleFunc("POST "+p+"/api/v1/c/{cluster}/thresholds",
		s.securityHeaders(limitThresholdBody(s.callerAuth(identity.ScopeWrite, s.handleV1SetThreshold))))
	mux.HandleFunc("DELETE "+p+"/api/v1/c/{cluster}/thresholds/{topic}", write(s.handleV1DeleteThreshold))
	// MCP checks per-tool scopes itself; callerAuth only requires a caller.
	// GET/DELETE reach the handler so the SDK can answer the transport's 405.
	mcpHandler := s.securityHeaders(s.callerAuth("", s.mcp.ServeHTTP))
	for _, m := range []string{"POST", "GET", "DELETE"} {
		mux.HandleFunc(m+" "+p+"/mcp", mcpHandler)
	}

	for _, id := range s.deps.Clusters.Clusters() {
		cp := p + "/c/" + id
		// UI-token-guarded routes (fail closed when UI_TOKEN is empty).
		mux.HandleFunc("GET "+cp, s.securityHeaders(s.dashboardAuth(scoped(id, s.handleDashboard))))
		mux.HandleFunc("GET "+cp+"/", s.securityHeaders(s.uiAuth(scoped(id, s.handleDashboard))))
		if s.deps.Launch != nil && prefix == s.deps.BasePath {
			mux.HandleFunc("GET "+cp+"/{$}", s.securityHeaders(s.dashboardAuth(scoped(id, s.handleDashboard))))
		}
		mux.HandleFunc("GET "+cp+"/wallboard", s.securityHeaders(s.dashboardAuth(scoped(id, s.handleWallboard))))
		mux.HandleFunc("GET "+cp+"/topic/{name}", s.securityHeaders(s.dashboardAuth(scoped(id, s.handleTopicPage))))
		mux.HandleFunc("GET "+cp+"/broker/{broker}", s.securityHeaders(s.dashboardAuth(scoped(id, s.handleBrokerPage))))
		mux.HandleFunc("POST "+cp+"/thresholds", s.securityHeaders(limitThresholdBody(s.uiAuth(scoped(id, s.handleThresholdForm)))))
		mux.HandleFunc("POST "+cp+"/thresholds/delete", s.securityHeaders(limitThresholdBody(s.uiAuth(scoped(id, s.handleThresholdDeleteForm)))))
		mux.HandleFunc("GET "+cp+"/api/topics", s.securityHeaders(s.uiAuth(scoped(id, s.handleAPITopics))))
		mux.HandleFunc("GET "+cp+"/api/topics/{topic}", s.securityHeaders(s.uiAuth(scoped(id, s.handleAPITopic))))
		mux.HandleFunc("GET "+cp+"/api/brokers", s.securityHeaders(s.uiAuth(scoped(id, s.handleAPIBrokers))))
		mux.HandleFunc("POST "+cp+"/api/thresholds", s.securityHeaders(limitThresholdBody(s.uiAuth(scoped(id, s.handleAPISetThreshold)))))
		mux.HandleFunc("DELETE "+cp+"/api/thresholds/{topic}", s.securityHeaders(s.uiAuth(scoped(id, s.handleAPIDeleteThreshold))))

		// Per-cluster Phoenix monitors. Aggregate monitors stay open and
		// expose only coarse status. Per-topic status reveals topic membership,
		// so it follows the UI authentication policy.
		hp := p + "/health/c/" + id
		mux.HandleFunc("GET "+hp+"/ready", s.securityHeaders(scoped(id, s.handleReady)))
		mux.HandleFunc("GET "+hp+"/thresholds", s.securityHeaders(scoped(id, s.handleThresholdsAll)))
		mux.HandleFunc("GET "+hp+"/thresholds/{topic}", s.securityHeaders(s.uiAuth(scoped(id, s.handleThresholdsTopic))))
		mux.HandleFunc("GET "+hp+"/replicas", s.securityHeaders(scoped(id, s.handleHealthReplicas)))
		mux.HandleFunc("GET "+hp+"/growth", s.securityHeaders(scoped(id, s.handleHealthGrowth)))
		mux.HandleFunc("GET "+hp+"/brokers", s.securityHeaders(scoped(id, s.handleHealthBrokers)))
	}

	// Legacy unprefixed routes, bound to the legacy cluster. These exist so a
	// single-cluster install upgrades without touching its Phoenix monitors.
	if legacy := s.deps.LegacyCluster; legacy != "" {
		mux.HandleFunc("GET "+p+"/wallboard", s.securityHeaders(s.dashboardAuth(scoped(legacy, s.handleWallboard))))
		mux.HandleFunc("GET "+p+"/topic/{name}", s.securityHeaders(s.dashboardAuth(scoped(legacy, s.handleTopicPage))))
		mux.HandleFunc("GET "+p+"/broker/{broker}", s.securityHeaders(s.dashboardAuth(scoped(legacy, s.handleBrokerPage))))
		mux.HandleFunc("POST "+p+"/thresholds", s.securityHeaders(limitThresholdBody(s.uiAuth(scoped(legacy, s.handleThresholdForm)))))
		mux.HandleFunc("POST "+p+"/thresholds/delete", s.securityHeaders(limitThresholdBody(s.uiAuth(scoped(legacy, s.handleThresholdDeleteForm)))))
		mux.HandleFunc("GET "+p+"/api/topics", s.securityHeaders(s.uiAuth(scoped(legacy, s.handleAPITopics))))
		mux.HandleFunc("GET "+p+"/api/topics/{topic}", s.securityHeaders(s.uiAuth(scoped(legacy, s.handleAPITopic))))
		mux.HandleFunc("GET "+p+"/api/brokers", s.securityHeaders(s.uiAuth(scoped(legacy, s.handleAPIBrokers))))
		mux.HandleFunc("POST "+p+"/api/thresholds", s.securityHeaders(limitThresholdBody(s.uiAuth(scoped(legacy, s.handleAPISetThreshold)))))
		mux.HandleFunc("DELETE "+p+"/api/thresholds/{topic}", s.securityHeaders(s.uiAuth(scoped(legacy, s.handleAPIDeleteThreshold))))

		mux.HandleFunc("GET "+p+"/health/ready", s.securityHeaders(scoped(legacy, s.handleReady)))
		mux.HandleFunc("GET "+p+"/health/thresholds", s.securityHeaders(scoped(legacy, s.handleThresholdsAll)))
		mux.HandleFunc("GET "+p+"/health/thresholds/{topic}", s.securityHeaders(s.uiAuth(scoped(legacy, s.handleThresholdsTopic))))
		mux.HandleFunc("GET "+p+"/health/replicas", s.securityHeaders(scoped(legacy, s.handleHealthReplicas)))
		mux.HandleFunc("GET "+p+"/health/growth", s.securityHeaders(scoped(legacy, s.handleHealthGrowth)))
		mux.HandleFunc("GET "+p+"/health/brokers", s.securityHeaders(scoped(legacy, s.handleHealthBrokers)))
	}
}

// dashboardAuth is used exclusively for read-only HTML views. Existing API,
// MCP, mutation and detailed monitor handlers retain their own authentication.
func (s *Server) dashboardAuth(next http.HandlerFunc) http.HandlerFunc {
	legacy := s.uiAuth(next)
	return func(w http.ResponseWriter, r *http.Request) {
		if launch := s.deps.Launch; launch != nil {
			if launch.HasSession(r) {
				next(w, r)
				return
			}
			// Browser sessions from earlier versions and independently
			// authorized requests retain the existing UI access policy.
			if _, err := r.Cookie(uiCookieName); err != nil && bearerToken(r) == "" {
				http.Error(w, "Open this dashboard again from Phoenix.", http.StatusUnauthorized)
				return
			}
		}
		legacy(w, r)
	}
}

// securityHeaders sets the locked header set on every response.
// frame-ancestors 'self' lets a same-host Phoenix admin iframe work and
// blocks random sites. Never '*' in v1.
func (s *Server) securityHeaders(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "frame-ancestors 'self'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		h.Set("Strict-Transport-Security", "max-age=31536000")
		next(w, r)
	}
}

const maxThresholdRequestBodyBytes int64 = 4 << 10

// limitThresholdBody bounds threshold mutation bodies before authentication
// or endpoint parsing can consume attacker-controlled input.
func limitThresholdBody(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxThresholdRequestBodyBytes {
			writeRequestTooLarge(w, r)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxThresholdRequestBodyBytes)
		next(w, r)
	}
}

func requestBodyTooLarge(err error) bool {
	var maxBytesErr *http.MaxBytesError
	return errors.As(err, &maxBytesErr)
}

func writeRequestTooLarge(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.URL.Path, "/api/") ||
		strings.Contains(r.Header.Get("Accept"), "application/json") {
		writeJSONErr(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
}

// uiAuth guards dashboard, legacy API, form, and per-topic health routes.
// A missing UI_TOKEN fails closed unless loopback development mode is enabled.
// Aggregate health stays open so Phoenix monitors can read coarse status.
//
// Credential hand-off: a valid Authorization: Bearer or legacy ui_token
// parameter is exchanged for a session
// cookie, because the extension's own links and form posts cannot carry the
// token forward. The iframe embedding Phoenix is same-host, so the cookie is
// first-party; SameSite=Lax keeps cross-site top-level POSTs from replaying
// it.
func (s *Server) uiAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		want := s.deps.UIToken
		if want == "" {
			if s.deps.UnsafeAllowNoAuth {
				next(w, r)
				return
			}
			if strings.Contains(r.URL.Path, "/api/") ||
				strings.Contains(r.Header.Get("Accept"), "application/json") {
				writeJSONErr(w, http.StatusServiceUnavailable, "UI authentication is not configured")
				return
			}
			http.Error(w, "UI authentication is not configured", http.StatusServiceUnavailable)
			return
		}
		// Session cookie from an earlier hand-off. It is independently signed
		// instead of containing the reusable UI token.
		if c, err := r.Cookie(uiCookieName); err == nil &&
			validUISessionToken(s.uiSessionKey[:], c.Value, time.Now()) {
			next(w, r)
			return
		}
		got := bearerToken(r)
		if got == "" {
			got = r.URL.Query().Get("ui_token")
		}
		if got == "" || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
			if strings.Contains(r.URL.Path, "/api/") ||
				strings.Contains(r.Header.Get("Accept"), "application/json") {
				writeJSONErr(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Valid credential: swap it for an expiring session so follow-up
		// navigations inside the extension stay authenticated without the
		// reusable token reappearing in URLs or cookies.
		expires := time.Now().Add(uiSessionLifetime)
		sessionToken, err := newUISessionToken(s.uiSessionKey[:], expires)
		if err != nil {
			if s.deps.Log != nil {
				s.deps.Log.Error("generate UI session failed", "err", err)
			}
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}
		http.SetCookie(w, &http.Cookie{
			Name:     uiCookieName,
			Value:    sessionToken,
			Path:     uiCookiePath(s.deps.BasePath),
			HttpOnly: true,
			Secure:   true,
			SameSite: http.SameSiteLaxMode,
			Expires:  expires,
			MaxAge:   int(uiSessionLifetime / time.Second),
		})
		next(w, r)
	}
}

// uiCookieName is the session cookie set after a successful UI_TOKEN hand-off.
const (
	uiCookieName        = "kafka_ui_session"
	uiSessionVersion    = "v1"
	uiSessionLifetime   = 12 * time.Hour
	uiSessionKeyBytes   = 32
	uiSessionNonceBytes = 16
)

var uiSessionEncoding = base64.RawURLEncoding.Strict()

// newUISessionToken creates a random, signed session that carries only its
// version, expiry and nonce. The reusable UI token is never copied into it.
func newUISessionToken(key []byte, expires time.Time) (string, error) {
	nonce := make([]byte, uiSessionNonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("generate nonce: %w", err)
	}
	payload := strings.Join([]string{
		uiSessionVersion,
		strconv.FormatInt(expires.Unix(), 10),
		uiSessionEncoding.EncodeToString(nonce),
	}, ".")
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(payload))
	return payload + "." + uiSessionEncoding.EncodeToString(mac.Sum(nil)), nil
}

// validUISessionToken accepts only canonical, unexpired sessions signed by
// this server process. Restarting or rotating the UI token invalidates them.
func validUISessionToken(key []byte, token string, now time.Time) bool {
	parts := strings.Split(token, ".")
	if len(parts) != 4 || parts[0] != uiSessionVersion {
		return false
	}
	expires, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || expires <= now.Unix() {
		return false
	}
	nonce, err := uiSessionEncoding.DecodeString(parts[2])
	if err != nil || len(nonce) != uiSessionNonceBytes {
		return false
	}
	signature, err := uiSessionEncoding.DecodeString(parts[3])
	if err != nil || len(signature) != sha256.Size {
		return false
	}
	payload := strings.Join(parts[:3], ".")
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(payload))
	return hmac.Equal(signature, mac.Sum(nil))
}

// uiCookiePath scopes the session cookie to the extension's Ingress prefix so
// it is never sent to Phoenix or sibling extensions on the same host.
func uiCookiePath(basePath string) string {
	p := strings.TrimRight(basePath, "/")
	if p == "" {
		return "/"
	}
	return p
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}

// --- health ---

// Public health bodies are a deliberately small, stable vocabulary. Detailed
// errors and topology remain available through the UI and JSON APIs.
const (
	healthOK         = "ok"
	healthPollFailed = "poll_failed"
	healthAlerting   = "alerting"
)

func (s *Server) handleLive(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte(healthOK))
}

// handleHealthClusters is the aggregate readiness monitor: 503 while any
// configured cluster has no successful poll. Per-cluster detail (thresholds,
// replicas, growth, broker skew) lives at /health/c/{cluster}/* so one noisy
// cluster cannot be confused with another.
func (s *Server) handleHealthClusters(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, id := range s.deps.Clusters.Clusters() {
		health, ok := s.deps.Clusters.Health(id)
		if !ok || !health.PollOK {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(healthPollFailed))
			return
		}
	}
	_, _ = w.Write([]byte(healthOK))
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request, cluster string) {
	health, ok := s.deps.Clusters.Health(cluster)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		http.Error(w, "unknown cluster", http.StatusNotFound)
		return
	}
	if health.PollOK {
		_, _ = w.Write([]byte(healthOK))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte(healthPollFailed))
}

// handleHealthReplicas is 503 while any topic stays under-replicated or
// offline across confirmSamples polls. Metadata alone feeds this, so it
// needs no extra ACLs beyond what the poller already uses.
func (s *Server) handleHealthReplicas(w http.ResponseWriter, r *http.Request, cluster string) {
	health, ok := s.deps.Clusters.Health(cluster)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		http.Error(w, "unknown cluster", http.StatusNotFound)
		return
	}
	if health.ReplicaConfirmed {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(healthAlerting))
		return
	}
	if health.ReplicaUnavailable {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(healthPollFailed))
		return
	}
	_, _ = w.Write([]byte(healthOK))
}

// handleHealthGrowth is 503 while any topic's rolling growth rate stays at
// or above its operator-set growth limit across confirmSamples polls.
func (s *Server) handleHealthGrowth(w http.ResponseWriter, r *http.Request, cluster string) {
	health, ok := s.deps.Clusters.Health(cluster)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		http.Error(w, "unknown cluster", http.StatusNotFound)
		return
	}
	if health.GrowthConfirmed {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(healthAlerting))
		return
	}
	_, _ = w.Write([]byte(healthOK))
}

// handleHealthBrokers is 503 while the hottest broker stays over the skew
// policy (share of cluster bytes or absolute cap) across confirmSamples
// polls.
func (s *Server) handleHealthBrokers(w http.ResponseWriter, r *http.Request, cluster string) {
	health, ok := s.deps.Clusters.Health(cluster)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		http.Error(w, "unknown cluster", http.StatusNotFound)
		return
	}
	if health.SkewConfirmed {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(healthAlerting))
		return
	}
	_, _ = w.Write([]byte(healthOK))
}

func (s *Server) handleThresholdsAll(w http.ResponseWriter, r *http.Request, cluster string) {
	health, ok := s.deps.Clusters.Health(cluster)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		http.Error(w, "unknown cluster", http.StatusNotFound)
		return
	}
	if health.ThresholdConfirmed {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(healthAlerting))
		return
	}
	_, _ = w.Write([]byte(healthOK))
}

func (s *Server) handleThresholdsTopic(w http.ResponseWriter, r *http.Request, cluster string) {
	name := r.PathValue("topic")
	if _, ok := s.deps.Clusters.Health(cluster); !ok {
		http.Error(w, "unknown cluster", http.StatusNotFound)
		return
	}
	health, ok := s.deps.Clusters.TopicHealth(cluster, name)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		http.Error(w, "unknown topic", http.StatusNotFound)
		return
	}
	if !health.ThresholdSet {
		_, _ = w.Write([]byte(healthOK)) // no threshold set for this topic
		return
	}
	if health.ConfirmedOver {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(healthAlerting))
		return
	}
	_, _ = w.Write([]byte(healthOK))
}

// --- icon ---

func (s *Server) handleIcon(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "image/svg+xml")
	_, _ = w.Write(s.icon)
}

// --- JSON API ---

// Legacy wire types alias the shared ops types so /api/*, /api/v1/* and the
// MCP tools serve byte-identical JSON from one code path.
type (
	apiTopic           = ops.Topic
	apiPartition       = ops.Partition
	apiBroker          = ops.Broker
	apiBrokerShare     = ops.BrokerShare
	apiResponse        = ops.ClusterReport
	apiBrokersResponse = ops.BrokersReport
)

func (s *Server) handleAPITopics(w http.ResponseWriter, r *http.Request, cluster string) {
	rep, err := s.ops.Cluster(cluster)
	if err != nil {
		writeJSONErr(w, http.StatusNotFound, "unknown cluster")
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleAPITopic(w http.ResponseWriter, r *http.Request, cluster string) {
	detail, err := s.ops.Topic(cluster, r.PathValue("topic"))
	switch {
	case errors.Is(err, ops.ErrUnknownCluster):
		writeJSONErr(w, http.StatusNotFound, "unknown cluster")
	case errors.Is(err, ops.ErrUnknownTopic):
		writeJSONErr(w, http.StatusNotFound, "unknown topic")
	case err != nil:
		writeJSONErr(w, http.StatusInternalServerError, "internal error")
	default:
		writeJSON(w, http.StatusOK, detail)
	}
}

// handleAPIBrokers serves the per-broker storage view for automation (#12).
func (s *Server) handleAPIBrokers(w http.ResponseWriter, r *http.Request, cluster string) {
	rep, err := s.ops.Brokers(cluster)
	if err != nil {
		writeJSONErr(w, http.StatusNotFound, "unknown cluster")
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

type thresholdRequest = ops.ThresholdRequest

func (s *Server) handleAPISetThreshold(w http.ResponseWriter, r *http.Request, cluster string) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeJSONErr(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	var body thresholdRequest
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&body); err != nil {
		if requestBodyTooLarge(err) {
			writeRequestTooLarge(w, r)
			return
		}
		writeJSONErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if requestBodyTooLarge(err) {
			writeRequestTooLarge(w, r)
			return
		}
		writeJSONErr(w, http.StatusBadRequest, "body must contain one JSON object")
		return
	}
	if err := s.ops.SetThreshold(r.Context(), cluster, body); err != nil {
		switch {
		case errors.Is(err, ops.ErrUnknownTopic):
			writeJSONErr(w, http.StatusNotFound, err.Error())
		case errors.Is(err, ops.ErrStore):
			// HEAD parity: the client gets the fixed string, the operator
			// gets the driver detail in the log.
			s.deps.Log.Error("set threshold failed", "cluster", cluster, "err", err)
			writeJSONErr(w, http.StatusBadRequest, "store error")
		default:
			writeJSONErr(w, http.StatusBadRequest, strings.TrimPrefix(err.Error(), ops.ErrValidation.Error()+": "))
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cluster":               cluster,
		"topic":                 body.Topic,
		"threshold_bytes":       body.ThresholdBytes,
		"warn_bytes":            body.WarnBytes,
		"growth_bytes_per_hour": body.GrowthPerHour,
	})
}

func (s *Server) handleAPIDeleteThreshold(w http.ResponseWriter, r *http.Request, cluster string) {
	topic := r.PathValue("topic")
	if err := s.ops.DeleteThreshold(r.Context(), cluster, topic); err != nil {
		if errors.Is(err, ops.ErrUnknownCluster) {
			writeJSONErr(w, http.StatusNotFound, "unknown cluster")
			return
		}
		s.deps.Log.Error("delete threshold failed", "cluster", cluster, "err", err)
		writeJSONErr(w, http.StatusInternalServerError, "store error")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// setThreshold backs the dashboard form. It delegates to ops so the form,
// the JSON APIs and MCP share one validation/write path, while keeping the
// form's legacy error strings.
func (s *Server) setThreshold(r *http.Request, cluster string, q thresholdRequest) error {
	err := s.ops.SetThreshold(r.Context(), cluster, q)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ops.ErrStore):
		s.deps.Log.Error("set threshold failed", "cluster", cluster, "err", err)
		return errors.New("store error")
	case errors.Is(err, ops.ErrValidation):
		return errors.New(strings.TrimPrefix(err.Error(), ops.ErrValidation.Error()+": "))
	default:
		return err
	}
}

func validateTopic(name string) error {
	if len(name) < 1 || len(name) > 249 {
		return fmt.Errorf("topic name must be 1-249 characters")
	}
	if strings.ContainsAny(name, " \t\n/") {
		return fmt.Errorf("topic name must not contain whitespace or '/'")
	}
	return nil
}

// joinInts renders a replica/ISR list as "1,2,3" for templates.
func joinInts(a []int32) string {
	parts := make([]string, 0, len(a))
	for _, v := range a {
		parts = append(parts, fmt.Sprintf("%d", v))
	}
	return strings.Join(parts, ",")
}

// replicationFactor renders average RF with one decimal for templates.
func replicationFactor(replicas, partitions int) string {
	if partitions <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f", float64(replicas)/float64(partitions))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
