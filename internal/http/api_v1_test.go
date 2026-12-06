package http

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/kafka"
	"github.com/fiztoz/kafka-phoenix-ext/internal/ops"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

// These tests cover the versioned /api/v1 surface and the callerAuth matrix
// that guards it (see internal/http/api_v1.go). They reuse the multicluster
// fakes (multiSource, multiStore, clusterSnapshot) and the `do` request
// helper from the legacy tests; nothing here redefines them.

var (
	// v1Secret is a throwaway shared secret for minting test identities:
	// identity.MinSecretLen repeated bytes, obviously a fixture and not a
	// credential.
	v1Secret = strings.Repeat("k", identity.MinSecretLen)
	// v1OtherSecret mints tokens the verifier under test must reject.
	v1OtherSecret = strings.Repeat("z", identity.MinSecretLen)
	// v1UIToken is the UI_TOKEN this instance is configured with.
	v1UIToken = strings.Repeat("u", 16)
)

// v1Audience is the PHOENIX_EXTENSION_ID these tests verify against.
const v1Audience = "kafka-phoenix-ext"

// --- fixtures ---

// v1ReadPrincipal is a Phoenix API key with read scope only.
func v1ReadPrincipal() identity.Principal {
	return identity.Principal{Subject: "42", Name: "alice", Kind: "api_key", Scopes: []string{identity.ScopeRead}}
}

// v1WritePrincipal is a Phoenix session holding both scopes.
func v1WritePrincipal() identity.Principal {
	return identity.Principal{Subject: "7", Name: "ops", Kind: "session",
		Scopes: []string{identity.ScopeRead, identity.ScopeWrite}}
}

// mintIdentity signs a short-lived token for p the way the Phoenix gateway
// would.
func mintIdentity(t *testing.T, p identity.Principal) string {
	t.Helper()
	return identity.Sign(v1Secret, v1Audience, p, time.Now(), time.Minute)
}

// identityHeader builds the header set carrying a freshly minted identity.
func identityHeader(t *testing.T, p identity.Principal) map[string]string {
	t.Helper()
	return map[string]string{identity.Header: mintIdentity(t, p)}
}

func bearerHeader(token string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + token}
}

// v1Snapshot builds the observation that the list/sort/filter tests describe.
// Sizes and flags are chosen so every sort key and filter has a distinct
// winner:
//
//	orders      8192 B, growth 512, over-confirmed, under-replicated, skew 2.5, 24h to limit
//	orders-dlq  1024 B, growth 0,   stale
//	payments    4096 B, growth 64,  growth-confirmed, skew 4.5, no forecast
func v1Snapshot(cluster string) poller.Snapshot {
	limit := int64(16384)
	warn := int64(8192)
	growthLimit := int64(32)
	hours := int64(24)
	return poller.Snapshot{
		Cluster:      cluster,
		ClusterID:    "kafka-" + cluster,
		ControllerID: 2,
		PolledAt:     time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC),
		PollOK:       true,
		TotalBytes:   13312,
		Brokers: []kafka.BrokerUse{
			{ID: 0, Host: "broker-0", Bytes: 9216, Partitions: 2},
			{ID: 1, Host: "broker-1", Bytes: 4096, Partitions: 1},
		},
		Topics: []poller.TopicView{
			{
				Name: "orders", Partitions: 2, Replicas: 4,
				StorageBytes:   8192,
				LeaderBytes:    4096,
				GrowthPerHour:  512,
				ThresholdBytes: &limit,
				WarnBytes:      &warn,
				OverStreak:     3,
				ConfirmedOver:  true,
				UnderRep:       1,
				RepStreak:      2,
				PartitionSkew:  2.5,
				HoursToLimit:   &hours,
				Parts: []kafka.PartitionUse{
					{Partition: 0, Leader: 0, Replicas: []int32{0, 1}, ISR: []int32{0, 1}, SizeKnown: true, SizeBytes: 4096},
					{Partition: 1, Leader: 1, Replicas: []int32{0, 1}, ISR: []int32{1}, SizeKnown: true, SizeBytes: 4096, UnderRep: true},
				},
			},
			{
				Name: "orders-dlq", Partitions: 1, Replicas: 1,
				StorageBytes: 1024,
				LeaderBytes:  1024,
				Stale:        true,
				Parts: []kafka.PartitionUse{
					{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, SizeKnown: true, SizeBytes: 1024},
				},
			},
			{
				Name: "payments", Partitions: 2, Replicas: 2,
				StorageBytes:    4096,
				LeaderBytes:     2048,
				GrowthPerHour:   64,
				GrowthThreshold: &growthLimit,
				GrowthStreak:    2,
				GrowthConfirmed: true,
				PartitionSkew:   4.5,
				Parts: []kafka.PartitionUse{
					{Partition: 0, Leader: 0, Replicas: []int32{0, 1}, ISR: []int32{0, 1}, SizeKnown: true, SizeBytes: 2048},
					{Partition: 1, Leader: 1, Replicas: []int32{0, 1}, ISR: []int32{1}, SizeKnown: true, SizeBytes: 2048},
				},
			},
		},
	}
}

// v1Clusters returns the two-cluster fixture: "east" is the rich snapshot,
// "west" is the simple one from multicluster_test.go.
func v1Clusters() (map[string]poller.Snapshot, []string) {
	return map[string]poller.Snapshot{
		"east": v1Snapshot("east"),
		"west": clusterSnapshot("west", "west-orders", 2048, true, ""),
	}, []string{"east", "west"}
}

// v1Config describes one server's access mode. The three legal modes are
// "identity only" (secret), "UI token only" (uiToken) and "open" (neither);
// both set is the migration state the gateway runs in. The open mode is the
// loopback development opt-in and needs unsafeAllowNoAuth; without it a
// credentialless server fails closed with 503.
type v1Config struct {
	uiToken string
	secret  string      // "" = Deps.Identity stays nil (header refused)
	store   store.Store // nil = the multi-cluster fake
	// unsafeAllowNoAuth models UI_UNSAFE_ALLOW_NO_AUTH: tokenless open read.
	unsafeAllowNoAuth bool
}

func newV1With(t *testing.T, cfg v1Config, snaps map[string]poller.Snapshot, order []string) (*Server, *multiSource, *multiStore) {
	t.Helper()
	src := newMultiSource(order, snaps)
	st := newMultiStore()
	var dep store.Store = st
	if cfg.store != nil {
		dep = cfg.store
	}
	deps := Deps{
		BasePath:          "/kafka",
		UIToken:           cfg.uiToken,
		UnsafeAllowNoAuth: cfg.unsafeAllowNoAuth,
		Clusters:          src,
		Store:             dep,
		Log:               slog.New(slog.DiscardHandler),
	}
	if cfg.secret != "" {
		v, err := identity.NewVerifier(cfg.secret, v1Audience)
		if err != nil {
			t.Fatalf("new verifier: %v", err)
		}
		deps.Identity = v
	}
	srv, err := New(deps)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	return srv, src, st
}

// newV1 builds a server over the standard two-cluster fixture. A fixture with
// neither credential models the loopback development opt-in (mirroring
// newTestServerAt in server_test.go); fail-closed behaviour is asserted via
// newV1With with unsafeAllowNoAuth left false.
func newV1(t *testing.T, uiToken, secret string) (*Server, *multiSource, *multiStore) {
	t.Helper()
	snaps, order := v1Clusters()
	return newV1With(t, v1Config{uiToken: uiToken, secret: secret,
		unsafeAllowNoAuth: uiToken == "" && secret == ""}, snaps, order)
}

// --- helpers ---

// expectStatus asserts the status code and returns the body.
func expectStatus(t *testing.T, w *httptest.ResponseRecorder, want int, what string) string {
	t.Helper()
	if w.Code != want {
		t.Fatalf("%s = %d %q, want %d", what, w.Code, w.Body.String(), want)
	}
	return w.Body.String()
}

// doCookie issues a request carrying one session cookie (the `do` helper only
// takes headers).
func doCookie(t *testing.T, h http.Handler, method, path, name, value string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	req.AddCookie(&http.Cookie{Name: name, Value: value})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

// decodeV1 decodes a JSON response body into T, failing on malformed output.
func decodeV1[T any](t *testing.T, w *httptest.ResponseRecorder, what string) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %s: %v (body %q)", what, err, w.Body.String())
	}
	return out
}

type whoAmI struct {
	Subject string   `json:"subject"`
	Name    string   `json:"name"`
	Kind    string   `json:"kind"`
	Scopes  []string `json:"scopes"`
}

type thresholdEcho struct {
	Cluster        string `json:"cluster"`
	Topic          string `json:"topic"`
	ThresholdBytes int64  `json:"threshold_bytes"`
	WarnBytes      *int64 `json:"warn_bytes"`
	GrowthPerHour  *int64 `json:"growth_bytes_per_hour"`
}

type errorBody struct {
	Error string `json:"error"`
}

// errTestStore is injected into a scope that cannot persist anything.
var errTestStore = errors.New("disk full")

// failingScope is a store.Scoped whose writes always fail.
type failingScope struct{}

func (failingScope) Cluster() string                                      { return "east" }
func (failingScope) UpsertStates(context.Context, []store.StateRow) error { return nil }
func (failingScope) States(context.Context) ([]store.StateRow, error)     { return nil, nil }

func (failingScope) SetThreshold(context.Context, string, int64, *int64, *int64) error {
	return errTestStore
}

func (failingScope) DeleteThreshold(context.Context, string) error { return errTestStore }

func (failingScope) Thresholds(context.Context) (map[string]store.ThresholdRow, error) {
	return nil, errTestStore
}

// failingStore hands out failingScope.
type failingStore struct{}

func (failingStore) Scoped(string) store.Scoped    { return failingScope{} }
func (failingStore) Migrate(context.Context) error { return nil }
func (failingStore) Close() error                  { return nil }

// --- whoami ---

func TestV1WhoAmI(t *testing.T) {
	// Identity caller: the token's claims are the answer.
	srv, _, _ := newV1(t, "", v1Secret)
	w := do(t, srv.Handler(), http.MethodGet, "/kafka/api/v1/whoami",
		identityHeader(t, v1ReadPrincipal()), nil)
	expectStatus(t, w, http.StatusOK, "whoami identity")
	got := decodeV1[whoAmI](t, w, "whoami identity")
	if got.Subject != "42" || got.Name != "alice" || got.Kind != "api_key" {
		t.Fatalf("whoami identity = %+v", got)
	}
	if got.Scopes == nil || len(got.Scopes) != 1 || got.Scopes[0] != identity.ScopeRead {
		t.Fatalf("whoami identity scopes = %#v", got.Scopes)
	}

	// UI token caller: the admin credential carries read AND write.
	ui, _, _ := newV1(t, v1UIToken, "")
	w = do(t, ui.Handler(), http.MethodGet, "/kafka/api/v1/whoami", bearerHeader(v1UIToken), nil)
	expectStatus(t, w, http.StatusOK, "whoami ui token")
	got = decodeV1[whoAmI](t, w, "whoami ui token")
	if got.Subject != "ui-token" || got.Kind != "ui_token" {
		t.Fatalf("whoami ui token = %+v", got)
	}
	if len(got.Scopes) != 2 || got.Scopes[0] != identity.ScopeRead || got.Scopes[1] != identity.ScopeWrite {
		t.Fatalf("whoami ui token scopes = %#v, want read+write", got.Scopes)
	}

	// Loopback development opt-in: anonymous, read only, still a non-nil
	// scope list.
	open, _, _ := newV1(t, "", "")
	w = do(t, open.Handler(), http.MethodGet, "/kafka/api/v1/whoami", nil, nil)
	expectStatus(t, w, http.StatusOK, "whoami anonymous")
	got = decodeV1[whoAmI](t, w, "whoami anonymous")
	if got.Subject != "anonymous" || got.Kind != "anonymous" {
		t.Fatalf("whoami anonymous = %+v", got)
	}
	if got.Scopes == nil || len(got.Scopes) != 1 || got.Scopes[0] != identity.ScopeRead {
		t.Fatalf("whoami anonymous scopes = %#v, want non-nil [read]", got.Scopes)
	}
	if !strings.Contains(w.Body.String(), `"scopes":[`) {
		t.Fatalf("whoami body must always carry a scopes array: %s", w.Body.String())
	}
}

// --- auth matrix ---

// TestV1IdentityAuth: with only PHOENIX_IDENTITY_SECRET configured, a direct
// (un-proxied) caller must present a valid token — and a bad one is refused
// even though nothing else is configured.
func TestV1IdentityAuth(t *testing.T) {
	srv, _, _ := newV1(t, "", v1Secret)
	h := srv.Handler()

	// Valid read token.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/clusters",
		identityHeader(t, v1ReadPrincipal()), nil), http.StatusOK, "valid identity read")

	// A write token can read too.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/clusters",
		identityHeader(t, v1WritePrincipal()), nil), http.StatusOK, "write identity read")

	// No credential at all: an identity-only instance is closed.
	w := do(t, h, http.MethodGet, "/kafka/api/v1/clusters", nil, nil)
	expectStatus(t, w, http.StatusUnauthorized, "identity-only direct call")
	if got := w.Header().Get("WWW-Authenticate"); got != `Bearer realm="kafka-phoenix-ext"` {
		t.Fatalf("WWW-Authenticate = %q", got)
	}
	if body := decodeV1[errorBody](t, w, "unauthorized body"); body.Error != "unauthorized" {
		t.Fatalf("unauthorized body = %+v", body)
	}

	// Malformed, foreign, expired and over-long tokens are all 401, and the
	// verification detail never reaches the client.
	tokens := map[string]string{
		"garbage":        "not-a-token",
		"truncated":      "aaa.bbb.",
		"wrong audience": identity.Sign(v1Secret, "ecs-phoenix-ext", v1ReadPrincipal(), time.Now(), time.Minute),
		"expired":        identity.Sign(v1Secret, v1Audience, v1ReadPrincipal(), time.Now().Add(-10*time.Minute), time.Minute),
		"lifetime":       identity.Sign(v1Secret, v1Audience, v1ReadPrincipal(), time.Now(), time.Hour),
		"wrong secret":   identity.Sign(v1OtherSecret, v1Audience, v1ReadPrincipal(), time.Now(), time.Minute),
	}
	for name, tok := range tokens {
		w := do(t, h, http.MethodGet, "/kafka/api/v1/clusters", map[string]string{identity.Header: tok}, nil)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("%s token = %d %q, want 401", name, w.Code, w.Body.String())
		}
		if strings.Contains(strings.ToLower(w.Body.String()), "signature") {
			t.Fatalf("%s token leaked verification detail: %s", name, w.Body.String())
		}
	}
}

// TestV1IdentityNeverFallsBack: a present-but-invalid identity header is a
// 401 even when UI_TOKEN would otherwise have authorised the caller, and even
// when no verifier is configured at all.
func TestV1IdentityNeverFallsBack(t *testing.T) {
	// Both credentials configured (the gateway migration state).
	srv, _, _ := newV1(t, v1UIToken, v1Secret)
	h := srv.Handler()

	w := do(t, h, http.MethodGet, "/kafka/api/v1/clusters", map[string]string{
		identity.Header: "garbage-token",
		"Authorization": "Bearer " + v1UIToken,
	}, nil)
	expectStatus(t, w, http.StatusUnauthorized, "bad identity with valid UI token")

	// ... and the same for a token that is well formed but signed elsewhere.
	w = do(t, h, http.MethodGet, "/kafka/api/v1/clusters", map[string]string{
		identity.Header: identity.Sign(v1OtherSecret, v1Audience, v1ReadPrincipal(), time.Now(), time.Minute),
		"Authorization": "Bearer " + v1UIToken,
	}, nil)
	expectStatus(t, w, http.StatusUnauthorized, "foreign identity with valid UI token")

	// Header arrives but PHOENIX_IDENTITY_SECRET is unset: refuse, do not
	// silently downgrade to the UI token.
	uiOnly, _, _ := newV1(t, v1UIToken, "")
	w = do(t, uiOnly.Handler(), http.MethodGet, "/kafka/api/v1/clusters", map[string]string{
		identity.Header: mintIdentity(t, v1WritePrincipal()),
		"Authorization": "Bearer " + v1UIToken,
	}, nil)
	expectStatus(t, w, http.StatusUnauthorized, "identity header without verifier")

	// With no identity header the UI token still works on the same server.
	expectStatus(t, do(t, uiOnly.Handler(), http.MethodGet, "/kafka/api/v1/clusters",
		bearerHeader(v1UIToken), nil), http.StatusOK, "ui token after identity refusal")
}

// TestV1UITokenAuth covers the local admin credential: Bearer and the
// signed session cookie, and the explicit refusal of ?ui_token= on the
// versioned API.
func TestV1UITokenAuth(t *testing.T) {
	srv, _, _ := newV1(t, v1UIToken, "")
	h := srv.Handler()

	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		bearerHeader(v1UIToken), nil), http.StatusOK, "ui token bearer")

	session, err := newUISessionToken(srv.uiSessionKey[:], time.Now().Add(uiSessionLifetime))
	if err != nil {
		t.Fatalf("mint session: %v", err)
	}
	expectStatus(t, doCookie(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		uiCookieName, session), http.StatusOK, "ui session cookie")

	// The reusable token is not accepted from a cookie, and the session
	// credential is not accepted as the reusable bearer token: the two
	// credentials are scoped apart.
	expectStatus(t, doCookie(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		uiCookieName, v1UIToken), http.StatusUnauthorized, "raw token as cookie")
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		bearerHeader(session), nil), http.StatusUnauthorized, "session as bearer")

	// Wrong credential values are 401.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		bearerHeader("wrong"), nil), http.StatusUnauthorized, "ui token wrong bearer")
	expectStatus(t, doCookie(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		uiCookieName, "wrong"), http.StatusUnauthorized, "ui token wrong cookie")

	// No credential at all is 401 when UI_TOKEN is set.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/whoami", nil, nil),
		http.StatusUnauthorized, "ui token missing")

	// Query credentials are a dashboard hand-off affordance only; the
	// versioned API accepts headers, never URLs.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/whoami?ui_token="+v1UIToken, nil, nil),
		http.StatusUnauthorized, "ui token in query")
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/clusters?ui_token="+v1UIToken, nil, nil),
		http.StatusUnauthorized, "ui token in query on clusters")
}

// TestV1SessionCookieFromHandOff: the session cookie the dashboard hand-off
// actually issues authenticates the versioned API, keeping the documented
// "kafka_ui_session cookie" contract working alongside gateway identity.
func TestV1SessionCookieFromHandOff(t *testing.T) {
	srv, _, _ := newV1(t, v1UIToken, "")
	h := srv.Handler()

	w := do(t, h, http.MethodGet, "/kafka/?ui_token="+v1UIToken, nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("hand-off: %d", w.Code)
	}
	var cookie *http.Cookie
	for _, c := range w.Result().Cookies() {
		if c.Name == uiCookieName {
			cookie = c
		}
	}
	if cookie == nil {
		t.Fatal("hand-off set no session cookie")
	}
	expectStatus(t, doCookie(t, h, http.MethodGet, "/kafka/api/v1/whoami",
		uiCookieName, cookie.Value), http.StatusOK, "hand-off cookie on /api/v1")
}

// TestV1AnonymousOpenRead: with no credentials configured, the loopback
// development opt-in allows reads but /api/v1 writes still require auth.
func TestV1AnonymousOpenRead(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/clusters", nil, nil),
		http.StatusOK, "anonymous clusters")
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics", nil, nil),
		http.StatusOK, "anonymous topics")

	// Routes are registered at the root as well (local go run, probes).
	expectStatus(t, do(t, h, http.MethodGet, "/api/v1/whoami", nil, nil),
		http.StatusOK, "anonymous whoami at root")

	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", nil,
		strings.NewReader(`{"topic":"orders","threshold_bytes":1024}`))
	expectStatus(t, w, http.StatusForbidden, "anonymous write")
	if body := decodeV1[errorBody](t, w, "anonymous write"); body.Error != "missing scope: write" {
		t.Fatalf("anonymous write error = %q", body.Error)
	}
}

// TestV1FailsClosedWithoutCredentials: without any credential and without the
// development opt-in, /api/v1 and /mcp refuse to serve anonymous telemetry:
// 503 "authentication is not configured", while health stays open.
func TestV1FailsClosedWithoutCredentials(t *testing.T) {
	snaps, order := v1Clusters()
	srv, _, st := newV1With(t, v1Config{}, snaps, order)
	h := srv.Handler()

	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/clusters", nil, nil),
		http.StatusServiceUnavailable, "clusters without credentials")
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics", nil, nil),
		http.StatusServiceUnavailable, "topics without credentials")
	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", nil,
		strings.NewReader(`{"topic":"orders","threshold_bytes":1024}`))
	expectStatus(t, w, http.StatusServiceUnavailable, "write without credentials")
	if len(st.clusterRows("east")) != 0 {
		t.Fatal("fail-closed write still reached the store")
	}

	// MCP is behind the same caller policy.
	expectStatus(t, do(t, h, http.MethodPost, "/kafka/mcp", nil,
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)),
		http.StatusServiceUnavailable, "mcp without credentials")

	// Health is open in every mode.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/health/live", nil, nil),
		http.StatusOK, "health without credentials")
}

// TestV1WriteScopeGate: writes need the write scope, granted by an identity
// token, a read-write identity token, or the UI token.
func TestV1WriteScopeGate(t *testing.T) {
	srv, _, st := newV1(t, "", v1Secret)
	h := srv.Handler()
	valid := `{"topic":"orders","threshold_bytes":16384}`

	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds",
		identityHeader(t, v1ReadPrincipal()), strings.NewReader(valid))
	expectStatus(t, w, http.StatusForbidden, "read-only identity write")
	if body := decodeV1[errorBody](t, w, "read-only write"); body.Error != "missing scope: write" {
		t.Fatalf("read-only write error = %q", body.Error)
	}
	if len(st.clusterRows("east")) != 0 {
		t.Fatal("forbidden write still reached the store")
	}

	expectStatus(t, do(t, h, http.MethodDelete, "/kafka/api/v1/c/east/thresholds/orders",
		identityHeader(t, v1ReadPrincipal()), nil), http.StatusForbidden, "read-only identity delete")

	// Read-write identity token: both verbs succeed.
	expectStatus(t, do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds",
		identityHeader(t, v1WritePrincipal()), strings.NewReader(valid)),
		http.StatusOK, "read-write identity write")
	expectStatus(t, do(t, h, http.MethodDelete, "/kafka/api/v1/c/east/thresholds/orders",
		identityHeader(t, v1WritePrincipal()), nil), http.StatusNoContent, "read-write identity delete")

	// UI token: the admin credential also writes.
	ui, _, uiStore := newV1(t, v1UIToken, "")
	w = do(t, ui.Handler(), http.MethodPost, "/kafka/api/v1/c/east/thresholds",
		bearerHeader(v1UIToken), strings.NewReader(valid))
	expectStatus(t, w, http.StatusOK, "ui token write")
	if got := uiStore.clusterRows("east")["orders"].ThresholdBytes; got != 16384 {
		t.Fatalf("ui token threshold = %d", got)
	}
}

// --- reads ---

func TestV1Clusters(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	w := do(t, srv.Handler(), http.MethodGet, "/kafka/api/v1/clusters", nil, nil)
	expectStatus(t, w, http.StatusOK, "clusters")
	rep := decodeV1[ops.ClustersReport](t, w, "clusters")
	if len(rep.Clusters) != 2 || rep.Clusters[0].Cluster != "east" || rep.Clusters[1].Cluster != "west" {
		t.Fatalf("clusters = %+v, want declaration order east,west", rep.Clusters)
	}
	if rep.StaleAfterSeconds != 1800 {
		t.Fatalf("stale_after_seconds = %d, want 1800", rep.StaleAfterSeconds)
	}
	east := rep.Clusters[0]
	if east.ClusterID != "kafka-east" || !east.PollOK || east.TotalBytes != 13312 || east.Topics != 3 {
		t.Fatalf("east summary = %+v", east)
	}
	if east.ConfirmedOver != 1 || east.GrowthConfirmed != 1 || east.ReplicaConfirmed != 0 {
		t.Fatalf("east roll-ups = %+v", east)
	}
	for _, want := range []string{`"clusters":[`, `"stale_after_seconds":1800`, `"topics":3`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatalf("clusters body missing %s: %s", want, w.Body.String())
		}
	}
}

func TestV1ClusterReport(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east", nil, nil)
	expectStatus(t, w, http.StatusOK, "cluster report")
	rep := decodeV1[ops.ClusterReport](t, w, "cluster report")
	if rep.Cluster != "east" || rep.ClusterID != "kafka-east" || !rep.PollOK {
		t.Fatalf("cluster report = %+v", rep)
	}
	if rep.TotalBytes != 13312 || len(rep.Topics) != 3 || len(rep.Brokers) != 2 {
		t.Fatalf("cluster report sizes = %+v", rep)
	}
	if rep.PolledAt.Location() != time.UTC {
		t.Fatalf("polled_at is not UTC: %v", rep.PolledAt)
	}
	if rep.StaleAfterSeconds != 1800 {
		t.Fatalf("stale_after_seconds = %d", rep.StaleAfterSeconds)
	}
	for _, want := range []string{`"cluster":"east"`, `"brokers":[`, `"topics":[`, `"under_replicated_partitions":1`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatalf("cluster report missing %s: %s", want, w.Body.String())
		}
	}

	w = do(t, h, http.MethodGet, "/kafka/api/v1/c/staging", nil, nil)
	expectStatus(t, w, http.StatusNotFound, "unknown cluster report")
	if body := decodeV1[errorBody](t, w, "unknown cluster"); body.Error != "unknown cluster" {
		t.Fatalf("unknown cluster error = %q", body.Error)
	}
}

func TestV1TopicListSorts(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	want := []struct {
		query string
		names []string
	}{
		{"", []string{"orders", "payments", "orders-dlq"}}, // default: storage_bytes desc
		{"?sort=size", []string{"orders", "payments", "orders-dlq"}},
		{"?sort=name", []string{"orders", "orders-dlq", "payments"}},
		{"?sort=growth", []string{"orders", "payments", "orders-dlq"}},
		{"?sort=skew", []string{"payments", "orders", "orders-dlq"}},           // 0/unknown last
		{"?sort=hours_to_limit", []string{"orders", "orders-dlq", "payments"}}, // nil last, name tiebreak
	}
	for _, tc := range want {
		w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics"+tc.query, nil, nil)
		expectStatus(t, w, http.StatusOK, "topics"+tc.query)
		list := decodeV1[ops.TopicList](t, w, "topics"+tc.query)
		if list.Cluster != "east" || list.Total != 3 || list.Truncated {
			t.Fatalf("topics%s meta = %+v", tc.query, list)
		}
		if len(list.Topics) != len(tc.names) {
			t.Fatalf("topics%s = %d topics", tc.query, len(list.Topics))
		}
		for i, name := range tc.names {
			if list.Topics[i].Name != name {
				t.Fatalf("topics%s order = %v, want %v", tc.query, topicNames(list.Topics), tc.names)
			}
		}
	}

	// The reported sort key is the effective one.
	list := decodeV1[ops.TopicList](t, do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics", nil, nil), "default sort")
	if list.Sort != ops.SortSize {
		t.Fatalf("default sort = %q, want %q", list.Sort, ops.SortSize)
	}
}

func topicNames(ts []ops.Topic) []string {
	out := make([]string, 0, len(ts))
	for _, t := range ts {
		out = append(out, t.Name)
	}
	return out
}

func TestV1TopicListFiltersAndLimit(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	cases := []struct {
		query string
		names []string
	}{
		{"?prefix=orders", []string{"orders", "orders-dlq"}},
		{"?confirmed_over=true", []string{"orders"}},
		{"?growth_confirmed=true", []string{"payments"}},
		{"?replica_issue=true", []string{"orders"}},
		{"?stale=true", []string{"orders-dlq"}},
		{"?prefix=orders&replica_issue=true", []string{"orders"}}, // filters AND
	}
	for _, tc := range cases {
		w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics"+tc.query, nil, nil)
		expectStatus(t, w, http.StatusOK, "topics"+tc.query)
		list := decodeV1[ops.TopicList](t, w, "topics"+tc.query)
		if list.Total != len(tc.names) {
			t.Fatalf("topics%s total = %d, want %d", tc.query, list.Total, len(tc.names))
		}
		got := topicNames(list.Topics)
		if len(got) != len(tc.names) {
			t.Fatalf("topics%s = %v, want %v", tc.query, got, tc.names)
		}
		for i, name := range tc.names {
			if got[i] != name {
				t.Fatalf("topics%s = %v, want %v", tc.query, got, tc.names)
			}
		}
	}

	// limit truncates but Total still counts every match.
	w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics?limit=2", nil, nil)
	expectStatus(t, w, http.StatusOK, "topics limit=2")
	list := decodeV1[ops.TopicList](t, w, "topics limit=2")
	if list.Total != 3 || !list.Truncated || len(list.Topics) != 2 {
		t.Fatalf("limit=2 list = total %d truncated %v len %d", list.Total, list.Truncated, len(list.Topics))
	}
	if !strings.Contains(w.Body.String(), `"truncated":true`) {
		t.Fatalf("limit=2 body missing truncated flag: %s", w.Body.String())
	}
	if list.Topics[0].Name != "orders" || list.Topics[1].Name != "payments" {
		t.Fatalf("limit=2 top = %v", topicNames(list.Topics))
	}

	// The maximum page size is accepted and reports everything.
	list = decodeV1[ops.TopicList](t,
		do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics?limit=1000", nil, nil), "topics limit=1000")
	if list.Total != 3 || list.Truncated || len(list.Topics) != 3 {
		t.Fatalf("limit=1000 list = %+v", list)
	}

	// A prefix that matches nothing is an empty, non-nil page.
	w = do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics?prefix=zzz", nil, nil)
	expectStatus(t, w, http.StatusOK, "topics empty prefix")
	if !strings.Contains(w.Body.String(), `"topics":[]`) {
		t.Fatalf("empty page must serialise topics as []: %s", w.Body.String())
	}

	// Unknown cluster is a 404 on the collection too.
	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/c/staging/topics", nil, nil),
		http.StatusNotFound, "topics unknown cluster")
}

func TestV1TopicListBadParams(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	bad := []string{
		"?sort=bogus",
		"?limit=0",
		"?limit=1001",
		"?limit=-3",
		"?limit=abc",
		"?confirmed_over=maybe",
		"?growth_confirmed=2",
		"?replica_issue=yes",
		"?stale=nope",
	}
	for _, q := range bad {
		w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics"+q, nil, nil)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("topics%s = %d %q, want 400", q, w.Code, w.Body.String())
		}
		if body := decodeV1[errorBody](t, w, "bad param "+q); body.Error == "" {
			t.Fatalf("topics%s returned an empty error", q)
		}
	}
}

func TestV1TopicDetail(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics/orders", nil, nil)
	expectStatus(t, w, http.StatusOK, "topic detail")
	detail := decodeV1[ops.TopicDetail](t, w, "topic detail")
	if detail.Cluster != "east" || detail.Topic.Name != "orders" {
		t.Fatalf("topic detail = %+v", detail)
	}
	if detail.Topic.StorageBytes != 8192 || detail.Topic.ThresholdBytes == nil || *detail.Topic.ThresholdBytes != 16384 {
		t.Fatalf("topic detail facts = %+v", detail.Topic)
	}
	if len(detail.Partitions) != 2 || !detail.Partitions[1].UnderRep {
		t.Fatalf("topic partitions = %+v", detail.Partitions)
	}
	for _, want := range []string{`"cluster":"east"`, `"topic":{`, `"partitions":[`, `"under_replicated":true`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatalf("topic detail missing %s: %s", want, w.Body.String())
		}
	}

	w = do(t, h, http.MethodGet, "/kafka/api/v1/c/east/topics/typo", nil, nil)
	expectStatus(t, w, http.StatusNotFound, "unknown topic")
	if body := decodeV1[errorBody](t, w, "unknown topic"); body.Error != "unknown topic" {
		t.Fatalf("unknown topic error = %q", body.Error)
	}

	w = do(t, h, http.MethodGet, "/kafka/api/v1/c/staging/topics/orders", nil, nil)
	expectStatus(t, w, http.StatusNotFound, "unknown cluster topic")
	if body := decodeV1[errorBody](t, w, "unknown cluster topic"); body.Error != "unknown cluster" {
		t.Fatalf("unknown cluster topic error = %q", body.Error)
	}
}

func TestV1Brokers(t *testing.T) {
	srv, _, _ := newV1(t, "", "")
	h := srv.Handler()

	w := do(t, h, http.MethodGet, "/kafka/api/v1/c/east/brokers", nil, nil)
	expectStatus(t, w, http.StatusOK, "brokers")
	rep := decodeV1[ops.BrokersReport](t, w, "brokers")
	if rep.Cluster != "east" || rep.TotalBrokerBytes != 13312 {
		t.Fatalf("brokers meta = %+v", rep)
	}
	if len(rep.Brokers) != 2 || rep.Brokers[0].ID != 0 || rep.Brokers[0].Host != "broker-0" {
		t.Fatalf("brokers = %+v", rep.Brokers)
	}
	if rep.Brokers[0].SharePct != 69.2 || rep.Brokers[1].SharePct != 30.8 {
		t.Fatalf("shares = %v / %v", rep.Brokers[0].SharePct, rep.Brokers[1].SharePct)
	}
	for _, want := range []string{`"total_broker_bytes":13312`, `"share_pct":69.2`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatalf("brokers missing %s: %s", want, w.Body.String())
		}
	}

	expectStatus(t, do(t, h, http.MethodGet, "/kafka/api/v1/c/staging/brokers", nil, nil),
		http.StatusNotFound, "brokers unknown cluster")
}

// --- writes ---

func TestV1SetThreshold(t *testing.T) {
	srv, _, st := newV1(t, "", v1Secret)
	h := srv.Handler()
	write := identityHeader(t, v1WritePrincipal())

	body := `{"topic":"orders","threshold_bytes":16384,"warn_bytes":8192,"growth_bytes_per_hour":256}`
	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write, strings.NewReader(body))
	expectStatus(t, w, http.StatusOK, "set threshold")
	echo := decodeV1[thresholdEcho](t, w, "set threshold")
	if echo.Cluster != "east" || echo.Topic != "orders" || echo.ThresholdBytes != 16384 {
		t.Fatalf("set echo = %+v", echo)
	}
	if echo.WarnBytes == nil || *echo.WarnBytes != 8192 {
		t.Fatalf("set echo warn = %v", echo.WarnBytes)
	}
	if echo.GrowthPerHour == nil || *echo.GrowthPerHour != 256 {
		t.Fatalf("set echo growth = %v", echo.GrowthPerHour)
	}
	for _, want := range []string{`"threshold_bytes":16384`, `"warn_bytes":8192`, `"growth_bytes_per_hour":256`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatalf("set echo missing %s: %s", want, w.Body.String())
		}
	}

	row, ok := st.clusterRows("east")["orders"]
	if !ok || row.ThresholdBytes != 16384 || row.WarnBytes == nil || *row.WarnBytes != 8192 {
		t.Fatalf("stored row = %+v (ok=%v)", row, ok)
	}
	if len(st.clusterRows("west")) != 0 {
		t.Fatal("threshold write leaked into another cluster")
	}
}

func TestV1SetThresholdErrors(t *testing.T) {
	srv, _, st := newV1(t, "", v1Secret)
	h := srv.Handler()
	write := identityHeader(t, v1WritePrincipal())

	// Validation failures are 400 and must not touch the store.
	for name, body := range map[string]string{
		"empty topic":         `{"topic":"","threshold_bytes":1024}`,
		"topic too long":      `{"topic":"` + strings.Repeat("t", 250) + `","threshold_bytes":1024}`,
		"topic with space":    `{"topic":"bad name","threshold_bytes":1024}`,
		"topic with slash":    `{"topic":"a/b","threshold_bytes":1024}`,
		"zero threshold":      `{"topic":"orders","threshold_bytes":0}`,
		"negative threshold":  `{"topic":"orders","threshold_bytes":-5}`,
		"threshold too large": `{"topic":"orders","threshold_bytes":4611686018427387905}`,
		"warn not positive":   `{"topic":"orders","threshold_bytes":1024,"warn_bytes":0}`,
		"warn at threshold":   `{"topic":"orders","threshold_bytes":1024,"warn_bytes":1024}`,
		"warn over threshold": `{"topic":"orders","threshold_bytes":1024,"warn_bytes":2048}`,
		"growth not positive": `{"topic":"orders","threshold_bytes":1024,"growth_bytes_per_hour":0}`,
	} {
		w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write, strings.NewReader(body))
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s = %d %q, want 400", name, w.Code, w.Body.String())
		}
		if eb := decodeV1[errorBody](t, w, name); eb.Error == "" {
			t.Fatalf("%s returned an empty error", name)
		}
	}
	if len(st.clusterRows("east")) != 0 {
		t.Fatal("a rejected threshold was still stored")
	}

	// Unknown topic: the poller never observed it, so it cannot carry an
	// alarm.
	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write,
		strings.NewReader(`{"topic":"typo","threshold_bytes":1024}`))
	expectStatus(t, w, http.StatusNotFound, "unknown topic threshold")
	if body := decodeV1[errorBody](t, w, "unknown topic threshold"); body.Error != "unknown topic" {
		t.Fatalf("unknown topic threshold error = %q", body.Error)
	}

	// Unknown cluster (valid body, since validation runs first).
	w = do(t, h, http.MethodPost, "/kafka/api/v1/c/staging/thresholds", write,
		strings.NewReader(`{"topic":"orders","threshold_bytes":1024}`))
	expectStatus(t, w, http.StatusNotFound, "unknown cluster threshold")
	if body := decodeV1[errorBody](t, w, "unknown cluster threshold"); body.Error != "unknown cluster" {
		t.Fatalf("unknown cluster threshold error = %q", body.Error)
	}

	// Malformed body.
	w = do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write, strings.NewReader(`{`))
	expectStatus(t, w, http.StatusBadRequest, "invalid body")
	if body := decodeV1[errorBody](t, w, "invalid body"); body.Error != "invalid JSON body" {
		t.Fatalf("invalid body error = %q", body.Error)
	}
}

// TestV1ThresholdRequestBodyLimit: the versioned threshold write carries the
// same body guarantees as the legacy JSON API — bounded before callerAuth and
// before decoding, one JSON object only.
func TestV1ThresholdRequestBodyLimit(t *testing.T) {
	srv, _, st := newV1(t, "", v1Secret)
	h := srv.Handler()
	write := identityHeader(t, v1WritePrincipal())
	oversized := `{"topic":"orders","threshold_bytes":1024,"padding":"` +
		strings.Repeat("x", int(maxThresholdRequestBodyBytes)) + `"}`

	t.Run("oversized write", func(t *testing.T) {
		w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write, strings.NewReader(oversized))
		expectStatus(t, w, http.StatusRequestEntityTooLarge, "oversized write")
		if len(st.clusterRows("east")) != 0 {
			t.Fatal("oversized write stored a threshold")
		}
	})

	t.Run("streamed write", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/kafka/api/v1/c/east/thresholds", strings.NewReader(oversized))
		req.ContentLength = -1
		req.Header.Set("Content-Type", "application/json")
		for k, v := range write {
			req.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		expectStatus(t, w, http.StatusRequestEntityTooLarge, "streamed oversized write")
		if len(st.clusterRows("east")) != 0 {
			t.Fatal("streamed oversized write stored a threshold")
		}
	})

	t.Run("before authentication", func(t *testing.T) {
		w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", nil, strings.NewReader(oversized))
		expectStatus(t, w, http.StatusRequestEntityTooLarge, "unauthenticated oversized write")
	})

	t.Run("non-JSON content type", func(t *testing.T) {
		hdr := identityHeader(t, v1WritePrincipal())
		hdr["Content-Type"] = "text/plain"
		w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds",
			hdr, strings.NewReader(`{"topic":"orders","threshold_bytes":1024}`))
		expectStatus(t, w, http.StatusUnsupportedMediaType, "non-JSON content type")
		if len(st.clusterRows("east")) != 0 {
			t.Fatal("non-JSON content type stored a threshold")
		}
	})

	t.Run("trailing object", func(t *testing.T) {
		w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write,
			strings.NewReader(`{"topic":"orders","threshold_bytes":16384}{"topic":"orders","threshold_bytes":32768}`))
		expectStatus(t, w, http.StatusBadRequest, "trailing JSON")
		if len(st.clusterRows("east")) != 0 {
			t.Fatal("trailing JSON stored a threshold")
		}
	})
}

func TestV1DeleteThreshold(t *testing.T) {
	srv, _, st := newV1(t, "", v1Secret)
	h := srv.Handler()
	write := identityHeader(t, v1WritePrincipal())

	// Seed then delete.
	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", write,
		strings.NewReader(`{"topic":"orders","threshold_bytes":16384}`))
	expectStatus(t, w, http.StatusOK, "seed threshold")
	if len(st.clusterRows("east")) != 1 {
		t.Fatal("seed threshold missing")
	}

	w = do(t, h, http.MethodDelete, "/kafka/api/v1/c/east/thresholds/orders", write, nil)
	expectStatus(t, w, http.StatusNoContent, "delete threshold")
	if w.Body.Len() != 0 {
		t.Fatalf("204 must have an empty body, got %q", w.Body.String())
	}
	if _, ok := st.clusterRows("east")["orders"]; ok {
		t.Fatal("threshold not deleted")
	}

	// Deleting a missing row is not an error (store contract).
	expectStatus(t, do(t, h, http.MethodDelete, "/kafka/api/v1/c/east/thresholds/payments", write, nil),
		http.StatusNoContent, "delete missing threshold")

	// Unknown cluster is a 404.
	w = do(t, h, http.MethodDelete, "/kafka/api/v1/c/staging/thresholds/orders", write, nil)
	expectStatus(t, w, http.StatusNotFound, "delete unknown cluster")
	if body := decodeV1[errorBody](t, w, "delete unknown cluster"); body.Error != "unknown cluster" {
		t.Fatalf("delete unknown cluster error = %q", body.Error)
	}
}

// TestV1StoreErrorMapping: persistence failures are a 500 "store error", and
// the underlying detail never reaches the client.
func TestV1StoreErrorMapping(t *testing.T) {
	snaps, order := v1Clusters()
	srv, _, _ := newV1With(t, v1Config{uiToken: v1UIToken, store: failingStore{}}, snaps, order)
	h := srv.Handler()
	auth := bearerHeader(v1UIToken)

	w := do(t, h, http.MethodPost, "/kafka/api/v1/c/east/thresholds", auth,
		strings.NewReader(`{"topic":"orders","threshold_bytes":16384}`))
	expectStatus(t, w, http.StatusInternalServerError, "set threshold store error")
	if body := decodeV1[errorBody](t, w, "store error"); body.Error != "store error" {
		t.Fatalf("store error message = %q", body.Error)
	}
	if strings.Contains(w.Body.String(), errTestStore.Error()) {
		t.Fatalf("store detail leaked to the client: %s", w.Body.String())
	}

	w = do(t, h, http.MethodDelete, "/kafka/api/v1/c/east/thresholds/orders", auth, nil)
	expectStatus(t, w, http.StatusInternalServerError, "delete threshold store error")
	if body := decodeV1[errorBody](t, w, "delete store error"); body.Error != "store error" {
		t.Fatalf("delete store error message = %q", body.Error)
	}
}

// TestLegacySetThresholdStoreErrorSanitized: the legacy JSON API keeps HEAD's
// fixed "store error" body (400) — driver detail goes to the log, not the wire.
func TestLegacySetThresholdStoreErrorSanitized(t *testing.T) {
	snaps, order := v1Clusters()
	srv, _, _ := newV1With(t, v1Config{uiToken: v1UIToken, store: failingStore{}}, snaps, order)
	h := srv.Handler()
	w := do(t, h, http.MethodPost, "/kafka/api/thresholds", bearerHeader(v1UIToken),
		strings.NewReader(`{"topic":"orders","threshold_bytes":16384}`))
	expectStatus(t, w, http.StatusBadRequest, "legacy set threshold store error")
	if body := decodeV1[errorBody](t, w, "legacy store error"); body.Error != "store error" {
		t.Fatalf("legacy store error message = %q", body.Error)
	}
	if strings.Contains(w.Body.String(), errTestStore.Error()) {
		t.Fatalf("store detail leaked to the legacy client: %s", w.Body.String())
	}
}

// TestLegacySetThresholdValidationParity: validation messages keep HEAD's
// exact wording (no "validation: " prefix from the ops layer).
func TestLegacySetThresholdValidationParity(t *testing.T) {
	srv, _, _ := newV1(t, v1UIToken, "")
	h := srv.Handler()
	w := do(t, h, http.MethodPost, "/kafka/api/thresholds", bearerHeader(v1UIToken),
		strings.NewReader(`{"topic":"orders","threshold_bytes":0}`))
	expectStatus(t, w, http.StatusBadRequest, "legacy validation")
	if body := decodeV1[errorBody](t, w, "legacy validation"); body.Error != "threshold_bytes must be a positive integer" {
		t.Fatalf("legacy validation message = %q", body.Error)
	}
}
