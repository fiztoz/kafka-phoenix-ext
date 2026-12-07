package http

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/kafka"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

type fakeSnapshots struct {
	mu            sync.RWMutex
	snap          poller.Snapshot
	stale         time.Duration
	snapshotReads int
}

func (f *fakeSnapshots) set(s poller.Snapshot) {
	f.mu.Lock()
	f.snap = s
	f.mu.Unlock()
}

func (f *fakeSnapshots) Snapshot(string) (poller.Snapshot, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshotReads++
	return f.snap, true
}

func (f *fakeSnapshots) Health(string) (poller.HealthSnapshot, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return poller.SummarizeHealth(f.snap), true
}

func (f *fakeSnapshots) TopicHealth(_ string, topic string) (poller.TopicHealth, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return compactTopicHealth(f.snap, topic)
}

func (f *fakeSnapshots) snapshotReadCount() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.snapshotReads
}

func (f *fakeSnapshots) Clusters() []string { return []string{"default"} }

func (f *fakeSnapshots) StaleThreshold() time.Duration { return 30 * time.Minute }

type fakeStore struct {
	mu         sync.Mutex
	thresholds map[string]store.ThresholdRow
}

func newFakeStore() *fakeStore { return &fakeStore{thresholds: map[string]store.ThresholdRow{}} }

func (f *fakeStore) Migrate(context.Context) error { return nil }
func (f *fakeStore) Close() error                  { return nil }

// Scoped and Cluster make fakeStore both a store.Store and a store.Scoped.
// The fake keeps one flat threshold map: tests here exercise one cluster.
func (f *fakeStore) Scoped(string) store.Scoped { return f }
func (f *fakeStore) Cluster() string            { return "default" }

func (f *fakeStore) UpsertStates(context.Context, []store.StateRow) error { return nil }
func (f *fakeStore) States(context.Context) ([]store.StateRow, error)     { return nil, nil }

func (f *fakeStore) SetThreshold(_ context.Context, topic string, limit int64, warn, growth *int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.thresholds[topic] = store.ThresholdRow{Topic: topic, ThresholdBytes: limit, WarnBytes: warn, GrowthPerHour: growth, UpdatedAt: time.Now()}
	return nil
}

func (f *fakeStore) DeleteThreshold(_ context.Context, topic string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.thresholds, topic)
	return nil
}

func (f *fakeStore) Thresholds(context.Context) (map[string]store.ThresholdRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]store.ThresholdRow, len(f.thresholds))
	for k, v := range f.thresholds {
		out[k] = v
	}
	return out, nil
}

func newTestServer(t *testing.T, snap poller.Snapshot, uiToken string) (*Server, *fakeSnapshots, *fakeStore) {
	return newTestServerAt(t, snap, uiToken, "/kafka")
}

func newTestServerAt(t *testing.T, snap poller.Snapshot, uiToken, base string) (*Server, *fakeSnapshots, *fakeStore) {
	// Existing handler tests that omit a token explicitly exercise the local
	// development mode. Security-boundary tests call the policy helper directly.
	return newTestServerAtWithAuthPolicy(t, snap, uiToken, base, uiToken == "")
}

func newTestServerAtWithAuthPolicy(t *testing.T, snap poller.Snapshot, uiToken, base string, unsafeAllowNoAuth bool) (*Server, *fakeSnapshots, *fakeStore) {
	t.Helper()
	fs := &fakeSnapshots{snap: snap, stale: 30 * time.Minute}
	fs.set(snap)
	st := newFakeStore()
	srv, err := New(Deps{
		BasePath:          base,
		UIToken:           uiToken,
		UnsafeAllowNoAuth: unsafeAllowNoAuth,
		Clusters:          fs,
		Store:             st,
		Log:               slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	return srv, fs, st
}

func sampleSnapshot() poller.Snapshot {
	now := time.Date(2026, 8, 23, 12, 0, 0, 0, time.UTC)
	limit := int64(4096)
	warn := int64(2048)
	return poller.Snapshot{
		ClusterID:    "c1",
		ControllerID: 0,
		PolledAt:     now,
		PollOK:       true,
		TotalBytes:   3072,
		Brokers:      []kafka.BrokerUse{{ID: 0, Host: "kafka-0", Bytes: 1536, Partitions: 2}},
		Topics: []poller.TopicView{
			{
				Name: "orders", Partitions: 2, Replicas: 4,
				StorageBytes:   2048,
				LeaderBytes:    1024,
				GrowthPerHour:  128,
				ThresholdBytes: &limit,
				WarnBytes:      &warn,
				OverStreak:     2,
				ConfirmedOver:  true,
				Parts: []kafka.PartitionUse{
					{Partition: 0, Leader: 0, Replicas: []int32{0, 1}, ISR: []int32{0, 1}, SizeKnown: true, SizeBytes: 512},
					{Partition: 1, Leader: 0, Replicas: []int32{0, 1}, ISR: []int32{0}, SizeKnown: true, SizeBytes: 512, UnderRep: true},
				},
			},
			{Name: "events", Partitions: 1, Replicas: 2, StorageBytes: 1024, LeaderBytes: 512},
		},
	}
}

func compactTopicHealth(s poller.Snapshot, name string) (poller.TopicHealth, bool) {
	for _, topic := range s.Topics {
		if topic.Name == name {
			return poller.TopicHealth{
				ThresholdSet:  topic.ThresholdBytes != nil,
				ConfirmedOver: topic.ConfirmedOver,
			}, true
		}
	}
	return poller.TopicHealth{}, false
}

func do(t *testing.T, h http.Handler, method, path string, header map[string]string, body io.Reader) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, body)
	if body != nil && (!strings.Contains(path, "/thresholds") || strings.Contains(path, "/api/")) {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

type trackingReader struct {
	io.Reader
	read bool
}

func (r *trackingReader) Read(p []byte) (int, error) {
	r.read = true
	return r.Reader.Read(p)
}

func TestPublicHealthOpenAndCoarse(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "secret")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/health/live", nil, nil)
	if w.Code != http.StatusOK || w.Body.String() != "ok" {
		t.Fatalf("live: %d %q", w.Code, w.Body.String())
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/ready", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("ready: %d", w.Code)
	}

	failing := sampleSnapshot()
	failing.PollOK = false
	failing.LastError = "describe: cluster unreachable"
	srv2, _, _ := newTestServer(t, failing, "secret")
	w = do(t, srv2.Handler(), http.MethodGet, "/kafka/health/ready", nil, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthPollFailed {
		t.Fatalf("ready failing: %d %q", w.Code, w.Body.String())
	}
}

func TestHealthHandlersDoNotReadDetailedSnapshots(t *testing.T) {
	srv, snapshots, _ := newTestServer(t, sampleSnapshot(), "")
	for _, path := range []string{
		"/kafka/health/clusters",
		"/kafka/health/ready",
		"/kafka/health/thresholds",
		"/kafka/health/thresholds/orders",
		"/kafka/health/replicas",
		"/kafka/health/growth",
		"/kafka/health/brokers",
	} {
		w := do(t, srv.Handler(), http.MethodGet, path, nil, nil)
		if w.Code == http.StatusNotFound {
			t.Fatalf("health route %s was not registered", path)
		}
	}
	if got := snapshots.snapshotReadCount(); got != 0 {
		t.Fatalf("health handlers read %d detailed snapshots", got)
	}
}

func TestUIAuthFailsClosedWithoutToken(t *testing.T) {
	srv, _, st := newTestServerAtWithAuthPolicy(t, sampleSnapshot(), "", "/kafka", false)

	w := do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"events","threshold_bytes":1024}`))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("tokenless set: %d %s", w.Code, w.Body.String())
	}
	if len(st.thresholds) != 0 {
		t.Fatal("tokenless set reached the threshold store")
	}

	if err := st.SetThreshold(context.Background(), "events", 2048, nil, nil); err != nil {
		t.Fatal(err)
	}
	w = do(t, srv.Handler(), http.MethodDelete, "/kafka/api/thresholds/events", nil, nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("tokenless delete: %d %s", w.Code, w.Body.String())
	}
	if _, ok := st.thresholds["events"]; !ok {
		t.Fatal("tokenless delete reached the threshold store")
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics", nil, nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("tokenless topology read: %d %s", w.Code, w.Body.String())
	}
	for _, prefix := range []string{"", "/kafka"} {
		w = do(t, srv.Handler(), http.MethodGet, prefix+"/health/live", nil, nil)
		if w.Code != http.StatusOK || w.Body.String() != healthOK {
			t.Fatalf("open liveness probe at %q: %d %q", prefix, w.Code, w.Body.String())
		}
		for _, scope := range []string{"", "/c/default"} {
			for _, probe := range []struct {
				path string
				want int
				body string
			}{
				{"/thresholds", http.StatusServiceUnavailable, healthAlerting},
				{"/thresholds/events", http.StatusServiceUnavailable, "UI authentication is not configured\n"},
			} {
				path := prefix + "/health" + scope + probe.path
				w = do(t, srv.Handler(), http.MethodGet, path, nil, nil)
				if w.Code != probe.want || w.Body.String() != probe.body {
					t.Fatalf("%s: got %d %q, want %d %q", path, w.Code, w.Body.String(), probe.want, probe.body)
				}
			}
		}
	}
}

func TestThresholdsHealth(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/health/thresholds", nil, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthAlerting {
		t.Fatalf("all: %d %q", w.Code, w.Body.String())
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/thresholds/orders", nil, nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("orders: %d", w.Code)
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/thresholds/events", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("events (no threshold): %d %q", w.Code, w.Body.String())
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/thresholds/nope", nil, nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown topic: %d", w.Code)
	}
}

func TestPerTopicHealthUsesUIAuth(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "secret")

	for _, path := range []string{
		"/kafka/health/thresholds/orders",
		"/kafka/health/thresholds/nope",
		"/kafka/health/c/default/thresholds/orders",
		"/kafka/health/c/default/thresholds/nope",
	} {
		w := do(t, srv.Handler(), http.MethodGet, path, nil, nil)
		if w.Code != http.StatusUnauthorized || w.Body.String() != "unauthorized\n" {
			t.Fatalf("unauthenticated %s: %d %q", path, w.Code, w.Body.String())
		}
	}

	headers := map[string]string{"Authorization": "Bearer secret"}
	w := do(t, srv.Handler(), http.MethodGet, "/kafka/health/thresholds/orders", headers, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthAlerting {
		t.Fatalf("authenticated alert: %d %q", w.Code, w.Body.String())
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/thresholds/events", headers, nil)
	if w.Code != http.StatusOK || w.Body.String() != healthOK {
		t.Fatalf("authenticated healthy topic: %d %q", w.Code, w.Body.String())
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/c/default/thresholds/orders", headers, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthAlerting {
		t.Fatalf("authenticated cluster alert: %d %q", w.Code, w.Body.String())
	}
}

func TestUIAuthTokenHandOff(t *testing.T) {
	srv, _, st := newTestServer(t, sampleSnapshot(), "s3cret")

	// No credential → 401 on the dashboard.
	w := do(t, srv.Handler(), http.MethodGet, "/kafka/", nil, nil)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("no cred: %d", w.Code)
	}

	// The ingress forwards its credential in a header on the clean dashboard URL.
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/?view=compact",
		map[string]string{"Authorization": "Bearer " + srv.deps.UIToken}, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("hand-off: %d", w.Code)
	}
	var cookie *http.Cookie
	for _, c := range w.Result().Cookies() {
		if c.Name == "kafka_ui_session" {
			cookie = c
		}
	}
	if cookie == nil || !cookie.HttpOnly || !cookie.Secure ||
		cookie.SameSite != http.SameSiteLaxMode || cookie.Path != "/kafka" ||
		cookie.Expires.IsZero() || cookie.MaxAge != int(uiSessionLifetime/time.Second) {
		t.Fatalf("session cookie missing or misconfigured: %+v", cookie)
	}
	if cookie.Value == "s3cret" {
		t.Fatal("session cookie copied the reusable UI token")
	}
	if got := w.Header().Get("Strict-Transport-Security"); got != "max-age=31536000" {
		t.Fatalf("HSTS header = %q", got)
	}

	// Follow-up navigation uses only the cookie, no token in the URL.
	req := httptest.NewRequest(http.MethodGet, "/kafka/", nil)
	req.AddCookie(cookie)
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("cookie nav: %d", w.Code)
	}

	// A modified session is rejected.
	tampered := *cookie
	tampered.Value += "x"
	req = httptest.NewRequest(http.MethodGet, "/kafka/", nil)
	req.AddCookie(&tampered)
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("tampered cookie: %d", w.Code)
	}

	// Wrong bearer → 401.
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/", map[string]string{"Authorization": "Bearer wrong"}, nil)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: %d", w.Code)
	}

	// Bearer header also works (API path).
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics",
		map[string]string{"Authorization": "Bearer s3cret"}, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("bearer API: %d", w.Code)
	}

	// A valid bearer token still reaches state-changing API handlers.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		map[string]string{"Authorization": "Bearer s3cret"},
		strings.NewReader(`{"topic":"events","threshold_bytes":1024}`))
	if w.Code != http.StatusOK {
		t.Fatalf("bearer threshold set: %d %s", w.Code, w.Body.String())
	}
	if _, ok := st.thresholds["events"]; !ok {
		t.Fatal("authenticated threshold was not stored")
	}

	// The session credential is not accepted as the reusable bearer token.
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics",
		map[string]string{"Authorization": "Bearer " + cookie.Value}, nil)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("session used as bearer: %d", w.Code)
	}
}

func TestUISessionTokenExpiresAndIsProcessBound(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	key := make([]byte, uiSessionKeyBytes)
	key[0] = 1
	token, err := newUISessionToken(key, now.Add(time.Hour))
	if err != nil {
		t.Fatalf("new session token: %v", err)
	}
	if !validUISessionToken(key, token, now) {
		t.Fatal("fresh session token was rejected")
	}
	if validUISessionToken(key, token, now.Add(time.Hour)) {
		t.Fatal("expired session token was accepted")
	}
	otherKey := append([]byte(nil), key...)
	otherKey[0] = 2
	if validUISessionToken(otherKey, token, now) {
		t.Fatal("session token from another process was accepted")
	}
}

func TestRequestBodyLimitPrecedesParsers(t *testing.T) {
	t.Run("authentication form", func(t *testing.T) {
		srv, _, _ := newTestServer(t, sampleSnapshot(), "s3cret")
		body := "ui_token=s3cret&padding=" + strings.Repeat("x", int(maxRequestBodyBytes))
		w := do(t, srv.Handler(), http.MethodPost, "/kafka/thresholds",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, strings.NewReader(body))
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized unauthenticated form: %d (want the size bound to precede authentication)", w.Code)
		}
	})

	t.Run("open API JSON", func(t *testing.T) {
		srv, _, st := newTestServer(t, sampleSnapshot(), "")
		body := `{"topic":"events","threshold_bytes":1024,"padding":"` +
			strings.Repeat("x", int(maxRequestBodyBytes)) + `"}`
		w := do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds", nil, strings.NewReader(body))
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized JSON body: %d (want the size bound to precede decoding)", w.Code)
		}
		if _, ok := st.thresholds["events"]; ok {
			t.Fatal("oversized JSON body reached the store")
		}
	})
}

func TestAPIThresholdsJSON(t *testing.T) {
	srv, _, st := newTestServer(t, sampleSnapshot(), "")

	// Valid threshold on a known topic.
	w := do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"events","threshold_bytes":1024,"warn_bytes":512}`))
	if w.Code != http.StatusOK {
		t.Fatalf("set: %d %s", w.Code, w.Body.String())
	}
	if _, ok := st.thresholds["events"]; !ok {
		t.Fatal("threshold not stored")
	}

	// A second JSON value is rejected before the first value can be stored.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"events","threshold_bytes":2048}{"topic":"events","threshold_bytes":4096}`))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("trailing JSON: %d", w.Code)
	}
	if got := st.thresholds["events"].ThresholdBytes; got != 1024 {
		t.Fatalf("trailing JSON changed threshold to %d", got)
	}

	// Non-JSON media types are rejected without decoding the body.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		map[string]string{"Content-Type": "text/plain"}, strings.NewReader(`{"topic":"events","threshold_bytes":2048}`))
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("non-JSON content type: %d", w.Code)
	}

	// Unknown topic → 404.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"typo","threshold_bytes":1024}`))
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown topic: %d", w.Code)
	}

	// warn >= limit → 400.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"events","threshold_bytes":1024,"warn_bytes":2048}`))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("warn >= limit: %d", w.Code)
	}

	// Delete.
	w = do(t, srv.Handler(), http.MethodDelete, "/kafka/api/thresholds/events", nil, nil)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", w.Code)
	}
	if _, ok := st.thresholds["events"]; ok {
		t.Fatal("threshold not deleted")
	}

	// Invalid body → 400.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds", nil, strings.NewReader(`{`))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON: %d", w.Code)
	}
}

func TestThresholdRequestBodyLimit(t *testing.T) {
	t.Run("tokenless JSON API", func(t *testing.T) {
		srv, _, st := newTestServer(t, sampleSnapshot(), "")
		body := `{"topic":"events","threshold_bytes":1024,"padding":"` +
			strings.Repeat("x", int(maxThresholdRequestBodyBytes)) + `"}`
		w := do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds", nil, strings.NewReader(body))
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized JSON: %d %s", w.Code, w.Body.String())
		}
		if _, ok := st.thresholds["events"]; ok {
			t.Fatal("oversized JSON stored a threshold")
		}
	})

	t.Run("streamed JSON API", func(t *testing.T) {
		srv, _, st := newTestServer(t, sampleSnapshot(), "")
		body := `{"topic":"events","threshold_bytes":1024,"padding":"` +
			strings.Repeat("x", int(maxThresholdRequestBodyBytes)) + `"}`
		req := httptest.NewRequest(http.MethodPost, "/kafka/api/thresholds", strings.NewReader(body))
		req.ContentLength = -1
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("streamed oversized JSON: %d %s", w.Code, w.Body.String())
		}
		if _, ok := st.thresholds["events"]; ok {
			t.Fatal("streamed oversized JSON stored a threshold")
		}
	})

	t.Run("before form authentication", func(t *testing.T) {
		srv, _, st := newTestServer(t, sampleSnapshot(), "s3cret")
		form := "ui_token=s3cret&topic=events&threshold_bytes=1024&padding=" +
			strings.Repeat("x", int(maxThresholdRequestBodyBytes))
		w := do(t, srv.Handler(), http.MethodPost, "/kafka/thresholds",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, strings.NewReader(form))
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized form: %d %s", w.Code, w.Body.String())
		}
		if _, ok := st.thresholds["events"]; ok {
			t.Fatal("oversized form stored a threshold")
		}
	})

	t.Run("streamed unauthenticated form", func(t *testing.T) {
		srv, _, _ := newTestServer(t, sampleSnapshot(), "s3cret")
		body := &trackingReader{Reader: strings.NewReader("ui_token=s3cret&" +
			strings.Repeat("padding=x&", int(maxThresholdRequestBodyBytes)))}
		req := httptest.NewRequest(http.MethodPost, "/kafka/thresholds", body)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		srv.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated streamed form: %d %s", w.Code, w.Body.String())
		}
		if body.read {
			t.Fatal("authentication read the streamed form body")
		}
	})
}

func TestTopicPageDistinguishesUnmeasuredAndEmptyLogs(t *testing.T) {
	snap := sampleSnapshot()
	snap.Topics[0].SizeIncomplete = true
	snap.Topics[0].Parts = []kafka.PartitionUse{
		{Partition: 0, Leader: 1, SizeKnown: true},
		{Partition: 1, Leader: 1},
	}
	srv, _, _ := newTestServer(t, snap, "")
	w := do(t, srv.Handler(), http.MethodGet, "/kafka/topic/orders", nil, nil)
	body := w.Body.String()
	if w.Code != http.StatusOK || !strings.Contains(body, "Partial measurement") ||
		!strings.Contains(body, `<td class="num">0 B</td>`) || strings.Count(body, `<td class="num">—</td>`) < 2 {
		t.Fatalf("topic page did not distinguish an empty leader from missing size and lag: %d", w.Code)
	}
}

func TestDashboardAndTopicPages(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/", nil, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "orders") {
		t.Fatalf("dashboard: %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "2.0 KiB") {
		t.Fatalf("humanized bytes missing: %s", w.Body.String())
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/topic/orders", nil, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "under-replicated") {
		t.Fatalf("topic page: %d", w.Code)
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/wallboard", nil, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "orders") {
		t.Fatalf("wallboard: %d", w.Code)
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/topic/missing", nil, nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown topic page: %d", w.Code)
	}
}

func TestThresholdFormRoundTrip(t *testing.T) {
	srv, _, st := newTestServer(t, sampleSnapshot(), "")

	form := "topic=events&threshold_bytes=2048&warn_bytes=1024"
	w := do(t, srv.Handler(), http.MethodPost, "/kafka/thresholds",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, strings.NewReader(form))
	if w.Code != http.StatusSeeOther {
		t.Fatalf("form set: %d %s", w.Code, w.Body.String())
	}
	if _, ok := st.thresholds["events"]; !ok {
		t.Fatal("form threshold not stored")
	}

	w = do(t, srv.Handler(), http.MethodPost, "/kafka/thresholds/delete",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		strings.NewReader("topic=events"))
	if w.Code != http.StatusSeeOther {
		t.Fatalf("form delete: %d", w.Code)
	}
	if _, ok := st.thresholds["events"]; ok {
		t.Fatal("form threshold not deleted")
	}
}

func TestApiTopicsJSONShape(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("api topics: %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`"cluster_id":"c1"`,
		`"storage_bytes":2048`,
		`"growth_per_hour":128`,
		`"confirmed_over":true`,
		`"under_replicated_partitions"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("api topics missing %s: %s", want, body)
		}
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics/orders", nil, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"partition":1`) {
		t.Fatalf("api topic detail: %d %s", w.Code, w.Body.String())
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics/missing", nil, nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("api unknown topic: %d", w.Code)
	}
}

func TestRootPathConvenience(t *testing.T) {
	// When BASE_PATH != "/", the mux also registers routes at the root so
	// local go run works without an Ingress prefix.
	srv, _, _ := newTestServer(t, sampleSnapshot(), "")
	w := do(t, srv.Handler(), http.MethodGet, "/health/live", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("root health: %d", w.Code)
	}
}

func TestHealthReplicasGrowthBrokers(t *testing.T) {
	// Baseline snapshot has under-rep partitions but no confirmed streak.
	srv, fs, _ := newTestServer(t, sampleSnapshot(), "")
	w := do(t, srv.Handler(), http.MethodGet, "/kafka/health/replicas", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("replicas ok: %d %q", w.Code, w.Body.String())
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/growth", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("growth ok: %d %q", w.Code, w.Body.String())
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/brokers", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("brokers ok: %d %q", w.Code, w.Body.String())
	}

	bad := sampleSnapshot()
	bad.Topics[0].ReplicaConfirmed = true
	bad.Topics[0].RepStreak = 2
	bad.Topics[1].GrowthConfirmed = true
	bad.Topics[1].GrowthStreak = 2
	growth := int64(64)
	bad.Topics[1].GrowthThreshold = &growth
	bad.Topics[1].GrowthPerHour = 128
	bad.SkewConfirmed = true
	bad.SkewStreak = 2
	bad.SkewBrokerID = 0
	bad.SkewSharePct = 82.5
	fs.set(bad)

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/replicas", nil, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthAlerting {
		t.Fatalf("replicas bad: %d %q", w.Code, w.Body.String())
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/growth", nil, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthAlerting {
		t.Fatalf("growth bad: %d %q", w.Code, w.Body.String())
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/health/brokers", nil, nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != healthAlerting {
		t.Fatalf("brokers bad: %d %q", w.Code, w.Body.String())
	}
}

func TestHealthReadyHidesBackendErrors(t *testing.T) {
	failing := sampleSnapshot()
	failing.PollOK = false
	const backendError = "kafka: describe log dirs: CLUSTER_AUTHORIZATION_FAILED (31)"
	failing.LastError = backendError
	srv, _, _ := newTestServer(t, failing, "secret")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/health/ready", nil, nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready: %d", w.Code)
	}
	if body := w.Body.String(); body != healthPollFailed {
		t.Fatalf("auth error must be hidden, got %q", body)
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/api/topics",
		map[string]string{"Authorization": "Bearer secret"}, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), backendError) {
		t.Fatalf("authenticated diagnostics missing: %d %q", w.Code, w.Body.String())
	}
}

func TestAPIBrokersAndBrokerPage(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/api/brokers", nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("api brokers: %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{`"total_broker_bytes":1536`, `"id":0`, `"share_pct":100`} {
		if !strings.Contains(body, want) {
			t.Fatalf("api brokers missing %s: %s", want, body)
		}
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/broker/0", nil, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "kafka-0") || !strings.Contains(w.Body.String(), "orders") {
		t.Fatalf("broker page: %d", w.Code)
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/broker/99", nil, nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown broker: %d", w.Code)
	}
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/broker/abc", nil, nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("bad broker id: %d", w.Code)
	}
}

func TestGrowthThresholdRoundTrip(t *testing.T) {
	srv, _, st := newTestServer(t, sampleSnapshot(), "")

	// Form post with a growth limit.
	form := "topic=events&threshold_bytes=2048&growth_bytes_per_hour=128"
	w := do(t, srv.Handler(), http.MethodPost, "/kafka/thresholds",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, strings.NewReader(form))
	if w.Code != http.StatusSeeOther {
		t.Fatalf("form set: %d %s", w.Code, w.Body.String())
	}
	row, ok := st.thresholds["events"]
	if !ok || row.GrowthPerHour == nil || *row.GrowthPerHour != 128 {
		t.Fatalf("growth threshold not stored: %+v", row)
	}

	// API: growth limit must be positive.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"events","threshold_bytes":1024,"growth_bytes_per_hour":0}`))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("zero growth limit: %d", w.Code)
	}

	// API: growth limit round-trips in the set response.
	w = do(t, srv.Handler(), http.MethodPost, "/kafka/api/thresholds",
		nil, strings.NewReader(`{"topic":"events","threshold_bytes":2048,"growth_bytes_per_hour":256}`))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"growth_bytes_per_hour":256`) {
		t.Fatalf("api set growth: %d %s", w.Code, w.Body.String())
	}
}

func TestDashboardHasSearchAndWallboardEntry(t *testing.T) {
	srv, _, _ := newTestServer(t, sampleSnapshot(), "")

	w := do(t, srv.Handler(), http.MethodGet, "/kafka/", nil, nil)
	body := w.Body.String()
	for _, want := range []string{`id="filter"`, `href="/kafka/wallboard"`, `data-name="orders"`, `?sort=growth`} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard missing %s", want)
		}
	}

	w = do(t, srv.Handler(), http.MethodGet, "/kafka/wallboard", nil, nil)
	if !strings.Contains(w.Body.String(), `href="/kafka/"`) || !strings.Contains(w.Body.String(), `data-name="orders"`) {
		t.Fatal("wallboard missing exit button or searchable tiles")
	}

	// Sorted view renders and stays valid input.
	w = do(t, srv.Handler(), http.MethodGet, "/kafka/?sort=skew", nil, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "orders") {
		t.Fatalf("sort=skew: %d", w.Code)
	}
}
