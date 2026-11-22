package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/kafka"
	"github.com/fiztoz/kafka-phoenix-ext/internal/ops"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

const (
	testAud  = "kafka-phoenix-ext"
	testName = "kafka-phoenix-ext"
	testVer  = "v9.9.9"
)

// testSecret is the 32-byte HS256 key the identity tests also use; it is
// test material, never a real credential.
var testSecret = strings.Repeat("0123456789abcdef", 2)

// fakeSource is the poller manager as the MCP tests need it: fixed
// snapshots plus the optional RefreshThresholds hook.
type fakeSource struct {
	mu        sync.Mutex
	snaps     map[string]poller.Snapshot
	order     []string
	stale     time.Duration
	refreshed []string
}

func newFakeSource() *fakeSource {
	return &fakeSource{
		snaps: map[string]poller.Snapshot{"prod": fixtureSnapshot()},
		order: []string{"prod"},
		stale: 30 * time.Minute,
	}
}

func (f *fakeSource) Clusters() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.order...)
}

func (f *fakeSource) Snapshot(cluster string) (poller.Snapshot, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	snap, ok := f.snaps[cluster]
	return snap, ok
}

func (f *fakeSource) StaleThreshold() time.Duration { return f.stale }

// RefreshThresholds makes the source match poller.Manager so the ops refresh
// hook can be observed.
func (f *fakeSource) RefreshThresholds(_ context.Context, cluster string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshed = append(f.refreshed, cluster)
}

func (f *fakeSource) refreshCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.refreshed)
}

// fakeStore is both a store.Store and the store.Scoped view it hands out.
// The fake keeps one flat threshold map: these tests exercise one cluster.
type fakeStore struct {
	mu         sync.Mutex
	thresholds map[string]store.ThresholdRow
}

func newFakeStore() *fakeStore { return &fakeStore{thresholds: map[string]store.ThresholdRow{}} }

func (f *fakeStore) Migrate(context.Context) error { return nil }
func (f *fakeStore) Close() error                  { return nil }
func (f *fakeStore) Scoped(string) store.Scoped    { return f }
func (f *fakeStore) Cluster() string               { return "prod" }

func (f *fakeStore) UpsertStates(context.Context, []store.StateRow) error { return nil }
func (f *fakeStore) States(context.Context) ([]store.StateRow, error)     { return nil, nil }

func (f *fakeStore) SetThreshold(_ context.Context, topic string, limit int64, warn, growth *int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.thresholds[topic] = store.ThresholdRow{Topic: topic, ThresholdBytes: limit, WarnBytes: warn,
		GrowthPerHour: growth, UpdatedAt: time.Now()}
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

func (f *fakeStore) row(topic string) (store.ThresholdRow, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.thresholds[topic]
	return r, ok
}

func int64p(v int64) *int64 { return &v }

func fixtureSnapshot() poller.Snapshot {
	return poller.Snapshot{
		Cluster:      "prod",
		ClusterID:    "kafka-uuid-1",
		ControllerID: 1,
		PolledAt:     time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		PollOK:       true,
		TotalBytes:   3010,
		Topics: []poller.TopicView{
			{
				Name: "orders", Partitions: 2, Replicas: 2, StorageBytes: 2000, LeaderBytes: 1000,
				PrevBytes: 1800, GrowthPerHour: 200, HoursToLimit: int64p(9), PartitionSkew: 1.5,
				ThresholdBytes: int64p(2500), WarnBytes: int64p(500),
				OverStreak: 2, ConfirmedOver: true,
				Parts: []kafka.PartitionUse{
					{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2},
						SizeBytes: 1200, SizeKnown: true, ReplicaKnown: true},
					{Partition: 1, Leader: 2, Replicas: []int32{2, 1}, ISR: []int32{2},
						SizeBytes: 800, SizeKnown: true, ReplicaKnown: true, UnderRep: true},
				},
			},
			{Name: "audit", Partitions: 1, Replicas: 1, StorageBytes: 1000, LeaderBytes: 1000,
				RepStreak: 2, ReplicaConfirmed: true},
			{Name: "tiny", Partitions: 1, Replicas: 1, StorageBytes: 10, LeaderBytes: 10, Stale: true},
		},
		Brokers: []kafka.BrokerUse{
			{ID: 1, Host: "b1:9092", Bytes: 2000, Partitions: 4},
			{ID: 2, Host: "b2:9092", Bytes: 1000, Partitions: 2},
		},
		SkewConfirmed: true,
		SkewBrokerID:  1,
		SkewSharePct:  66.7,
	}
}

func newTestServer(t *testing.T) (*Server, *fakeSource, *fakeStore) {
	t.Helper()
	src := newFakeSource()
	st := newFakeStore()
	svc := &ops.Service{Source: src, Store: st, Now: func() time.Time {
		return time.Date(2026, 1, 2, 3, 5, 0, 0, time.UTC)
	}}
	return New(svc, slog.New(slog.DiscardHandler), testName, testVer), src, st
}

func testVerifier(t *testing.T) *identity.Verifier {
	t.Helper()
	v, err := identity.NewVerifier(testSecret, testAud)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	return v
}

// phoenixToken mints a token the way the Phoenix gateway would.
func phoenixToken(t *testing.T, scopes ...string) string {
	t.Helper()
	who := identity.Principal{Subject: "42", Name: "alice", Kind: "api_key", Scopes: scopes}
	return identity.Sign(testSecret, testAud, who, time.Now().Add(-time.Second), time.Minute)
}

// handlerWith mounts the MCP endpoint behind a stand-in for the HTTP layer's
// callerAuth: an X-Phoenix-Identity header must verify, then the principal
// reaches the handler through the context. A request without the header
// carries no principal and must be refused by the MCP server itself.
func handlerWith(s *Server, v *identity.Verifier) http.Handler {
	mux := http.NewServeMux()
	next := http.Handler(s)
	mux.Handle("/mcp", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if raw := r.Header.Get(identity.Header); raw != "" {
			if v == nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			who, err := v.Verify(raw)
			if err != nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			r = r.WithContext(identity.WithPrincipal(r.Context(), who))
		}
		next.ServeHTTP(w, r)
	}))
	return mux
}

// headerRT adds fixed headers to every request, the way an MCP client
// configured with --header does.
type headerRT struct{ h map[string]string }

func (rt headerRT) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, v := range rt.h {
		r.Header.Set(k, v)
	}
	return http.DefaultTransport.RoundTrip(r)
}

// connect opens an SDK client session against a real HTTP server running the
// extension handler, so the official client and server must agree on the
// wire protocol.
func connect(t *testing.T, s *Server, hdr map[string]string) (*mcpsdk.ClientSession, error) {
	t.Helper()
	ts := httptest.NewServer(handlerWith(s, testVerifier(t)))
	t.Cleanup(ts.Close)
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test-client", Version: "1"}, nil)
	return client.Connect(context.Background(), &mcpsdk.StreamableClientTransport{
		Endpoint:   ts.URL + "/mcp",
		HTTPClient: &http.Client{Transport: headerRT{hdr}},
		MaxRetries: -1,
	}, nil)
}

func mustConnect(t *testing.T, s *Server, hdr map[string]string) *mcpsdk.ClientSession {
	t.Helper()
	cs, err := connect(t, s, hdr)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func toolNames(t *testing.T, cs *mcpsdk.ClientSession) []string {
	t.Helper()
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("tools/list: %v", err)
	}
	var out []string
	for _, tl := range res.Tools {
		out = append(out, tl.Name)
	}
	sort.Strings(out)
	return out
}

func call(t *testing.T, cs *mcpsdk.ClientSession, name string, args any) *mcpsdk.CallToolResult {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: protocol error %v", name, err)
	}
	return res
}

// structured decodes a tool result's structuredContent into v.
func structured(t *testing.T, res *mcpsdk.CallToolResult, v any) {
	t.Helper()
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("marshal structured content: %v", err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("unmarshal structured content %s: %v", raw, err)
	}
}

func TestMCPInitialize(t *testing.T) {
	s, _, _ := newTestServer(t)
	cs := mustConnect(t, s, map[string]string{identity.Header: phoenixToken(t, identity.ScopeRead)})

	init := cs.InitializeResult()
	if init.ServerInfo.Name != testName || init.ServerInfo.Version != testVer {
		t.Errorf("serverInfo = %+v, want %s/%s", init.ServerInfo, testName, testVer)
	}
	for _, want := range []string{"storage_bytes counts every replica copy", "KAFKA_CLUSTERS", "growth_per_hour"} {
		if !strings.Contains(init.Instructions, want) {
			t.Errorf("instructions must mention %q", want)
		}
	}
}

func TestMCPToolsFollowScopes(t *testing.T) {
	s, _, _ := newTestServer(t)

	readTools := []string{"kafka_broker_health", "kafka_clusters_summary", "kafka_get_topic", "kafka_list_topics"}
	writeTools := []string{"kafka_delete_threshold", "kafka_set_threshold"}

	cs := mustConnect(t, s, map[string]string{identity.Header: phoenixToken(t, identity.ScopeRead)})
	res, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tools) != len(readTools) {
		t.Fatalf("read caller sees %d tools, want %d: %v", len(res.Tools), len(readTools), toolNames(t, cs))
	}
	if got := toolNames(t, cs); !reflect.DeepEqual(got, readTools) {
		t.Errorf("read tools = %v, want %v", got, readTools)
	}
	for _, tl := range res.Tools {
		a := tl.Annotations
		if a == nil || !a.ReadOnlyHint || !a.IdempotentHint || a.DestructiveHint == nil || *a.DestructiveHint ||
			a.OpenWorldHint == nil || *a.OpenWorldHint {
			t.Errorf("%s is not annotated read-only/idempotent/non-destructive/local-only: %+v", tl.Name, a)
		}
	}
	// A read caller cannot reach a write tool at all — not even by calling it.
	for _, name := range writeTools {
		_, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: name,
			Arguments: map[string]any{"cluster": "prod", "topic": "audit", "threshold_bytes": 5000}})
		if err == nil {
			t.Errorf("read caller called %s", name)
		}
	}

	cs = mustConnect(t, s, map[string]string{identity.Header: phoenixToken(t, identity.ScopeRead, identity.ScopeWrite)})
	if _, err := cs.ListTools(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	want := append(append([]string{}, readTools...), writeTools...)
	sort.Strings(want)
	if got := toolNames(t, cs); !reflect.DeepEqual(got, want) {
		t.Fatalf("read-write tools = %v, want %v", got, want)
	}
	ws, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range ws.Tools {
		if tl.Name != "kafka_set_threshold" && tl.Name != "kafka_delete_threshold" {
			continue
		}
		a := tl.Annotations
		if a == nil || a.ReadOnlyHint {
			t.Errorf("%s must not be read-only: %+v", tl.Name, a)
		}
		wantDestructive := tl.Name == "kafka_delete_threshold"
		if a.DestructiveHint == nil || *a.DestructiveHint != wantDestructive {
			t.Errorf("%s destructive hint = %v, want %v", tl.Name, a.DestructiveHint, wantDestructive)
		}
	}
}

func TestMCPReadTools(t *testing.T) {
	s, _, _ := newTestServer(t)
	cs := mustConnect(t, s, map[string]string{identity.Header: phoenixToken(t, identity.ScopeRead)})

	// 1. Clusters summary.
	res := call(t, cs, "kafka_clusters_summary", nil)
	if res.IsError {
		t.Fatalf("summary: %+v", res.Content)
	}
	var summary ops.ClustersReport
	structured(t, res, &summary)
	if len(summary.Clusters) != 1 || summary.Clusters[0].Cluster != "prod" {
		t.Fatalf("summary clusters = %+v", summary.Clusters)
	}
	got := summary.Clusters[0]
	if !got.PollOK || got.Topics != 3 || got.TotalBytes != 3010 || got.ConfirmedOver != 1 ||
		got.ReplicaConfirmed != 1 || !got.SkewConfirmed {
		t.Errorf("summary row = %+v", got)
	}
	if summary.StaleAfterSeconds != 1800 {
		t.Errorf("stale_after_seconds = %d, want 1800", summary.StaleAfterSeconds)
	}
	if text := res.Content[0].(*mcpsdk.TextContent).Text; !strings.Contains(text, `"prod"`) {
		t.Errorf("text content does not mirror structuredContent: %s", text)
	}

	// 2. Topic list: schema defaults apply when the caller omits sort/limit.
	res = call(t, cs, "kafka_list_topics", map[string]any{"cluster": "prod"})
	if res.IsError {
		t.Fatalf("list: %+v", res.Content)
	}
	var list ops.TopicList
	structured(t, res, &list)
	if list.Sort != ops.SortSize || list.Total != 3 || list.Truncated || len(list.Topics) != 3 {
		t.Fatalf("default list = %+v", list)
	}
	if list.Topics[0].Name != "orders" {
		t.Errorf("size sort first = %q, want orders", list.Topics[0].Name)
	}

	// Filters and sort are honored end to end.
	res = call(t, cs, "kafka_list_topics", map[string]any{"cluster": "prod",
		"sort": "hours_to_limit", "replica_issue_only": true, "limit": 1})
	if res.IsError {
		t.Fatalf("filtered list: %+v", res.Content)
	}
	structured(t, res, &list)
	if list.Sort != ops.SortHoursToLimit || list.Total != 1 || len(list.Topics) != 1 ||
		list.Topics[0].Name != "audit" || list.Truncated {
		t.Errorf("filtered list = %+v", list)
	}
	res = call(t, cs, "kafka_list_topics", map[string]any{"cluster": "prod",
		"sort": "name", "confirmed_over_only": true, "prefix": "ord"})
	if res.IsError {
		t.Fatalf("confirmed-over list: %+v", res.Content)
	}
	structured(t, res, &list)
	if list.Sort != ops.SortName || list.Total != 1 || len(list.Topics) != 1 ||
		list.Topics[0].Name != "orders" {
		t.Errorf("confirmed-over list = %+v", list)
	}

	// 3. Topic detail, including partitions.
	res = call(t, cs, "kafka_get_topic", map[string]any{"cluster": "prod", "topic": "orders"})
	if res.IsError {
		t.Fatalf("topic: %+v", res.Content)
	}
	var detail ops.TopicDetail
	structured(t, res, &detail)
	if detail.Cluster != "prod" || detail.Topic.Name != "orders" || len(detail.Partitions) != 2 {
		t.Fatalf("topic detail = %+v", detail)
	}
	if detail.Partitions[1].Leader != 2 || !detail.Partitions[1].UnderRep {
		t.Errorf("partition[1] = %+v", detail.Partitions[1])
	}

	// 4. Broker health.
	res = call(t, cs, "kafka_broker_health", map[string]any{"cluster": "prod"})
	if res.IsError {
		t.Fatalf("brokers: %+v", res.Content)
	}
	var brokers ops.BrokersReport
	structured(t, res, &brokers)
	if len(brokers.Brokers) != 2 || brokers.TotalBrokerBytes != 3000 {
		t.Fatalf("brokers = %+v", brokers)
	}
	if brokers.Brokers[0].SharePct != 66.7 || brokers.Brokers[1].SharePct != 33.3 {
		t.Errorf("shares = %v / %v", brokers.Brokers[0].SharePct, brokers.Brokers[1].SharePct)
	}
	if !brokers.SkewConfirmed || brokers.SkewBrokerID != 1 {
		t.Errorf("skew = %+v", brokers)
	}

	// Caller mistakes come back as tool errors (or argument validation
	// failures) so the model can correct itself.
	for name, args := range map[string]map[string]any{
		"unknown topic":   {"cluster": "prod", "topic": "nope"},
		"missing topic":   {"cluster": "prod"},
		"unknown cluster": {"cluster": "nope", "topic": "orders"},
	} {
		res, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "kafka_get_topic", Arguments: args})
		if err == nil && !res.IsError {
			t.Errorf("%s: accepted", name)
		}
	}
	for name, args := range map[string]map[string]any{
		"bad sort":        {"cluster": "prod", "sort": "hottest"},
		"limit 0":         {"cluster": "prod", "limit": 0},
		"limit huge":      {"cluster": "prod", "limit": 5000},
		"unknown args":    {"cluster": "prod", "bogus": true},
		"missing cluster": {},
	} {
		res, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "kafka_list_topics", Arguments: args})
		if err == nil && !res.IsError {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "kafka_set_threshold"}); err == nil {
		t.Error("unknown tool accepted")
	}
}

func TestMCPWriteTools(t *testing.T) {
	s, src, st := newTestServer(t)
	cs := mustConnect(t, s, map[string]string{
		identity.Header: phoenixToken(t, identity.ScopeRead, identity.ScopeWrite)})

	// Set a threshold bundle and check the store and the refresh hook.
	res := call(t, cs, "kafka_set_threshold", map[string]any{
		"cluster": "prod", "topic": "audit", "threshold_bytes": 5000, "warn_bytes": 1000,
	})
	if res.IsError {
		t.Fatalf("set: %+v", res.Content)
	}
	var echo map[string]any
	structured(t, res, &echo)
	if echo["cluster"] != "prod" || echo["topic"] != "audit" {
		t.Errorf("echo = %v", echo)
	}
	if echo["threshold_bytes"] != float64(5000) || echo["warn_bytes"] != float64(1000) {
		t.Errorf("echo bundle = %v", echo)
	}
	if _, ok := echo["growth_bytes_per_hour"]; !ok {
		t.Errorf("echo omits growth_bytes_per_hour: %v", echo)
	}
	row, ok := st.row("audit")
	if !ok || row.ThresholdBytes != 5000 || row.WarnBytes == nil || *row.WarnBytes != 1000 || row.GrowthPerHour != nil {
		t.Fatalf("stored row = %+v, ok=%v", row, ok)
	}
	if n := src.refreshCount(); n != 1 {
		t.Errorf("refresh hook called %d times after set, want 1", n)
	}

	// Validation and lookup failures stay tool errors and change nothing.
	for name, args := range map[string]map[string]any{
		"warn not below threshold": {"cluster": "prod", "topic": "audit", "threshold_bytes": 5000, "warn_bytes": 5000},
		"zero threshold":           {"cluster": "prod", "topic": "audit", "threshold_bytes": 0},
		"bad growth":               {"cluster": "prod", "topic": "audit", "threshold_bytes": 5000, "growth_bytes_per_hour": 0},
		"unknown topic":            {"cluster": "prod", "topic": "nope", "threshold_bytes": 5000},
		"unknown cluster":          {"cluster": "nope", "topic": "audit", "threshold_bytes": 5000},
		"slash in topic":           {"cluster": "prod", "topic": "a/b", "threshold_bytes": 5000},
	} {
		res, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "kafka_set_threshold", Arguments: args})
		if err == nil && !res.IsError {
			t.Errorf("%s: accepted", name)
		}
	}
	row, _ = st.row("audit")
	if row.ThresholdBytes != 5000 || *row.WarnBytes != 1000 {
		t.Errorf("rejected calls changed the row: %+v", row)
	}

	// Delete is a round trip, and deleting a missing row is not an error.
	res = call(t, cs, "kafka_delete_threshold", map[string]any{"cluster": "prod", "topic": "audit"})
	if res.IsError {
		t.Fatalf("delete: %+v", res.Content)
	}
	var del map[string]any
	structured(t, res, &del)
	if del["deleted"] != true || del["topic"] != "audit" || del["cluster"] != "prod" {
		t.Errorf("delete echo = %v", del)
	}
	if _, ok := st.row("audit"); ok {
		t.Error("delete left the row behind")
	}
	if n := src.refreshCount(); n != 2 {
		t.Errorf("refresh hook called %d times after delete, want 2", n)
	}
	if res := call(t, cs, "kafka_delete_threshold", map[string]any{"cluster": "prod", "topic": "audit"}); res.IsError {
		t.Errorf("deleting a missing row failed: %+v", res.Content)
	}
	res, err := cs.CallTool(context.Background(), &mcpsdk.CallToolParams{Name: "kafka_delete_threshold",
		Arguments: map[string]any{"cluster": "nope", "topic": "audit"}})
	if err == nil && !res.IsError {
		t.Error("unknown cluster delete accepted")
	}
}

func TestMCPTransportEdges(t *testing.T) {
	s, _, _ := newTestServer(t)
	h := handlerWith(s, testVerifier(t))
	post := func(hdr map[string]string, body string, auth bool) int {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if auth {
			req.Header.Set(identity.Header, phoenixToken(t, identity.ScopeRead))
		}
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr.Code
	}
	ping := `{"jsonrpc":"2.0","id":1,"method":"ping"}`

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/mcp", nil))
	if rr.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d, want 405", rr.Code)
	}
	if code := post(map[string]string{"Origin": "https://evil.example", "Sec-Fetch-Site": "cross-site"}, ping, true); code != http.StatusForbidden {
		t.Errorf("cross-site browser POST: %d, want 403", code)
	}
	if code := post(nil, strings.Repeat(" ", 2<<20)+ping, true); code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized body: %d, want 413", code)
	}
	// The transport, not the auth layer, refuses a request with no principal.
	if code := post(nil, ping, false); code != http.StatusBadRequest {
		t.Errorf("unauthenticated POST: %d, want 400", code)
	}
	if code := post(nil, ping, true); code != http.StatusOK {
		t.Errorf("authenticated ping: %d, want 200", code)
	}
}

func TestMCPRequiresPrincipal(t *testing.T) {
	s, _, _ := newTestServer(t)
	if _, err := connect(t, s, nil); err == nil {
		t.Fatal("unauthenticated MCP connect succeeded")
	}
	// An unverifiable header is not a principal either.
	if _, err := connect(t, s, map[string]string{identity.Header: "garbage"}); err == nil {
		t.Fatal("MCP connect with an invalid identity header succeeded")
	}
	cs := mustConnect(t, s, map[string]string{identity.Header: phoenixToken(t, identity.ScopeRead)})
	if n := toolNames(t, cs); len(n) != 4 {
		t.Fatalf("authenticated caller sees %v", n)
	}
}

// errMCPStore carries driver-level detail that must never reach a tool result.
var errMCPStore = errors.New("driver: dial tcp 10.1.2.3:3306: connection refused")

type mcpFailingScope struct{}

func (mcpFailingScope) Cluster() string                                      { return "prod" }
func (mcpFailingScope) UpsertStates(context.Context, []store.StateRow) error { return nil }
func (mcpFailingScope) States(context.Context) ([]store.StateRow, error)     { return nil, nil }
func (mcpFailingScope) SetThreshold(context.Context, string, int64, *int64, *int64) error {
	return errMCPStore
}
func (mcpFailingScope) DeleteThreshold(context.Context, string) error { return errMCPStore }
func (mcpFailingScope) Thresholds(context.Context) (map[string]store.ThresholdRow, error) {
	return nil, errMCPStore
}

type mcpFailingStore struct{}

func (mcpFailingStore) Scoped(string) store.Scoped    { return mcpFailingScope{} }
func (mcpFailingStore) Migrate(context.Context) error { return nil }
func (mcpFailingStore) Close() error                  { return nil }

// TestMCPWriteToolStoreErrorSanitized: write tools surface the generic
// "store error" marker; driver detail stays in the operator log.
func TestMCPWriteToolStoreErrorSanitized(t *testing.T) {
	svc := &ops.Service{Source: newFakeSource(), Store: mcpFailingStore{}}
	s := New(svc, slog.New(slog.DiscardHandler), testName, testVer)
	cs := mustConnect(t, s, map[string]string{identity.Header: phoenixToken(t, identity.ScopeRead, identity.ScopeWrite)})
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"kafka_set_threshold", map[string]any{"cluster": "prod", "topic": "audit", "threshold_bytes": 5000}},
		{"kafka_delete_threshold", map[string]any{"cluster": "prod", "topic": "audit"}},
	} {
		res := call(t, cs, tc.tool, tc.args)
		if !res.IsError {
			t.Fatalf("%s: expected a tool error, got %+v", tc.tool, res.Content)
		}
		var text string
		for _, c := range res.Content {
			if txt, ok := c.(*mcpsdk.TextContent); ok {
				text += txt.Text
			}
		}
		if !strings.Contains(text, "store error") {
			t.Errorf("%s: error text = %q, want the generic marker", tc.tool, text)
		}
		if strings.Contains(text, "10.1.2.3") || strings.Contains(text, "connection refused") {
			t.Errorf("%s: driver detail leaked into the tool result: %q", tc.tool, text)
		}
	}
}
