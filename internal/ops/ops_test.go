package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/kafka"
	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

// --- fakes ---

// fakeSource is an in-memory ClusterSource: a fixed declaration order plus a
// map of snapshots. It deliberately does NOT implement RefreshThresholds.
type fakeSource struct {
	order []string
	snaps map[string]poller.Snapshot
	stale time.Duration
}

func (f *fakeSource) Clusters() []string { return append([]string(nil), f.order...) }

func (f *fakeSource) Snapshot(id string) (poller.Snapshot, bool) {
	s, ok := f.snaps[id]
	return s, ok
}

func (f *fakeSource) StaleThreshold() time.Duration { return f.stale }

// refreshSource adds the optional refresh hook (poller.Manager has it).
type refreshSource struct {
	*fakeSource
	calls []string
}

func (r *refreshSource) RefreshThresholds(_ context.Context, cluster string) {
	r.calls = append(r.calls, cluster)
}

type setCall struct {
	topic     string
	threshold int64
	warn      *int64
	growth    *int64
}

// fakeScoped is one cluster's in-memory persistence with call recording and
// optional error injection.
type fakeScoped struct {
	cluster string
	rows    map[string]store.ThresholdRow
	setErr  error
	delErr  error
	sets    []setCall
	deletes []string
}

func (f *fakeScoped) Cluster() string { return f.cluster }

func (f *fakeScoped) UpsertStates(context.Context, []store.StateRow) error { return nil }

func (f *fakeScoped) States(context.Context) ([]store.StateRow, error) { return nil, nil }

func (f *fakeScoped) SetThreshold(_ context.Context, topic string, threshold int64, warn, growth *int64) error {
	f.sets = append(f.sets, setCall{topic: topic, threshold: threshold, warn: warn, growth: growth})
	if f.setErr != nil {
		return f.setErr
	}
	f.rows[topic] = store.ThresholdRow{
		Cluster: f.cluster, Topic: topic, ThresholdBytes: threshold,
		WarnBytes: warn, GrowthPerHour: growth,
	}
	return nil
}

func (f *fakeScoped) DeleteThreshold(_ context.Context, topic string) error {
	f.deletes = append(f.deletes, topic)
	if f.delErr != nil {
		return f.delErr
	}
	delete(f.rows, topic) // missing rows are not an error (store contract)
	return nil
}

func (f *fakeScoped) Thresholds(context.Context) (map[string]store.ThresholdRow, error) {
	out := make(map[string]store.ThresholdRow, len(f.rows))
	for k, v := range f.rows {
		out[k] = v
	}
	return out, nil
}

// fakeStore hands out one fakeScoped per cluster, created on first use.
type fakeStore struct {
	scopes map[string]*fakeScoped
}

func newFakeStore() *fakeStore { return &fakeStore{scopes: map[string]*fakeScoped{}} }

func (f *fakeStore) Scoped(cluster string) store.Scoped {
	sc, ok := f.scopes[cluster]
	if !ok {
		sc = &fakeScoped{cluster: cluster, rows: map[string]store.ThresholdRow{}}
		f.scopes[cluster] = sc
	}
	return sc
}

func (f *fakeStore) Migrate(context.Context) error { return nil }
func (f *fakeStore) Close() error                  { return nil }

// --- fixtures ---

func i64(v int64) *int64 { return &v }

// Non-UTC zone on purpose: reports must normalise PolledAt to UTC.
var fixturePolledAt = time.Date(2025, 1, 2, 3, 4, 5, 0, time.FixedZone("cet", 3600))

const fixturePolledAtUTC = "2025-01-02T02:04:05Z"

func fixtureSnapshot() poller.Snapshot {
	return poller.Snapshot{
		Cluster:        "prod",
		ClusterID:      "kid-1",
		ControllerID:   1,
		PolledAt:       fixturePolledAt,
		PollOK:         true,
		StorageError:   "db down",
		SizeIncomplete: true,
		TotalBytes:     900,
		Brokers:        []kafka.BrokerUse{{ID: 1, Host: "b1:9092", Bytes: 900, Partitions: 3}},
		BrokerErrors:   []string{"broker 2: timeout"},
		Topics: []poller.TopicView{{
			Name:             "orders",
			Partitions:       3,
			Replicas:         6,
			StorageBytes:     900,
			LeaderBytes:      450,
			GrowthPerHour:    120,
			PrevBytes:        780,
			UnderRep:         1,
			Stale:            true,
			ThresholdBytes:   i64(1000),
			WarnBytes:        i64(800),
			OverStreak:       2,
			ConfirmedOver:    true,
			GrowthThreshold:  i64(200),
			GrowthStreak:     3,
			GrowthConfirmed:  true,
			HoursToLimit:     i64(4),
			PartitionSkew:    1.5,
			RepStreak:        2,
			ReplicaConfirmed: true,
			Parts: []kafka.PartitionUse{{
				Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1},
				SizeKnown: true, SizeBytes: 450, OffsetLag: 10, UnderRep: true,
			}},
		}},
	}
}

// fixtureTopicJSON is the exact legacy apiTopic wire shape for the fixture.
const fixtureTopicJSON = `{
	"name":"orders","partitions":3,"replicas":6,"storage_bytes":900,"leader_bytes":450,
	"growth_per_hour":120,"prev_bytes":780,"under_replicated_partitions":1,
	"offline_partitions":0,"stale":true,"threshold_bytes":1000,"warn_bytes":800,
	"over_streak":2,"confirmed_over":true,"growth_threshold_bytes_per_hour":200,
	"growth_over_streak":3,"growth_confirmed":true,"hours_to_limit":4,
	"partition_skew_max_over_avg":1.5,"replica_issue_streak":2,"replica_issue_confirmed":true
}`

func newFixtureService() (*Service, *fakeSource, *fakeStore) {
	src := &fakeSource{
		order: []string{"prod"},
		snaps: map[string]poller.Snapshot{"prod": fixtureSnapshot()},
		stale: 90 * time.Second,
	}
	st := newFakeStore()
	svc := &Service{Source: src, Store: st, Now: func() time.Time { return fixturePolledAt }}
	return svc, src, st
}

// assertJSONEq marshals got and compares it field-by-field (via decoded
// maps) against the expected JSON document.
func assertJSONEq(t *testing.T, got any, want string) {
	t.Helper()
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var g, w any
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal got: %v", err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("JSON mismatch:\ngot  %s\nwant %s", raw, want)
	}
}

func topicNames(ts []Topic) []string {
	out := make([]string, 0, len(ts))
	for _, t := range ts {
		out = append(out, t.Name)
	}
	return out
}

// --- wire-shape parity ---

func TestClusterWireParity(t *testing.T) {
	svc, _, _ := newFixtureService()
	got, err := svc.Cluster("prod")
	if err != nil {
		t.Fatalf("Cluster: %v", err)
	}
	want := `{
		"cluster":"prod","cluster_id":"kid-1","controller_id":1,
		"polled_at":"` + fixturePolledAtUTC + `","poll_ok":true,"last_error":"",
		"storage_error":"db down","size_incomplete":true,"metadata_unavailable":false,
		"total_bytes":900,"stale_after_seconds":90,
		"brokers":[{"id":1,"host":"b1:9092","bytes":900,"partitions":3}],
		"broker_errors":["broker 2: timeout"],
		"topics":[` + fixtureTopicJSON + `]
	}`
	assertJSONEq(t, got, want)
}

func TestClusterEmptySnapshotSlices(t *testing.T) {
	svc, src, _ := newFixtureService()
	src.snaps["prod"] = poller.Snapshot{Cluster: "prod", PolledAt: fixturePolledAt}
	got, err := svc.Cluster("prod")
	if err != nil {
		t.Fatalf("Cluster: %v", err)
	}
	if got.Brokers == nil || got.Topics == nil {
		t.Fatalf("Brokers/Topics must be non-nil, got %#v %#v", got.Brokers, got.Topics)
	}
	// Legacy toAPIResponse passed BrokerErrors through as-is: nil -> null.
	assertJSONEq(t, got, `{
		"cluster":"prod","cluster_id":"","controller_id":0,
		"polled_at":"`+fixturePolledAtUTC+`","poll_ok":false,"last_error":"",
		"storage_error":"","size_incomplete":false,"metadata_unavailable":false,
		"total_bytes":0,"stale_after_seconds":90,
		"brokers":[],"broker_errors":null,"topics":[]
	}`)
}

func TestBrokersWireParity(t *testing.T) {
	svc, src, _ := newFixtureService()
	snap := fixtureSnapshot()
	snap.PollOK = false
	snap.LastError = "dial tcp: timeout"
	snap.Brokers = []kafka.BrokerUse{
		{ID: 1, Host: "b1:9092", Bytes: 1, Partitions: 2},
		{ID: 2, Host: "b2:9092", Bytes: 1, Partitions: 2},
		{ID: 3, Host: "b3:9092", Bytes: 1, Partitions: 2},
	}
	snap.SkewConfirmed = true
	snap.SkewStreak = 2
	snap.SkewBrokerID = 2
	snap.SkewSharePct = 61.2
	src.snaps["prod"] = snap

	got, err := svc.Brokers("prod")
	if err != nil {
		t.Fatalf("Brokers: %v", err)
	}
	assertJSONEq(t, got, `{
		"cluster":"prod","cluster_id":"kid-1","polled_at":"`+fixturePolledAtUTC+`",
		"poll_ok":false,"last_error":"dial tcp: timeout","total_broker_bytes":3,
		"brokers":[
			{"id":1,"host":"b1:9092","bytes":1,"partitions":2,"share_pct":33.3},
			{"id":2,"host":"b2:9092","bytes":1,"partitions":2,"share_pct":33.3},
			{"id":3,"host":"b3:9092","bytes":1,"partitions":2,"share_pct":33.3}
		],
		"skew_confirmed":true,"skew_streak":2,"skew_broker_id":2,"skew_share_pct":61.2
	}`)
}

func TestBrokersShareRoundingAndZeroTotal(t *testing.T) {
	tests := []struct {
		name  string
		bytes []int64
		total int64
		share []float64
	}{
		{"two-thirds", []int64{2, 1}, 3, []float64{66.7, 33.3}},
		{"zero total", []int64{0, 0}, 0, []float64{0, 0}},
		{"no brokers", nil, 0, []float64{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, src, _ := newFixtureService()
			snap := fixtureSnapshot()
			snap.Brokers = nil
			for i, b := range tt.bytes {
				snap.Brokers = append(snap.Brokers, kafka.BrokerUse{ID: int32(i + 1), Bytes: b})
			}
			src.snaps["prod"] = snap
			got, err := svc.Brokers("prod")
			if err != nil {
				t.Fatalf("Brokers: %v", err)
			}
			if got.TotalBrokerBytes != tt.total {
				t.Fatalf("total = %d, want %d", got.TotalBrokerBytes, tt.total)
			}
			if got.Brokers == nil || len(got.Brokers) != len(tt.share) {
				t.Fatalf("brokers = %#v, want %d entries (non-nil)", got.Brokers, len(tt.share))
			}
			for i, want := range tt.share {
				if got.Brokers[i].SharePct != want {
					t.Errorf("broker %d share = %v, want %v", i+1, got.Brokers[i].SharePct, want)
				}
			}
		})
	}
}

func TestTopicDetailWireParity(t *testing.T) {
	svc, _, _ := newFixtureService()
	got, err := svc.Topic("prod", "orders")
	if err != nil {
		t.Fatalf("Topic: %v", err)
	}
	assertJSONEq(t, got, `{
		"cluster":"prod",
		"topic":`+fixtureTopicJSON+`,
		"partitions":[{
			"partition":0,"leader":1,"replicas":[1,2],"isr":[1],
			"size_bytes":450,"offset_lag":10,"under_replicated":true,"offline":false
		}]
	}`)
}

func TestTopicDetailDistinguishesMissingAndEmptySizes(t *testing.T) {
	svc, src, _ := newFixtureService()
	snap := src.snaps["prod"]
	snap.Topics[0].SizeIncomplete = true
	snap.Topics[0].Parts = []kafka.PartitionUse{{Partition: 0, SizeKnown: true}, {Partition: 1}}
	src.snaps["prod"] = snap
	detail, err := svc.Topic("prod", "orders")
	if err != nil {
		t.Fatal(err)
	}
	if !detail.Topic.SizeIncomplete || detail.Partitions[0].SizeUnavailable || !detail.Partitions[1].SizeUnavailable {
		t.Fatalf("topic detail lost measurement status: %+v", detail)
	}
}

func TestTopicDetailEmptyPartitions(t *testing.T) {
	svc, src, _ := newFixtureService()
	snap := fixtureSnapshot()
	snap.Topics[0].Parts = nil
	// Unset optional pointers stay null on the wire.
	snap.Topics[0].ThresholdBytes = nil
	snap.Topics[0].WarnBytes = nil
	snap.Topics[0].GrowthThreshold = nil
	snap.Topics[0].HoursToLimit = nil
	src.snaps["prod"] = snap
	got, err := svc.Topic("prod", "orders")
	if err != nil {
		t.Fatalf("Topic: %v", err)
	}
	if got.Partitions == nil {
		t.Fatal("Partitions must be non-nil [] when empty")
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, want := range []string{
		`"partitions":[]`, `"threshold_bytes":null`, `"warn_bytes":null`,
		`"growth_threshold_bytes_per_hour":null`, `"hours_to_limit":null`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("wire missing %s: %s", want, raw)
		}
	}
}

// --- unknown cluster / topic ---

func TestUnknownClusterAndTopic(t *testing.T) {
	svc, _, st := newFixtureService()
	ctx := context.Background()
	if _, err := svc.Cluster("nope"); !errors.Is(err, ErrUnknownCluster) {
		t.Errorf("Cluster(nope) = %v, want ErrUnknownCluster", err)
	}
	if _, err := svc.Brokers("nope"); !errors.Is(err, ErrUnknownCluster) {
		t.Errorf("Brokers(nope) = %v, want ErrUnknownCluster", err)
	}
	if _, err := svc.ListTopics("nope", ListOptions{}); !errors.Is(err, ErrUnknownCluster) {
		t.Errorf("ListTopics(nope) = %v, want ErrUnknownCluster", err)
	}
	if _, err := svc.Topic("nope", "orders"); !errors.Is(err, ErrUnknownCluster) {
		t.Errorf("Topic(nope) = %v, want ErrUnknownCluster", err)
	}
	if _, err := svc.Topic("prod", "ghost"); !errors.Is(err, ErrUnknownTopic) {
		t.Errorf("Topic(ghost) = %v, want ErrUnknownTopic", err)
	}
	if err := svc.SetThreshold(ctx, "nope", ThresholdRequest{Topic: "orders", ThresholdBytes: 10}); !errors.Is(err, ErrUnknownCluster) {
		t.Errorf("SetThreshold(nope) = %v, want ErrUnknownCluster", err)
	}
	if err := svc.DeleteThreshold(ctx, "nope", "orders"); !errors.Is(err, ErrUnknownCluster) {
		t.Errorf("DeleteThreshold(nope) = %v, want ErrUnknownCluster", err)
	}
	if len(st.scopes) != 0 {
		t.Errorf("unknown-cluster writes touched the store: %v", st.scopes)
	}
}

// --- ListTopics: sorts ---

func sortFixtureService() *Service {
	src := &fakeSource{
		order: []string{"prod"},
		snaps: map[string]poller.Snapshot{"prod": {
			Cluster: "prod",
			Topics: []poller.TopicView{
				// Deliberately unsorted input.
				{Name: "gamma", StorageBytes: 300, GrowthPerHour: 50, PartitionSkew: 1.5, HoursToLimit: i64(5)},
				{Name: "alpha", StorageBytes: 100, GrowthPerHour: 10},
				{Name: "delta", StorageBytes: 200, GrowthPerHour: 0, PartitionSkew: 0, HoursToLimit: i64(1)},
				{Name: "beta", StorageBytes: 300, GrowthPerHour: 50, PartitionSkew: 2.0, HoursToLimit: i64(5)},
			},
		}},
		stale: 90 * time.Second,
	}
	return &Service{Source: src, Store: newFakeStore(), Now: func() time.Time { return fixturePolledAt }}
}

func TestListTopicsSorts(t *testing.T) {
	tests := []struct {
		sort string
		want []string
	}{
		{SortName, []string{"alpha", "beta", "delta", "gamma"}},
		{SortSize, []string{"beta", "gamma", "delta", "alpha"}},         // 300 tie -> name
		{SortGrowth, []string{"beta", "gamma", "alpha", "delta"}},       // 50 tie -> name
		{SortSkew, []string{"beta", "gamma", "alpha", "delta"}},         // zeros last, name tie
		{SortHoursToLimit, []string{"delta", "beta", "gamma", "alpha"}}, // asc, nil last
		{"", []string{"beta", "gamma", "delta", "alpha"}},               // default = size
	}
	for _, tt := range tests {
		t.Run("sort="+tt.sort, func(t *testing.T) {
			svc := sortFixtureService()
			got, err := svc.ListTopics("prod", ListOptions{Sort: tt.sort})
			if err != nil {
				t.Fatalf("ListTopics: %v", err)
			}
			if names := topicNames(got.Topics); !reflect.DeepEqual(names, tt.want) {
				t.Fatalf("order = %v, want %v", names, tt.want)
			}
			wantKey := tt.sort
			if wantKey == "" {
				wantKey = SortSize
			}
			if got.Sort != wantKey {
				t.Errorf("Sort = %q, want %q", got.Sort, wantKey)
			}
			if got.Total != 4 || got.Truncated {
				t.Errorf("Total/Truncated = %d/%v, want 4/false", got.Total, got.Truncated)
			}
		})
	}
}

func TestListTopicsBadSort(t *testing.T) {
	svc := sortFixtureService()
	_, err := svc.ListTopics("prod", ListOptions{Sort: "bogus"})
	if !errors.Is(err, ErrBadSort) {
		t.Fatalf("err = %v, want ErrBadSort", err)
	}
	want := "sort must be one of name, size, growth, skew, hours_to_limit"
	if err.Error() != want {
		t.Errorf("message = %q, want %q", err.Error(), want)
	}
}

// --- ListTopics: filters ---

func filterFixtureService() *Service {
	src := &fakeSource{
		order: []string{"prod"},
		snaps: map[string]poller.Snapshot{"prod": {
			Cluster: "prod",
			Topics: []poller.TopicView{
				// All sizes 0 so the default size sort falls back to name.
				{Name: "logs.a", ConfirmedOver: true, GrowthConfirmed: true, UnderRep: 1, Stale: true},
				{Name: "logs.b", ConfirmedOver: true, Offline: 2},
				{Name: "metrics.a", GrowthConfirmed: true, ReplicaConfirmed: true},
				{Name: "other"},
			},
		}},
		stale: 90 * time.Second,
	}
	return &Service{Source: src, Store: newFakeStore(), Now: func() time.Time { return fixturePolledAt }}
}

func TestListTopicsFilters(t *testing.T) {
	tests := []struct {
		name string
		o    ListOptions
		want []string
	}{
		{"none", ListOptions{}, []string{"logs.a", "logs.b", "metrics.a", "other"}},
		{"prefix", ListOptions{Prefix: "logs."}, []string{"logs.a", "logs.b"}},
		{"prefix miss", ListOptions{Prefix: "zzz"}, []string{}},
		{"confirmed over", ListOptions{ConfirmedOverOnly: true}, []string{"logs.a", "logs.b"}},
		{"growth confirmed", ListOptions{GrowthConfirmedOnly: true}, []string{"logs.a", "metrics.a"}},
		{"replica issue", ListOptions{ReplicaIssueOnly: true}, []string{"logs.a", "logs.b", "metrics.a"}},
		{"stale", ListOptions{StaleOnly: true}, []string{"logs.a"}},
		{"AND combine", ListOptions{
			Prefix: "logs.", ConfirmedOverOnly: true, GrowthConfirmedOnly: true,
			ReplicaIssueOnly: true, StaleOnly: true,
		}, []string{"logs.a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := filterFixtureService()
			got, err := svc.ListTopics("prod", tt.o)
			if err != nil {
				t.Fatalf("ListTopics: %v", err)
			}
			if names := topicNames(got.Topics); !reflect.DeepEqual(names, tt.want) {
				t.Fatalf("topics = %v, want %v", names, tt.want)
			}
			if got.Topics == nil {
				t.Fatal("Topics must be non-nil")
			}
			if got.Total != len(tt.want) {
				t.Errorf("Total = %d, want %d", got.Total, len(tt.want))
			}
		})
	}
}

// --- ListTopics: limit / total / truncated ---

func limitFixtureService(n int) *Service {
	topics := make([]poller.TopicView, 0, n)
	for i := 0; i < n; i++ {
		topics = append(topics, poller.TopicView{
			Name: fmt.Sprintf("t%02d", i), StorageBytes: int64(1000 - i),
		})
	}
	src := &fakeSource{
		order: []string{"prod"},
		snaps: map[string]poller.Snapshot{"prod": {Cluster: "prod", Topics: topics}},
		stale: 90 * time.Second,
	}
	return &Service{Source: src, Store: newFakeStore(), Now: func() time.Time { return fixturePolledAt }}
}

func TestListTopicsLimit(t *testing.T) {
	t.Run("truncated", func(t *testing.T) {
		svc := limitFixtureService(5)
		got, err := svc.ListTopics("prod", ListOptions{Limit: 2})
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if names := topicNames(got.Topics); !reflect.DeepEqual(names, []string{"t00", "t01"}) {
			t.Fatalf("topics = %v", names)
		}
		if got.Total != 5 || !got.Truncated {
			t.Errorf("Total/Truncated = %d/%v, want 5/true", got.Total, got.Truncated)
		}
	})
	t.Run("exact limit not truncated", func(t *testing.T) {
		svc := limitFixtureService(5)
		got, err := svc.ListTopics("prod", ListOptions{Limit: 5})
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if got.Total != 5 || got.Truncated || len(got.Topics) != 5 {
			t.Errorf("Total/Truncated/len = %d/%v/%d, want 5/false/5", got.Total, got.Truncated, len(got.Topics))
		}
	})
	t.Run("default limit", func(t *testing.T) {
		svc := limitFixtureService(60)
		got, err := svc.ListTopics("prod", ListOptions{})
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if len(got.Topics) != DefaultListLimit || got.Total != 60 || !got.Truncated {
			t.Errorf("len/Total/Truncated = %d/%d/%v, want 50/60/true", len(got.Topics), got.Total, got.Truncated)
		}
	})
	t.Run("max limit ok", func(t *testing.T) {
		svc := limitFixtureService(1)
		if _, err := svc.ListTopics("prod", ListOptions{Limit: MaxListLimit}); err != nil {
			t.Fatalf("Limit=MaxListLimit: %v", err)
		}
	})
	t.Run("bad limits", func(t *testing.T) {
		for _, limit := range []int{-1, MaxListLimit + 1} {
			svc := limitFixtureService(1)
			_, err := svc.ListTopics("prod", ListOptions{Limit: limit})
			if !errors.Is(err, ErrValidation) {
				t.Errorf("Limit=%d err = %v, want ErrValidation", limit, err)
			}
		}
	})
	t.Run("total after filters before limit", func(t *testing.T) {
		svc := filterFixtureService()
		got, err := svc.ListTopics("prod", ListOptions{Prefix: "logs.", Limit: 1})
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if got.Total != 2 || !got.Truncated || len(got.Topics) != 1 {
			t.Errorf("Total/Truncated/len = %d/%v/%d, want 2/true/1", got.Total, got.Truncated, len(got.Topics))
		}
	})
}

// --- SetThreshold validation ---

func TestSetThresholdValidation(t *testing.T) {
	tests := []struct {
		name string
		req  ThresholdRequest
		msg  string // legacy message, wrapped with "validation: "
	}{
		{"empty topic", ThresholdRequest{Topic: "", ThresholdBytes: 10}, "topic name must be 1-249 characters"},
		{"long topic", ThresholdRequest{Topic: strings.Repeat("a", 250), ThresholdBytes: 10}, "topic name must be 1-249 characters"},
		{"space", ThresholdRequest{Topic: "a b", ThresholdBytes: 10}, "topic name must not contain whitespace or '/'"},
		{"tab", ThresholdRequest{Topic: "a\tb", ThresholdBytes: 10}, "topic name must not contain whitespace or '/'"},
		{"newline", ThresholdRequest{Topic: "a\nb", ThresholdBytes: 10}, "topic name must not contain whitespace or '/'"},
		{"slash", ThresholdRequest{Topic: "a/b", ThresholdBytes: 10}, "topic name must not contain whitespace or '/'"},
		{"zero threshold", ThresholdRequest{Topic: "orders", ThresholdBytes: 0}, "threshold_bytes must be a positive integer"},
		{"negative threshold", ThresholdRequest{Topic: "orders", ThresholdBytes: -1}, "threshold_bytes must be a positive integer"},
		{"huge threshold", ThresholdRequest{Topic: "orders", ThresholdBytes: 1<<62 + 1}, "threshold_bytes must be a positive integer"},
		{"zero warn", ThresholdRequest{Topic: "orders", ThresholdBytes: 100, WarnBytes: i64(0)}, "warn_bytes must be positive and below threshold_bytes"},
		{"negative warn", ThresholdRequest{Topic: "orders", ThresholdBytes: 100, WarnBytes: i64(-5)}, "warn_bytes must be positive and below threshold_bytes"},
		{"warn equals threshold", ThresholdRequest{Topic: "orders", ThresholdBytes: 100, WarnBytes: i64(100)}, "warn_bytes must be positive and below threshold_bytes"},
		{"warn above threshold", ThresholdRequest{Topic: "orders", ThresholdBytes: 100, WarnBytes: i64(101)}, "warn_bytes must be positive and below threshold_bytes"},
		{"zero growth", ThresholdRequest{Topic: "orders", ThresholdBytes: 100, GrowthPerHour: i64(0)}, "growth_bytes_per_hour must be a positive integer"},
		{"negative growth", ThresholdRequest{Topic: "orders", ThresholdBytes: 100, GrowthPerHour: i64(-5)}, "growth_bytes_per_hour must be a positive integer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, _, st := newFixtureService()
			err := svc.SetThreshold(context.Background(), "prod", tt.req)
			if !errors.Is(err, ErrValidation) {
				t.Fatalf("err = %v, want ErrValidation", err)
			}
			if err.Error() != "validation: "+tt.msg {
				t.Errorf("message = %q, want %q", err.Error(), "validation: "+tt.msg)
			}
			if len(st.scopes) != 0 {
				t.Errorf("invalid request touched the store")
			}
		})
	}
}

func TestSetThresholdValid(t *testing.T) {
	longName := strings.Repeat("a", 249)
	tests := []struct {
		name string
		req  ThresholdRequest
	}{
		{"full bundle", ThresholdRequest{Topic: "orders", ThresholdBytes: 1000, WarnBytes: i64(800), GrowthPerHour: i64(200)}},
		{"threshold only", ThresholdRequest{Topic: "orders", ThresholdBytes: 1000}},
		{"max threshold", ThresholdRequest{Topic: "orders", ThresholdBytes: 1 << 62}},
		{"249-char name", ThresholdRequest{Topic: longName, ThresholdBytes: 10}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, src, st := newFixtureService()
			snap := src.snaps["prod"]
			snap.Topics = append(snap.Topics, poller.TopicView{Name: longName})
			src.snaps["prod"] = snap
			if err := svc.SetThreshold(context.Background(), "prod", tt.req); err != nil {
				t.Fatalf("SetThreshold: %v", err)
			}
			sc := st.scopes["prod"]
			if sc == nil || len(sc.sets) != 1 {
				t.Fatalf("store sets = %#v, want exactly one", sc)
			}
			got := sc.sets[0]
			want := setCall{topic: tt.req.Topic, threshold: tt.req.ThresholdBytes, warn: tt.req.WarnBytes, growth: tt.req.GrowthPerHour}
			if got.topic != want.topic || got.threshold != want.threshold ||
				!reflect.DeepEqual(got.warn, want.warn) || !reflect.DeepEqual(got.growth, want.growth) {
				t.Errorf("store call = %+v, want %+v", got, want)
			}
		})
	}
}

func TestSetThresholdUnknownTopicGuard(t *testing.T) {
	svc, _, st := newFixtureService()
	err := svc.SetThreshold(context.Background(), "prod", ThresholdRequest{Topic: "ghost", ThresholdBytes: 10})
	if !errors.Is(err, ErrUnknownTopic) {
		t.Fatalf("err = %v, want ErrUnknownTopic", err)
	}
	if len(st.scopes) != 0 {
		t.Error("unknown-topic write touched the store")
	}
}

func TestSetThresholdStoreError(t *testing.T) {
	svc, src, st := newFixtureService()
	boom := errors.New("boom")
	rs := &refreshSource{fakeSource: src}
	svc.Source = rs
	st.Scoped("prod").(*fakeScoped).setErr = boom
	err := svc.SetThreshold(context.Background(), "prod", ThresholdRequest{Topic: "orders", ThresholdBytes: 10})
	if !errors.Is(err, ErrStore) || !errors.Is(err, boom) {
		t.Fatalf("err = %v, want ErrStore wrapping boom", err)
	}
	if len(rs.calls) != 0 {
		t.Errorf("refresh called after failed write: %v", rs.calls)
	}
}

// --- refresh hook ---

func TestRefreshHookCalledOnSuccess(t *testing.T) {
	svc, src, _ := newFixtureService()
	rs := &refreshSource{fakeSource: src}
	svc.Source = rs
	ctx := context.Background()
	if err := svc.SetThreshold(ctx, "prod", ThresholdRequest{Topic: "orders", ThresholdBytes: 10}); err != nil {
		t.Fatalf("SetThreshold: %v", err)
	}
	if err := svc.DeleteThreshold(ctx, "prod", "orders"); err != nil {
		t.Fatalf("DeleteThreshold: %v", err)
	}
	if !reflect.DeepEqual(rs.calls, []string{"prod", "prod"}) {
		t.Fatalf("refresh calls = %v, want [prod prod]", rs.calls)
	}
}

func TestWritesWorkWithoutRefreshHook(t *testing.T) {
	svc, _, _ := newFixtureService() // fakeSource has no RefreshThresholds
	ctx := context.Background()
	if err := svc.SetThreshold(ctx, "prod", ThresholdRequest{Topic: "orders", ThresholdBytes: 10}); err != nil {
		t.Fatalf("SetThreshold: %v", err)
	}
	if err := svc.DeleteThreshold(ctx, "prod", "orders"); err != nil {
		t.Fatalf("DeleteThreshold: %v", err)
	}
}

// --- DeleteThreshold ---

func TestDeleteThresholdMissingRowOK(t *testing.T) {
	svc, _, st := newFixtureService()
	if err := svc.DeleteThreshold(context.Background(), "prod", "never-set"); err != nil {
		t.Fatalf("DeleteThreshold(missing) = %v, want nil", err)
	}
	sc := st.scopes["prod"]
	if sc == nil || !reflect.DeepEqual(sc.deletes, []string{"never-set"}) {
		t.Fatalf("deletes = %#v, want [never-set]", sc)
	}
}

func TestDeleteThresholdRoundTrip(t *testing.T) {
	svc, _, st := newFixtureService()
	ctx := context.Background()
	if err := svc.SetThreshold(ctx, "prod", ThresholdRequest{Topic: "orders", ThresholdBytes: 10}); err != nil {
		t.Fatalf("SetThreshold: %v", err)
	}
	if err := svc.DeleteThreshold(ctx, "prod", "orders"); err != nil {
		t.Fatalf("DeleteThreshold: %v", err)
	}
	if rows := st.scopes["prod"].rows; len(rows) != 0 {
		t.Fatalf("rows after delete = %#v, want empty", rows)
	}
}

func TestDeleteThresholdStoreError(t *testing.T) {
	svc, src, st := newFixtureService()
	boom := errors.New("boom")
	rs := &refreshSource{fakeSource: src}
	svc.Source = rs
	st.Scoped("prod").(*fakeScoped).delErr = boom
	err := svc.DeleteThreshold(context.Background(), "prod", "orders")
	if !errors.Is(err, ErrStore) || !errors.Is(err, boom) {
		t.Fatalf("err = %v, want ErrStore wrapping boom", err)
	}
	if len(rs.calls) != 0 {
		t.Errorf("refresh called after failed delete: %v", rs.calls)
	}
}

// --- ListClusters ---

func TestListClusters(t *testing.T) {
	snap := fixtureSnapshot()
	snap.SkewConfirmed = true
	snap.Topics = append(snap.Topics, poller.TopicView{Name: "quiet"}) // no flags
	src := &fakeSource{
		order: []string{"prod", "staging", "fresh"},
		snaps: map[string]poller.Snapshot{
			"prod":    snap,
			"staging": {Cluster: "staging", ClusterID: "kid-2", PolledAt: fixturePolledAt, PollOK: true},
		},
		stale: 90 * time.Second,
	}
	svc := &Service{Source: src, Store: newFakeStore(), Now: func() time.Time { return fixturePolledAt }}
	got := svc.ListClusters()
	if got.StaleAfterSeconds != 90 {
		t.Errorf("StaleAfterSeconds = %d, want 90", got.StaleAfterSeconds)
	}
	wantOrder := []string{"prod", "staging", "fresh"}
	if len(got.Clusters) != 3 {
		t.Fatalf("clusters = %#v, want 3", got.Clusters)
	}
	for i, want := range wantOrder {
		if got.Clusters[i].Cluster != want {
			t.Errorf("cluster[%d] = %q, want %q (declaration order)", i, got.Clusters[i].Cluster, want)
		}
	}
	prod := got.Clusters[0]
	if prod.ClusterID != "kid-1" || !prod.PollOK || prod.TotalBytes != 900 ||
		prod.Topics != 2 || prod.ConfirmedOver != 1 || prod.GrowthConfirmed != 1 ||
		prod.ReplicaConfirmed != 1 || !prod.SkewConfirmed ||
		!prod.SizeIncomplete || prod.StorageError != "db down" {
		t.Errorf("prod summary = %+v", prod)
	}
	if !prod.PolledAt.Equal(fixturePolledAt.UTC()) || prod.PolledAt.Location() != time.UTC {
		t.Errorf("prod PolledAt = %v, want UTC", prod.PolledAt)
	}
	fresh := got.Clusters[2]
	if fresh.PollOK || !fresh.PolledAt.IsZero() || fresh.Topics != 0 || fresh.ClusterID != "" {
		t.Errorf("never-polled summary = %+v, want zero values with PollOK=false", fresh)
	}
	raw, err := json.Marshal(fresh)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"polled_at":"0001-01-01T00:00:00Z"`) {
		t.Errorf("never-polled wire = %s", raw)
	}
}

func TestListClustersEmpty(t *testing.T) {
	svc := &Service{Source: &fakeSource{stale: 90 * time.Second}, Store: newFakeStore()}
	got := svc.ListClusters()
	if got.Clusters == nil {
		t.Fatal("Clusters must be non-nil")
	}
	assertJSONEq(t, got, `{"clusters":[],"stale_after_seconds":90}`)
}
