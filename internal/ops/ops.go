// Package ops is the single read/write surface behind every programmatic
// entry point: the legacy /api/* JSON handlers, the versioned /api/v1 REST
// API and the MCP tools all build their answers here, so the wire shapes
// cannot drift apart.
//
// Reads are served from the poller.Manager's per-cluster snapshots; nothing
// here talks to Kafka directly. Writes are limited to operator-set threshold
// bundles persisted through store.Store, guarded by the same validation the
// legacy dashboard API always applied.
package ops

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/poller"
	"github.com/fiztoz/kafka-phoenix-ext/internal/store"
)

var (
	// ErrUnknownCluster reports a cluster id that is not configured.
	ErrUnknownCluster = errors.New("unknown cluster")
	// ErrUnknownTopic reports a topic the poller has not observed.
	ErrUnknownTopic = errors.New("unknown topic")
	// ErrBadSort reports an unknown sort key.
	ErrBadSort = errors.New("sort must be one of " + strings.Join(SortKeys, ", "))
	// ErrValidation marks a rejected write request; wrap with
	// fmt.Errorf("%w: ...", ErrValidation).
	ErrValidation = errors.New("validation")
	// ErrStore wraps an underlying persistence failure.
	ErrStore = errors.New("store error")
)

// ClusterSource is what ops reads from the poller (poller.Manager implements
// it). Snapshot's bool is false for an unknown cluster id.
type ClusterSource interface {
	Clusters() []string
	Snapshot(cluster string) (poller.Snapshot, bool)
	StaleThreshold() time.Duration
}

// Service answers read and threshold-write operations across every
// configured cluster.
type Service struct {
	Source ClusterSource
	Store  store.Store
	// Now is injectable for tests; nil means time.Now.
	Now func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// Topic is one topic on the wire (legacy apiTopic shape; tags frozen).
type Topic struct {
	Name           string `json:"name"`
	Partitions     int    `json:"partitions"`
	Replicas       int    `json:"replicas"`
	StorageBytes   int64  `json:"storage_bytes"`
	SizeIncomplete bool   `json:"size_incomplete,omitempty"`
	LeaderBytes    int64  `json:"leader_bytes"`
	GrowthPerHour  int64  `json:"growth_per_hour"`
	PrevBytes      int64  `json:"prev_bytes"`
	UnderRep       int    `json:"under_replicated_partitions"`
	Offline        int    `json:"offline_partitions"`
	Stale          bool   `json:"stale"`
	ThresholdBytes *int64 `json:"threshold_bytes"`
	WarnBytes      *int64 `json:"warn_bytes"`
	OverStreak     int    `json:"over_streak"`
	ConfirmedOver  bool   `json:"confirmed_over"`

	GrowthThreshold  *int64  `json:"growth_threshold_bytes_per_hour"`
	GrowthStreak     int     `json:"growth_over_streak"`
	GrowthConfirmed  bool    `json:"growth_confirmed"`
	HoursToLimit     *int64  `json:"hours_to_limit"`
	PartitionSkew    float64 `json:"partition_skew_max_over_avg"`
	RepStreak        int     `json:"replica_issue_streak"`
	ReplicaConfirmed bool    `json:"replica_issue_confirmed"`
}

// Partition is one partition on the wire (legacy apiPartition shape).
type Partition struct {
	Partition       int32   `json:"partition"`
	Leader          int32   `json:"leader"`
	Replicas        []int32 `json:"replicas"`
	ISR             []int32 `json:"isr"`
	SizeBytes       int64   `json:"size_bytes"`
	OffsetLag       int64   `json:"offset_lag"`
	SizeUnavailable bool    `json:"size_unavailable,omitempty"`
	UnderRep        bool    `json:"under_replicated"`
	Offline         bool    `json:"offline"`
}

// Broker is one broker's storage totals (legacy apiBroker shape).
type Broker struct {
	ID         int32  `json:"id"`
	Host       string `json:"host"`
	Bytes      int64  `json:"bytes"`
	Partitions int    `json:"partitions"`
}

// BrokerShare extends Broker with its share of broker-reported bytes
// (legacy apiBrokerShare shape).
type BrokerShare struct {
	Broker
	SharePct float64 `json:"share_pct"`
}

// ClusterReport is the full single-cluster view (legacy apiResponse shape).
type ClusterReport struct {
	Cluster             string    `json:"cluster"`
	ClusterID           string    `json:"cluster_id"`
	ControllerID        int32     `json:"controller_id"`
	PolledAt            time.Time `json:"polled_at"`
	PollOK              bool      `json:"poll_ok"`
	LastError           string    `json:"last_error"`
	StorageError        string    `json:"storage_error"`
	SizeIncomplete      bool      `json:"size_incomplete"`
	MetadataUnavailable bool      `json:"metadata_unavailable"`
	TotalBytes          int64     `json:"total_bytes"`
	StaleAfterSeconds   int64     `json:"stale_after_seconds"`
	Brokers             []Broker  `json:"brokers"`
	BrokerErrors        []string  `json:"broker_errors"`
	Topics              []Topic   `json:"topics"`
}

// BrokersReport is the per-broker storage view (legacy apiBrokersResponse
// shape).
type BrokersReport struct {
	Cluster          string        `json:"cluster"`
	ClusterID        string        `json:"cluster_id"`
	PolledAt         time.Time     `json:"polled_at"`
	PollOK           bool          `json:"poll_ok"`
	LastError        string        `json:"last_error"`
	TotalBrokerBytes int64         `json:"total_broker_bytes"`
	Brokers          []BrokerShare `json:"brokers"`
	SkewConfirmed    bool          `json:"skew_confirmed"`
	SkewStreak       int           `json:"skew_streak"`
	SkewBrokerID     int32         `json:"skew_broker_id"`
	SkewSharePct     float64       `json:"skew_share_pct"`
}

// TopicDetail is one topic plus its per-partition sizes/leaders/ISR
// (legacy handleAPITopic map shape). Partitions is non-nil, [] when empty.
type TopicDetail struct {
	Cluster    string      `json:"cluster"`
	Topic      Topic       `json:"topic"`
	Partitions []Partition `json:"partitions"`
}

// ClusterSummary is one cluster's roll-up for the multi-cluster overview.
type ClusterSummary struct {
	Cluster             string    `json:"cluster"`
	ClusterID           string    `json:"cluster_id"`
	PolledAt            time.Time `json:"polled_at"`
	PollOK              bool      `json:"poll_ok"`
	LastError           string    `json:"last_error"`
	StorageError        string    `json:"storage_error"`
	SizeIncomplete      bool      `json:"size_incomplete"`
	MetadataUnavailable bool      `json:"metadata_unavailable"`
	TotalBytes          int64     `json:"total_bytes"`
	Topics              int       `json:"topics"`
	ConfirmedOver       int       `json:"confirmed_over"`    // topics ConfirmedOver
	GrowthConfirmed     int       `json:"growth_confirmed"`  // topics GrowthConfirmed
	ReplicaConfirmed    int       `json:"replica_confirmed"` // topics ReplicaConfirmed
	SkewConfirmed       bool      `json:"skew_confirmed"`
}

// ClustersReport is the multi-cluster overview, in declaration order.
type ClustersReport struct {
	Clusters          []ClusterSummary `json:"clusters"`
	StaleAfterSeconds int64            `json:"stale_after_seconds"`
}

// Sort keys accepted by ListTopics.
const (
	SortName         = "name"           // ascending
	SortSize         = "size"           // storage_bytes descending (DEFAULT)
	SortGrowth       = "growth"         // growth_per_hour descending
	SortSkew         = "skew"           // partition_skew descending, 0/unknown last
	SortHoursToLimit = "hours_to_limit" // ascending (most urgent first), nil last
)

// SortKeys lists every accepted sort key, for validation and schemas.
var SortKeys = []string{SortName, SortSize, SortGrowth, SortSkew, SortHoursToLimit}

// MaxListLimit caps one ListTopics page.
const MaxListLimit = 1000

// DefaultListLimit is the page size when ListOptions.Limit is 0.
const DefaultListLimit = 50

// ListOptions filters and orders ListTopics. The zero value lists the
// biggest topics first (SortSize) up to DefaultListLimit. Filters
// AND-combine.
type ListOptions struct {
	Sort                string
	Prefix              string
	ConfirmedOverOnly   bool
	GrowthConfirmedOnly bool
	ReplicaIssueOnly    bool // ReplicaConfirmed || UnderRep>0 || Offline>0
	StaleOnly           bool
	Limit               int // 0 = DefaultListLimit; validate 1..MaxListLimit
}

// TopicList is one ListTopics answer.
type TopicList struct {
	Cluster string `json:"cluster"`
	Sort    string `json:"sort"`
	// Total counts matches after filters and before Limit, so a caller can
	// tell a short page from a truncated one.
	Total     int     `json:"total"`
	Truncated bool    `json:"truncated"`
	Topics    []Topic `json:"topics"`
}

// ThresholdRequest is one operator-set threshold bundle (legacy
// thresholdRequest shape; tags frozen).
type ThresholdRequest struct {
	Topic          string `json:"topic"`
	ThresholdBytes int64  `json:"threshold_bytes"`
	WarnBytes      *int64 `json:"warn_bytes"`
	GrowthPerHour  *int64 `json:"growth_bytes_per_hour"`
}

// ListClusters returns one summary per configured cluster in declaration
// order. A cluster with no snapshot yet still appears (PollOK=false, zero
// PolledAt, Topics 0).
func (s *Service) ListClusters() ClustersReport {
	ids := s.Source.Clusters()
	out := ClustersReport{
		Clusters:          make([]ClusterSummary, 0, len(ids)),
		StaleAfterSeconds: int64(s.Source.StaleThreshold().Seconds()),
	}
	for _, id := range ids {
		sum := ClusterSummary{Cluster: id}
		if snap, ok := s.Source.Snapshot(id); ok {
			sum.ClusterID = snap.ClusterID
			sum.PolledAt = snap.PolledAt.UTC()
			sum.PollOK = snap.PollOK
			sum.LastError = snap.LastError
			sum.StorageError = snap.StorageError
			sum.SizeIncomplete = snap.SizeIncomplete
			sum.MetadataUnavailable = snap.MetadataUnavailable
			sum.TotalBytes = snap.TotalBytes
			sum.Topics = len(snap.Topics)
			sum.SkewConfirmed = snap.SkewConfirmed
			for _, t := range snap.Topics {
				if t.ConfirmedOver {
					sum.ConfirmedOver++
				}
				if t.GrowthConfirmed {
					sum.GrowthConfirmed++
				}
				if t.ReplicaConfirmed {
					sum.ReplicaConfirmed++
				}
			}
		}
		out.Clusters = append(out.Clusters, sum)
	}
	return out
}

// Cluster returns the full single-cluster report (exact port of the legacy
// toAPIResponse: UTC PolledAt, non-nil Brokers/Topics, all snapshot flags).
func (s *Service) Cluster(id string) (ClusterReport, error) {
	snap, ok := s.Source.Snapshot(id)
	if !ok {
		return ClusterReport{}, ErrUnknownCluster
	}
	return s.clusterReport(snap), nil
}

func (s *Service) clusterReport(snap poller.Snapshot) ClusterReport {
	resp := ClusterReport{
		Cluster:             snap.Cluster,
		ClusterID:           snap.ClusterID,
		ControllerID:        snap.ControllerID,
		PolledAt:            snap.PolledAt.UTC(),
		PollOK:              snap.PollOK,
		LastError:           snap.LastError,
		StorageError:        snap.StorageError,
		SizeIncomplete:      snap.SizeIncomplete,
		MetadataUnavailable: snap.MetadataUnavailable,
		TotalBytes:          snap.TotalBytes,
		StaleAfterSeconds:   int64(s.Source.StaleThreshold().Seconds()),
		Brokers:             make([]Broker, 0, len(snap.Brokers)),
		BrokerErrors:        snap.BrokerErrors,
		Topics:              make([]Topic, 0, len(snap.Topics)),
	}
	for _, b := range snap.Brokers {
		resp.Brokers = append(resp.Brokers, Broker{
			ID: b.ID, Host: b.Host, Bytes: b.Bytes, Partitions: b.Partitions,
		})
	}
	for _, t := range snap.Topics {
		resp.Topics = append(resp.Topics, toTopic(t))
	}
	return resp
}

func toTopic(t poller.TopicView) Topic {
	return Topic{
		Name:           t.Name,
		Partitions:     t.Partitions,
		Replicas:       t.Replicas,
		StorageBytes:   t.StorageBytes,
		SizeIncomplete: t.SizeIncomplete,
		LeaderBytes:    t.LeaderBytes,
		GrowthPerHour:  t.GrowthPerHour,
		PrevBytes:      t.PrevBytes,
		UnderRep:       t.UnderRep,
		Offline:        t.Offline,
		Stale:          t.Stale,
		ThresholdBytes: t.ThresholdBytes,
		WarnBytes:      t.WarnBytes,
		OverStreak:     t.OverStreak,
		ConfirmedOver:  t.ConfirmedOver,

		GrowthThreshold:  t.GrowthThreshold,
		GrowthStreak:     t.GrowthStreak,
		GrowthConfirmed:  t.GrowthConfirmed,
		HoursToLimit:     t.HoursToLimit,
		PartitionSkew:    t.PartitionSkew,
		RepStreak:        t.RepStreak,
		ReplicaConfirmed: t.ReplicaConfirmed,
	}
}

// Topic returns one topic plus its per-partition detail. Unknown cluster is
// ErrUnknownCluster; a topic the poller has not observed is ErrUnknownTopic.
func (s *Service) Topic(cluster, name string) (TopicDetail, error) {
	snap, ok := s.Source.Snapshot(cluster)
	if !ok {
		return TopicDetail{}, ErrUnknownCluster
	}
	for _, t := range snap.Topics {
		if t.Name != name {
			continue
		}
		parts := make([]Partition, 0, len(t.Parts))
		for _, p := range t.Parts {
			parts = append(parts, Partition{
				Partition:       p.Partition,
				Leader:          p.Leader,
				Replicas:        p.Replicas,
				ISR:             p.ISR,
				SizeBytes:       p.SizeBytes,
				OffsetLag:       p.OffsetLag,
				SizeUnavailable: !p.SizeKnown,
				UnderRep:        p.UnderRep,
				Offline:         p.Offline,
			})
		}
		return TopicDetail{
			Cluster:    snap.Cluster,
			Topic:      toTopic(t),
			Partitions: parts,
		}, nil
	}
	return TopicDetail{}, ErrUnknownTopic
}

// Brokers returns the per-broker storage view (exact port of the legacy
// handleAPIBrokers: share = bytes/total*100 rounded to 0.1; total==0 -> 0).
func (s *Service) Brokers(cluster string) (BrokersReport, error) {
	snap, ok := s.Source.Snapshot(cluster)
	if !ok {
		return BrokersReport{}, ErrUnknownCluster
	}
	var total int64
	for _, b := range snap.Brokers {
		total += b.Bytes
	}
	resp := BrokersReport{
		Cluster:          snap.Cluster,
		ClusterID:        snap.ClusterID,
		PolledAt:         snap.PolledAt.UTC(),
		PollOK:           snap.PollOK,
		LastError:        snap.LastError,
		TotalBrokerBytes: total,
		Brokers:          make([]BrokerShare, 0, len(snap.Brokers)),
		SkewConfirmed:    snap.SkewConfirmed,
		SkewStreak:       snap.SkewStreak,
		SkewBrokerID:     snap.SkewBrokerID,
		SkewSharePct:     snap.SkewSharePct,
	}
	for _, b := range snap.Brokers {
		share := 0.0
		if total > 0 {
			share = float64(b.Bytes) / float64(total) * 100
		}
		resp.Brokers = append(resp.Brokers, BrokerShare{
			Broker:   Broker{ID: b.ID, Host: b.Host, Bytes: b.Bytes, Partitions: b.Partitions},
			SharePct: math.Round(share*10) / 10,
		})
	}
	return resp, nil
}

// ListTopics returns the topics matching o. Numeric sorts break ties by
// name; unknown values (skew 0, hours nil) sort last for skew/hours_to_limit.
// Filters AND-combine. Total counts the filtered set before Limit.
func (s *Service) ListTopics(cluster string, o ListOptions) (TopicList, error) {
	key := o.Sort
	if key == "" {
		key = SortSize
	}
	less, ok := sorters[key]
	if !ok {
		return TopicList{}, ErrBadSort
	}
	limit := o.Limit
	if limit == 0 {
		limit = DefaultListLimit
	}
	if limit < 1 || limit > MaxListLimit {
		return TopicList{}, fmt.Errorf("%w: limit must be between 1 and %d", ErrValidation, MaxListLimit)
	}
	snap, ok := s.Source.Snapshot(cluster)
	if !ok {
		return TopicList{}, ErrUnknownCluster
	}
	out := TopicList{
		Cluster: snap.Cluster,
		Sort:    key,
		Topics:  make([]Topic, 0, len(snap.Topics)),
	}
	for _, t := range snap.Topics {
		if o.Prefix != "" && !strings.HasPrefix(t.Name, o.Prefix) {
			continue
		}
		if o.ConfirmedOverOnly && !t.ConfirmedOver {
			continue
		}
		if o.GrowthConfirmedOnly && !t.GrowthConfirmed {
			continue
		}
		if o.ReplicaIssueOnly && !(t.ReplicaConfirmed || t.UnderRep > 0 || t.Offline > 0) {
			continue
		}
		if o.StaleOnly && !t.Stale {
			continue
		}
		out.Topics = append(out.Topics, toTopic(t))
	}
	sort.SliceStable(out.Topics, func(i, j int) bool {
		a, b := out.Topics[i], out.Topics[j]
		if c := less(a, b); c != 0 {
			return c < 0
		}
		return a.Name < b.Name
	})
	out.Total = len(out.Topics)
	if len(out.Topics) > limit {
		out.Topics = out.Topics[:limit]
		out.Truncated = true
	}
	return out, nil
}

// sorters compare two topics: negative puts a first, 0 falls back to name.
var sorters = map[string]func(a, b Topic) int{
	SortName:   func(a, b Topic) int { return strings.Compare(a.Name, b.Name) },
	SortSize:   func(a, b Topic) int { return descInt(a.StorageBytes, b.StorageBytes) },
	SortGrowth: func(a, b Topic) int { return descInt(a.GrowthPerHour, b.GrowthPerHour) },
	SortSkew: func(a, b Topic) int {
		// 0 means unknown or uniform: sort those last.
		return descKnown(a.PartitionSkew != 0, b.PartitionSkew != 0, a.PartitionSkew, b.PartitionSkew)
	},
	SortHoursToLimit: func(a, b Topic) int {
		// nil forecast sorts last; otherwise most urgent (fewest hours) first.
		switch {
		case a.HoursToLimit == nil && b.HoursToLimit == nil:
			return 0
		case a.HoursToLimit == nil:
			return 1
		case b.HoursToLimit == nil:
			return -1
		}
		return ascInt(*a.HoursToLimit, *b.HoursToLimit)
	},
}

func ascInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func descInt(a, b int64) int { return ascInt(b, a) }

func descKnown(aKnown, bKnown bool, a, b float64) int {
	switch {
	case aKnown && !bKnown:
		return -1
	case !aKnown && bKnown:
		return 1
	case !aKnown:
		return 0
	}
	switch {
	case a > b:
		return -1
	case a < b:
		return 1
	}
	return 0
}

// SetThreshold validates and persists one threshold bundle, then refreshes
// the poller's thresholds when the source supports it. Validation failures
// wrap ErrValidation; the topic must exist in the snapshot (ErrUnknownTopic);
// store failures wrap ErrStore.
func (s *Service) SetThreshold(ctx context.Context, cluster string, req ThresholdRequest) error {
	if err := validateTopic(req.Topic); err != nil {
		return err
	}
	if req.ThresholdBytes <= 0 || req.ThresholdBytes > 1<<62 {
		return fmt.Errorf("%w: threshold_bytes must be a positive integer", ErrValidation)
	}
	if req.WarnBytes != nil && (*req.WarnBytes <= 0 || *req.WarnBytes >= req.ThresholdBytes) {
		return fmt.Errorf("%w: warn_bytes must be positive and below threshold_bytes", ErrValidation)
	}
	if req.GrowthPerHour != nil && *req.GrowthPerHour <= 0 {
		return fmt.Errorf("%w: growth_bytes_per_hour must be a positive integer", ErrValidation)
	}
	snap, ok := s.Source.Snapshot(cluster)
	if !ok {
		return ErrUnknownCluster
	}
	known := false
	for _, t := range snap.Topics {
		if t.Name == req.Topic {
			known = true
			break
		}
	}
	if !known {
		// Guard against typo'd topics: only topics the poller has observed
		// can carry a threshold.
		return ErrUnknownTopic
	}
	if err := s.Store.Scoped(cluster).SetThreshold(ctx, req.Topic, req.ThresholdBytes, req.WarnBytes, req.GrowthPerHour); err != nil {
		return fmt.Errorf("%w: %w", ErrStore, err)
	}
	s.refreshThresholds(ctx, cluster)
	return nil
}

// DeleteThreshold removes one threshold bundle. A missing row is not an
// error (store contract). Unknown cluster is ErrUnknownCluster; store
// failures wrap ErrStore. Refreshes thresholds after a successful delete.
func (s *Service) DeleteThreshold(ctx context.Context, cluster, topic string) error {
	if _, ok := s.Source.Snapshot(cluster); !ok {
		return ErrUnknownCluster
	}
	if err := s.Store.Scoped(cluster).DeleteThreshold(ctx, topic); err != nil {
		return fmt.Errorf("%w: %w", ErrStore, err)
	}
	s.refreshThresholds(ctx, cluster)
	return nil
}

// refreshThresholds lets threshold mutations become visible without waiting
// for the next poll, when the source supports it (poller.Manager does).
func (s *Service) refreshThresholds(ctx context.Context, cluster string) {
	if rf, ok := s.Source.(interface {
		RefreshThresholds(ctx context.Context, cluster string)
	}); ok {
		rf.RefreshThresholds(ctx, cluster)
	}
}

func validateTopic(name string) error {
	if len(name) < 1 || len(name) > 249 {
		return fmt.Errorf("%w: topic name must be 1-249 characters", ErrValidation)
	}
	if strings.ContainsAny(name, " \t\n/") {
		return fmt.Errorf("%w: topic name must not contain whitespace or '/'", ErrValidation)
	}
	return nil
}
