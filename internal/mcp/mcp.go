// Package mcp serves the extension's Kafka storage operations as Model
// Context Protocol tools, using the official Go SDK over Streamable HTTP.
//
// The handler is stateless and answers with application/json: every client
// message is one HTTP POST with one JSON-RPC response, and no Mcp-Session-Id
// is issued. Any replica can answer any request and the Phoenix gateway
// needs no session affinity. GET and DELETE answer 405 (no server-initiated
// stream).
//
// Stateless mode builds one SDK server per request. That is where scopes are
// applied: the server for a request registers only the tools its caller's
// scopes allow, so tools/list and tools/call agree by construction, and the
// tool handlers close over the caller for audit logging. Schemas are
// inferred once and cached.
//
// Tools are thin wrappers over package ops — the same code path as the REST
// API.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/ops"
)

// maxBody bounds one JSON-RPC message.
const maxBody = 1 << 20

// Server is the MCP endpoint. The caller must authenticate the request and
// store the principal with identity.WithPrincipal first; a request without
// one is refused.
type Server struct {
	ops     *ops.Service
	log     *slog.Logger
	impl    *mcp.Implementation
	cache   *mcp.SchemaCache
	tools   []toolSpec
	handler http.Handler
}

// New builds the endpoint.
func New(svc *ops.Service, log *slog.Logger, name, version string) *Server {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	s := &Server{
		ops:   svc,
		log:   log,
		impl:  &mcp.Implementation{Name: name, Title: "Kafka storage usage", Version: version},
		cache: mcp.NewSchemaCache(),
	}
	s.tools = s.toolTable()
	s.handler = mcp.NewStreamableHTTPHandler(s.serverFor, &mcp.StreamableHTTPOptions{
		Stateless:           true,
		JSONResponse:        true,
		MaxRequestBodyBytes: maxBody,
		// A browser on another origin must not drive the endpoint with a
		// user's cookie. Non-browser MCP clients send no Origin/Sec-Fetch-*.
		CrossOriginProtection: http.NewCrossOriginProtection(),
	})
	return s
}

// ServeHTTP implements the Streamable HTTP transport.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

const instructions = `Kafka storage usage for the clusters this extension polls (see polled_at; poll_ok=false means the numbers are the last good poll).
Sizes are bytes. storage_bytes counts every replica copy on disk; leader_bytes counts only the leader's copies.
growth_per_hour is a rolling window over recent in-memory polls: a short window that resets on restart, 0 until two samples exist. It is NOT long-term history.
hours_to_limit is a forecast at the current growth rate; null when it does not apply.
stale marks a sample older than the cluster's stale threshold.
size_incomplete means totals omit a failed broker or directory, and alarms stay on the last complete sample. metadata_unavailable means replica health is unknown, not healthy.
confirmed_* flags need two consecutive polls (hysteresis); the streak fields count consecutive polls.
cluster is the configured id (KAFKA_CLUSTERS), distinct from the Kafka-reported cluster_id.
partition_skew is max/avg leader partition size; 0 means unknown or uniform.
thresholds: warn_bytes must be below threshold_bytes; the growth threshold is optional. Setting or deleting a threshold requires the write scope.`

// serverFor builds the per-request server holding only the caller's tools.
func (s *Server) serverFor(r *http.Request) *mcp.Server {
	who, ok := identity.FromContext(r.Context())
	if !ok {
		return nil
	}
	srv := mcp.NewServer(s.impl, &mcp.ServerOptions{Instructions: instructions, SchemaCache: s.cache})
	for _, t := range s.tools {
		if who.Has(t.scope) {
			t.register(srv, who)
		}
	}
	return srv
}

// toolSpec is one tool and the scope it needs.
type toolSpec struct {
	scope    string
	register func(srv *mcp.Server, who identity.Principal)
}

// addTool registers a typed tool whose calls are audit-logged. Read-only
// tools get the read-only annotations; write tools set their own.
func addTool[In, Out any](s *Server, srv *mcp.Server, who identity.Principal, t *mcp.Tool,
	run func(ctx context.Context, in In) (Out, error)) {
	if t.Annotations == nil {
		t.Annotations = readOnly(t.Title)
	}
	mcp.AddTool(srv, t, func(ctx context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		start := time.Now()
		out, err := run(ctx, in)
		s.log.Info("mcp tool call", "tool", t.Name, "subject", who.Subject, "name", who.Name,
			"kind", who.Kind, "ok", err == nil, "duration_ms", time.Since(start).Milliseconds())
		return nil, out, err
	})
}

func readOnly(title string) *mcp.ToolAnnotations {
	no := false
	return &mcp.ToolAnnotations{
		Title:           title,
		ReadOnlyHint:    true,
		IdempotentHint:  true,
		DestructiveHint: &no,
		OpenWorldHint:   &no,
	}
}

// writeTool annotates a mutating tool. Idempotent because setting a
// threshold twice and deleting a missing row are both no-ops.
func writeTool(title string, destructive bool) *mcp.ToolAnnotations {
	no := false
	return &mcp.ToolAnnotations{
		Title:           title,
		ReadOnlyHint:    false,
		IdempotentHint:  true,
		DestructiveHint: &destructive,
		OpenWorldHint:   &no,
	}
}

type noArgs struct{}

type clusterArgs struct {
	Cluster string `json:"cluster" jsonschema:"configured cluster id from kafka_clusters_summary, not the Kafka-reported cluster_id"`
}

type listArgs struct {
	Cluster             string `json:"cluster" jsonschema:"configured cluster id from kafka_clusters_summary, not the Kafka-reported cluster_id"`
	Sort                string `json:"sort,omitempty" jsonschema:"size (default) and growth sort biggest first; hours_to_limit sorts most urgent first; name is ascending; unknown values sort last"`
	Prefix              string `json:"prefix,omitempty" jsonschema:"only topics whose name starts with this"`
	ConfirmedOverOnly   bool   `json:"confirmed_over_only,omitempty" jsonschema:"only topics confirmed over their size threshold"`
	GrowthConfirmedOnly bool   `json:"growth_confirmed_only,omitempty" jsonschema:"only topics confirmed over their growth threshold"`
	ReplicaIssueOnly    bool   `json:"replica_issue_only,omitempty" jsonschema:"only topics with under-replicated or offline partitions"`
	StaleOnly           bool   `json:"stale_only,omitempty" jsonschema:"only topics whose sample is older than the stale threshold"`
	Limit               int    `json:"limit,omitempty" jsonschema:"maximum topics returned"`
}

type topicArgs struct {
	Cluster string `json:"cluster" jsonschema:"configured cluster id from kafka_clusters_summary"`
	Topic   string `json:"topic" jsonschema:"exact topic name"`
}

type setThresholdArgs struct {
	Cluster        string `json:"cluster" jsonschema:"configured cluster id from kafka_clusters_summary"`
	Topic          string `json:"topic" jsonschema:"exact topic name already observed by the poller"`
	ThresholdBytes int64  `json:"threshold_bytes" jsonschema:"capacity alarm in bytes: the topic counts as over its limit at or above this size"`
	WarnBytes      *int64 `json:"warn_bytes,omitempty" jsonschema:"optional early-warning size in bytes, must be below threshold_bytes"`
	GrowthPerHour  *int64 `json:"growth_bytes_per_hour,omitempty" jsonschema:"optional growth alarm in bytes per hour over the rolling window"`
}

func (s *Server) toolTable() []toolSpec {
	listSchema := schemaFor[listArgs](func(p map[string]*jsonschema.Schema) {
		p["sort"].Enum = enum(ops.SortKeys)
		p["sort"].Default = rawJSON(ops.SortSize)
		bound(p["limit"], 1, ops.MaxListLimit, ops.DefaultListLimit)
	})
	setSchema := schemaFor[setThresholdArgs](func(p map[string]*jsonschema.Schema) {
		one, maxBytes := float64(1), float64(1<<62)
		p["threshold_bytes"].Minimum, p["threshold_bytes"].Maximum = &one, &maxBytes
		p["warn_bytes"].Minimum = &one
		p["growth_bytes_per_hour"].Minimum = &one
	})

	return []toolSpec{
		{scope: identity.ScopeRead, register: func(srv *mcp.Server, who identity.Principal) {
			addTool(s, srv, who, &mcp.Tool{
				Name:  "kafka_clusters_summary",
				Title: "Kafka clusters summary",
				Description: "All configured Kafka clusters with poll health, total bytes, topic counts and confirmed alarm roll-ups " +
					"(over size threshold, over growth threshold, replica issues, disk skew). Start here.",
			}, func(context.Context, noArgs) (ops.ClustersReport, error) {
				return s.ops.ListClusters(), nil
			})
		}},
		{scope: identity.ScopeRead, register: func(srv *mcp.Server, who identity.Principal) {
			addTool(s, srv, who, &mcp.Tool{
				Name:  "kafka_list_topics",
				Title: "List Kafka topics",
				Description: "Topics with storage, growth, threshold and replica state for one cluster, filterable and sortable. " +
					"Check total/truncated before concluding a topic is absent.",
				InputSchema: listSchema,
			}, func(_ context.Context, a listArgs) (ops.TopicList, error) {
				if a.Limit == 0 {
					a.Limit = ops.DefaultListLimit
				}
				return s.ops.ListTopics(a.Cluster, ops.ListOptions{
					Sort:                a.Sort,
					Prefix:              a.Prefix,
					ConfirmedOverOnly:   a.ConfirmedOverOnly,
					GrowthConfirmedOnly: a.GrowthConfirmedOnly,
					ReplicaIssueOnly:    a.ReplicaIssueOnly,
					StaleOnly:           a.StaleOnly,
					Limit:               a.Limit,
				})
			})
		}},
		{scope: identity.ScopeRead, register: func(srv *mcp.Server, who identity.Principal) {
			addTool(s, srv, who, &mcp.Tool{
				Name:        "kafka_get_topic",
				Title:       "Get one Kafka topic",
				Description: "One topic's usage, thresholds, alarm state and per-partition sizes, leaders and ISR.",
			}, func(_ context.Context, a topicArgs) (ops.TopicDetail, error) {
				return s.ops.Topic(a.Cluster, a.Topic)
			})
		}},
		{scope: identity.ScopeRead, register: func(srv *mcp.Server, who identity.Principal) {
			addTool(s, srv, who, &mcp.Tool{
				Name:  "kafka_broker_health",
				Title: "Kafka broker health",
				Description: "Per-broker bytes, hosted-partition counts, share of cluster bytes and confirmed disk-skew state " +
					"for one cluster.",
			}, func(_ context.Context, a clusterArgs) (ops.BrokersReport, error) {
				return s.ops.Brokers(a.Cluster)
			})
		}},
		{scope: identity.ScopeWrite, register: func(srv *mcp.Server, who identity.Principal) {
			addTool(s, srv, who, &mcp.Tool{
				Name:  "kafka_set_threshold",
				Title: "Set Kafka topic threshold",
				Description: "Set or replace a topic's capacity alarm (warn optional and below the threshold) and optional growth " +
					"alarm. Idempotent. Requires write scope.",
				InputSchema: setSchema,
				Annotations: writeTool("Set Kafka topic threshold", false),
			}, func(ctx context.Context, a setThresholdArgs) (map[string]any, error) {
				req := ops.ThresholdRequest{
					Topic:          a.Topic,
					ThresholdBytes: a.ThresholdBytes,
					WarnBytes:      a.WarnBytes,
					GrowthPerHour:  a.GrowthPerHour,
				}
				if err := s.ops.SetThreshold(ctx, a.Cluster, req); err != nil {
					return nil, s.storeSafe(err)
				}
				return map[string]any{
					"cluster":               a.Cluster,
					"topic":                 a.Topic,
					"threshold_bytes":       a.ThresholdBytes,
					"warn_bytes":            a.WarnBytes,
					"growth_bytes_per_hour": a.GrowthPerHour,
				}, nil
			})
		}},
		{scope: identity.ScopeWrite, register: func(srv *mcp.Server, who identity.Principal) {
			addTool(s, srv, who, &mcp.Tool{
				Name:        "kafka_delete_threshold",
				Title:       "Delete Kafka topic threshold",
				Description: "Remove a topic's threshold bundle, disarming its capacity and growth alarms. A missing row is not an error. Requires write scope.",
				Annotations: writeTool("Delete Kafka topic threshold", true),
			}, func(ctx context.Context, a topicArgs) (map[string]any, error) {
				if err := s.ops.DeleteThreshold(ctx, a.Cluster, a.Topic); err != nil {
					return nil, s.storeSafe(err)
				}
				return map[string]any{"cluster": a.Cluster, "topic": a.Topic, "deleted": true}, nil
			})
		}},
	}
}

// storeSafe keeps persistence detail out of tool results: the caller gets
// the generic marker, the operator gets the driver detail in the log.
func (s *Server) storeSafe(err error) error {
	if errors.Is(err, ops.ErrStore) {
		s.log.Error("mcp threshold write failed", "err", err)
		return errors.New("store error")
	}
	return err
}

// schemaFor infers T's input schema once and lets the caller add the
// constraints struct tags cannot express (enums, bounds, defaults). The SDK
// validates arguments against it before a handler runs.
func schemaFor[T any](edit func(props map[string]*jsonschema.Schema)) *jsonschema.Schema {
	sch, err := jsonschema.For[T](nil)
	if err != nil {
		panic(fmt.Sprintf("mcp: infer schema for %T: %v", *new(T), err))
	}
	edit(sch.Properties)
	return sch
}

func bound(p *jsonschema.Schema, lo, hi, def int) {
	l, h := float64(lo), float64(hi)
	p.Minimum, p.Maximum = &l, &h
	p.Default = rawJSON(def)
}

func enum(vals []string) []any {
	out := make([]any, len(vals))
	for i, v := range vals {
		out[i] = v
	}
	return out
}

func rawJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
