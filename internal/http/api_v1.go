package http

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/fiztoz/kafka-phoenix-ext/internal/identity"
	"github.com/fiztoz/kafka-phoenix-ext/internal/ops"
)

// callerAuth resolves who is calling /api/v1 and /mcp, then requires scope
// (empty scope: any authenticated caller). In order:
//
//  1. X-Phoenix-Identity present: it must verify against
//     PHOENIX_IDENTITY_SECRET, and its scopes are the caller's scopes. A
//     present-but-bad header is a 401, never a fallback, and so is the header
//     arriving while no secret is configured — a misconfigured gateway must
//     fail loudly instead of silently downgrading.
//  2. UI_TOKEN set: Bearer or the session cookie grants read AND write — the
//     UI token is the extension's admin credential and already allows the
//     dashboard's threshold writes. Query parameters are not accepted here;
//     API clients have headers.
//  3. Neither PHOENIX_IDENTITY_SECRET nor UI_TOKEN set: fail closed with 503
//     unless the loopback development opt-in (UnsafeAllowNoAuth) is enabled.
//     That opt-in grants open read only, matching the legacy /api/topics
//     behaviour; writes still require a credential.
//
// With only PHOENIX_IDENTITY_SECRET set, direct (un-proxied) calls are 401.
func (s *Server) callerAuth(scope string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var who identity.Principal
		switch raw := r.Header.Get(identity.Header); {
		case raw != "":
			if s.deps.Identity == nil {
				s.deps.Log.Warn("phoenix identity header refused: PHOENIX_IDENTITY_SECRET is not set")
				unauthorized(w)
				return
			}
			p, err := s.deps.Identity.Verify(raw)
			if err != nil {
				s.deps.Log.Info("phoenix identity rejected", "err", err)
				unauthorized(w)
				return
			}
			who = p
		case s.deps.UIToken != "":
			if !s.uiCredentialOK(r) {
				unauthorized(w)
				return
			}
			who = identity.Principal{
				Subject: "ui-token",
				Kind:    "ui_token",
				Scopes:  []string{identity.ScopeRead, identity.ScopeWrite},
			}
		case s.deps.Identity == nil:
			if !s.deps.UnsafeAllowNoAuth {
				writeJSONErr(w, http.StatusServiceUnavailable, "authentication is not configured")
				return
			}
			who = identity.Principal{Subject: "anonymous", Kind: "anonymous", Scopes: []string{identity.ScopeRead}}
		default:
			unauthorized(w)
			return
		}
		if scope != "" && !who.Has(scope) {
			writeJSONErr(w, http.StatusForbidden, "missing scope: "+scope)
			return
		}
		next(w, r.WithContext(identity.WithPrincipal(r.Context(), who)))
	}
}

// uiCredentialOK reports a valid UI_TOKEN as Bearer or a valid session
// cookie issued by the UI hand-off. The two are scoped apart on purpose: the
// session credential is never accepted as the reusable bearer token, and the
// reusable token is never accepted from a cookie — cookies only carry the
// signed, expiring session (see newUISessionToken).
func (s *Server) uiCredentialOK(r *http.Request) bool {
	if c, err := r.Cookie(uiCookieName); err == nil &&
		validUISessionToken(s.uiSessionKey[:], c.Value, time.Now()) {
		return true
	}
	got := bearerToken(r)
	return got != "" && subtle.ConstantTimeCompare([]byte(got), []byte(s.deps.UIToken)) == 1
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="kafka-phoenix-ext"`)
	writeJSONErr(w, http.StatusUnauthorized, "unauthorized")
}

func (s *Server) handleV1WhoAmI(w http.ResponseWriter, r *http.Request) {
	who, _ := identity.FromContext(r.Context())
	scopes := who.Scopes
	if scopes == nil {
		scopes = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"subject": who.Subject,
		"name":    who.Name,
		"kind":    who.Kind,
		"scopes":  scopes,
	})
}

func (s *Server) handleV1Clusters(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.ops.ListClusters())
}

func (s *Server) handleV1Cluster(w http.ResponseWriter, r *http.Request) {
	rep, err := s.ops.Cluster(r.PathValue("cluster"))
	if err != nil {
		writeJSONErr(w, http.StatusNotFound, "unknown cluster")
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// handleV1Topics lists a cluster's topics. Query: sort (ops.SortKeys),
// prefix, confirmed_over=true, growth_confirmed=true, replica_issue=true,
// stale=true, limit (1..1000).
func (s *Server) handleV1Topics(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	opts := ops.ListOptions{Sort: q.Get("sort"), Prefix: q.Get("prefix")}
	var err error
	if opts.ConfirmedOverOnly, err = boolParam(q.Get("confirmed_over")); err != nil {
		writeJSONErr(w, http.StatusBadRequest, "confirmed_over must be true or false")
		return
	}
	if opts.GrowthConfirmedOnly, err = boolParam(q.Get("growth_confirmed")); err != nil {
		writeJSONErr(w, http.StatusBadRequest, "growth_confirmed must be true or false")
		return
	}
	if opts.ReplicaIssueOnly, err = boolParam(q.Get("replica_issue")); err != nil {
		writeJSONErr(w, http.StatusBadRequest, "replica_issue must be true or false")
		return
	}
	if opts.StaleOnly, err = boolParam(q.Get("stale")); err != nil {
		writeJSONErr(w, http.StatusBadRequest, "stale must be true or false")
		return
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > ops.MaxListLimit {
			writeJSONErr(w, http.StatusBadRequest, "limit must be between 1 and 1000")
			return
		}
		opts.Limit = n
	}
	list, err := s.ops.ListTopics(r.PathValue("cluster"), opts)
	switch {
	case errors.Is(err, ops.ErrUnknownCluster):
		writeJSONErr(w, http.StatusNotFound, "unknown cluster")
	case err != nil:
		writeJSONErr(w, http.StatusBadRequest, err.Error())
	default:
		writeJSON(w, http.StatusOK, list)
	}
}

func (s *Server) handleV1Topic(w http.ResponseWriter, r *http.Request) {
	detail, err := s.ops.Topic(r.PathValue("cluster"), r.PathValue("topic"))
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

func (s *Server) handleV1Brokers(w http.ResponseWriter, r *http.Request) {
	rep, err := s.ops.Brokers(r.PathValue("cluster"))
	if err != nil {
		writeJSONErr(w, http.StatusNotFound, "unknown cluster")
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleV1SetThreshold(w http.ResponseWriter, r *http.Request) {
	cluster := r.PathValue("cluster")
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeJSONErr(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	var body ops.ThresholdRequest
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
		case errors.Is(err, ops.ErrUnknownCluster):
			writeJSONErr(w, http.StatusNotFound, "unknown cluster")
		case errors.Is(err, ops.ErrUnknownTopic):
			writeJSONErr(w, http.StatusNotFound, "unknown topic")
		case errors.Is(err, ops.ErrValidation):
			writeJSONErr(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, ops.ErrStore):
			s.deps.Log.Error("set threshold failed", "cluster", cluster, "err", err)
			writeJSONErr(w, http.StatusInternalServerError, "store error")
		default:
			writeJSONErr(w, http.StatusBadRequest, err.Error())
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

func (s *Server) handleV1DeleteThreshold(w http.ResponseWriter, r *http.Request) {
	cluster := r.PathValue("cluster")
	if err := s.ops.DeleteThreshold(r.Context(), cluster, r.PathValue("topic")); err != nil {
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

func boolParam(v string) (bool, error) {
	if v == "" {
		return false, nil
	}
	return strconv.ParseBool(v)
}
