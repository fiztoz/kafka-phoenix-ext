// Package launchticket receives Phoenix v1 dashboard launches. Its cookie is
// intended exclusively for the receiver's allowlisted dashboard GET routes.
package launchticket

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	redeemPath     = "/api/internal/extension-launch/v1/redeem"
	sessionTTL     = 300
	dashboardScope = "dashboard:read"
)

var (
	encoding    = base64.RawURLEncoding.Strict()
	extensionID = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	baseSegment = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

// Receiver is immutable after construction. Instances for the same
// registration share a session key so page navigation can cross replicas.
type Receiver struct {
	basePath, cookieName, audience, origin, redeemURL, credential string
	sessionKey                                                    []byte
	client                                                        *http.Client
	now                                                           func() time.Time
}

// FromEnv loads the opt-in receiver. An omitted mode leaves legacy routing in
// place; an invalid ticket profile fails startup without a fallback.
func FromEnv(basePath, cookieName string) (*Receiver, error) {
	switch os.Getenv("PHOENIX_LAUNCH_MODE") {
	case "", "ingress":
		return nil, nil
	case "ticket-v1":
	default:
		return nil, errors.New("unsupported PHOENIX_LAUNCH_MODE")
	}
	audience := os.Getenv("PHOENIX_LAUNCH_EXTENSION_ID")
	origin := os.Getenv("PHOENIX_LAUNCH_ORIGIN")
	endpoint := os.Getenv("PHOENIX_LAUNCH_REDEEM_URL")
	if !extensionID.MatchString(audience) {
		return nil, errors.New("invalid PHOENIX_LAUNCH_EXTENSION_ID")
	}
	if !validBase(basePath) {
		return nil, errors.New("ticket-v1 requires a canonical registered base path")
	}
	if !validHTTPS(origin, "") || !validHTTPS(endpoint, redeemPath) {
		return nil, errors.New("invalid PHOENIX_LAUNCH_ORIGIN or PHOENIX_LAUNCH_REDEEM_URL")
	}
	secret, err := fileSecret("PHOENIX_LAUNCH_SECRET_FILE")
	if err != nil {
		return nil, err
	}
	key, err := fileSecret("PHOENIX_LAUNCH_SESSION_KEY_FILE")
	if err != nil {
		return nil, err
	}
	if hmac.Equal(secret, key) {
		return nil, errors.New("receiver and session keys must be distinct")
	}
	for _, name := range []string{"UI_TOKEN", "PHOENIX_IDENTITY_SECRET"} {
		other := os.Getenv(name)
		for _, key := range [][]byte{secret, key} {
			if other == string(key) || other == encoding.EncodeToString(key) {
				return nil, fmt.Errorf("ticket keys must be distinct from %s", name)
			}
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &Receiver{
		basePath: basePath, cookieName: cookieName, audience: audience, origin: origin, redeemURL: endpoint,
		credential: encoding.EncodeToString(secret), sessionKey: key, now: time.Now,
		client: &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}, nil
}

func validHTTPS(raw, path string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Opaque == "" &&
		u.Path == path && u.RawPath == "" && !u.ForceQuery && u.RawQuery == "" && u.Fragment == "" &&
		raw == "https://"+u.Host+path
}

func validBase(path string) bool {
	if !strings.HasPrefix(path, "/") {
		return false
	}
	parts := strings.Split(path[1:], "/")
	switch parts[0] {
	case "api", "ws", "dashboard", "insights", "monitors", "alerts", "notifications", "escalation-policies", "maintenance", "status-pages", "incidents", "backup", "settings", "login", "docs", "extensions", "_app":
		return false
	}
	for _, part := range parts {
		if !baseSegment.MatchString(part) {
			return false
		}
	}
	return true
}

func fileSecret(envName string) ([]byte, error) {
	file, err := os.Open(os.Getenv(envName))
	if err != nil {
		return nil, fmt.Errorf("cannot open %s", envName)
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, 47))
	if err == nil {
		s := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\r\n"), "\n")
		if decoded, ok := decode32(s); ok {
			return decoded, nil
		}
	}
	return nil, fmt.Errorf("%s must contain 32 bytes in unpadded base64url", envName)
}

func decode32(s string) ([]byte, bool) {
	if len(s) != 43 {
		return nil, false
	}
	decoded, err := encoding.DecodeString(s)
	return decoded, err == nil && len(decoded) == 32
}

func validSubject(s string) bool {
	id, err := strconv.ParseInt(s, 10, 64)
	return err == nil && id > 0 && strconv.FormatInt(id, 10) == s
}

type grant struct {
	Audience string `json:"aud"`
	Subject  string `json:"sub"`
	Scope    string `json:"scope"`
	TTL      int    `json:"session_ttl_seconds"`
}

// Exchange accepts a parent-origin form at the registered base only. Every
// failure omits cookies and credential material, including upstream errors.
func (s *Receiver) Exchange(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	fail := func(status int) { http.Error(w, "Open this dashboard again from Phoenix.", status) }
	if r.Method != http.MethodPost || r.URL.EscapedPath() != s.basePath+"/session" || r.URL.RawQuery != "" || r.URL.ForceQuery {
		fail(http.StatusBadRequest)
		return
	}
	origins := r.Header.Values("Origin")
	if !s.onPublicHost(r) || len(origins) != 1 || origins[0] != s.origin {
		fail(http.StatusForbidden)
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/x-www-form-urlencoded" {
		fail(http.StatusUnsupportedMediaType)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1024)
	if err := r.ParseForm(); err != nil {
		fail(http.StatusBadRequest)
		return
	}
	values := r.PostForm["ticket"]
	if len(r.PostForm) != 1 || len(values) != 1 {
		fail(http.StatusBadRequest)
		return
	}
	ticket := values[0]
	if _, ok := decode32(ticket); !ok {
		fail(http.StatusBadRequest)
		return
	}

	body, _ := json.Marshal(struct {
		Ticket string `json:"ticket"`
	}{ticket})
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.redeemURL, strings.NewReader(string(body)))
	if err != nil {
		fail(http.StatusServiceUnavailable)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.credential)
	resp, err := s.client.Do(req)
	if err != nil {
		fail(http.StatusServiceUnavailable)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusBadRequest {
			fail(http.StatusBadRequest)
		} else {
			fail(http.StatusServiceUnavailable)
		}
		return
	}
	media, _, err = mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		fail(http.StatusServiceUnavailable)
		return
	}
	var g grant
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2049))
	if err != nil || len(raw) > 2048 || json.Unmarshal(raw, &g) != nil || g.Audience != s.audience ||
		g.Scope != dashboardScope || !validSubject(g.Subject) || g.TTL != sessionTTL {
		fail(http.StatusServiceUnavailable)
		return
	}

	now := s.now()
	payload := g.Subject + "." + strconv.FormatInt(now.Unix(), 10) + "." + rand.Text()
	http.SetCookie(w, &http.Cookie{
		Name: s.cookieName, Value: payload + "." + encoding.EncodeToString(s.sign(payload)), Path: s.basePath,
		HttpOnly: true, Secure: true, SameSite: http.SameSiteNoneMode, Partitioned: true,
		MaxAge: sessionTTL, Expires: now.Add(sessionTTL * time.Second).UTC(),
	})
	w.Header().Set("Location", s.basePath+"/")
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Receiver) sign(payload string) []byte {
	mac := hmac.New(sha256.New, s.sessionKey)
	// Bind the host-only cookie to its registered purpose, origin and route,
	// including across replicas intentionally sharing the same signing key.
	fmt.Fprintf(mac, "%s\x00%s\x00%s\x00%s\x00%s\x00%s", dashboardScope, s.origin, s.audience, s.basePath, s.cookieName, payload)
	return mac.Sum(nil)
}

// The TLS-terminating ingress preserves Host. Never trust a forwarded host
// supplied by a caller to select a registration.
func (s *Receiver) onPublicHost(r *http.Request) bool {
	return strings.EqualFold(r.Host, strings.TrimPrefix(s.origin, "https://"))
}

// HasSession authenticates the dashboard cookie on its registered base path.
// Call only for explicitly selected read-only dashboard views.
func (s *Receiver) HasSession(r *http.Request) bool {
	if !s.onPublicHost(r) || (r.Method != http.MethodGet && r.Method != http.MethodHead) ||
		(r.URL.Path != s.basePath && !strings.HasPrefix(r.URL.Path, s.basePath+"/")) {
		return false
	}
	cookies := r.CookiesNamed(s.cookieName)
	if len(cookies) != 1 || len(cookies[0].Value) > 256 {
		return false
	}
	value := cookies[0].Value
	index := strings.LastIndexByte(value, '.')
	if index < 0 {
		return false
	}
	payload, signature := value[:index], value[index+1:]
	sig, ok := decode32(signature)
	if !ok || !hmac.Equal(sig, s.sign(payload)) {
		return false
	}
	parts := strings.Split(payload, ".")
	if len(parts) != 3 || !validSubject(parts[0]) || parts[2] == "" {
		return false
	}
	issued, err := strconv.ParseInt(parts[1], 10, 64)
	now := s.now().Unix()
	return err == nil && issued <= now && issued > now-sessionTTL
}
