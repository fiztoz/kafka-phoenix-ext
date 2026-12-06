package launchticket

import (
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testOrigin = "https://phoenix.example"
const validGrant = `{"aud":"demo","sub":"41","scope":"dashboard:read","session_ttl_seconds":300}`

func randomToken(t *testing.T) string {
	t.Helper()
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return encoding.EncodeToString(b[:])
}

func configure(t *testing.T, endpoint string) {
	t.Helper()
	t.Setenv("PHOENIX_LAUNCH_MODE", "ticket-v1")
	t.Setenv("PHOENIX_LAUNCH_EXTENSION_ID", "demo")
	t.Setenv("PHOENIX_LAUNCH_ORIGIN", testOrigin)
	t.Setenv("PHOENIX_LAUNCH_REDEEM_URL", endpoint+redeemPath)
	t.Setenv("UI_TOKEN", "")
	t.Setenv("PHOENIX_IDENTITY_SECRET", "")
	for _, name := range []string{"PHOENIX_LAUNCH_SECRET_FILE", "PHOENIX_LAUNCH_SESSION_KEY_FILE"} {
		path := filepath.Join(t.TempDir(), "value")
		if err := os.WriteFile(path, []byte(randomToken(t)+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(name, path)
	}
}

func fixture(t *testing.T, handler http.HandlerFunc) *Receiver {
	t.Helper()
	ts := httptest.NewTLSServer(handler)
	t.Cleanup(ts.Close)
	configure(t, ts.URL)
	s, err := FromEnv("/addons/demo", "demo_dashboard")
	if err != nil {
		t.Fatal(err)
	}
	s.client.Transport = ts.Client().Transport
	return s
}

func form(ticket string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, testOrigin+"/addons/demo/session", strings.NewReader(url.Values{"ticket": {ticket}}.Encode()))
	r.Header.Set("Origin", testOrigin)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return r
}

func TestLaunchExchangeAndReplicaSession(t *testing.T) {
	ticket := randomToken(t)
	var s *Receiver
	s = fixture(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.Method != http.MethodPost || r.URL.RequestURI() != redeemPath || r.Header.Get("Authorization") != "Bearer "+s.credential ||
			r.Header.Get("Cookie") != "" || r.Header.Get("Origin") != "" || r.Header.Get("Content-Type") != "application/json" ||
			len(body) != 1 || body["ticket"] != ticket {
			t.Error("unexpected redeem request")
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, validGrant)
	})
	now := time.Unix(1810000000, 0)
	s.now = func() time.Time { return now }
	request := form(ticket)
	request.Header.Set("Cookie", "unrelated=local")
	request.Header.Set("Authorization", "Bearer unrelated")
	w := httptest.NewRecorder()
	s.Exchange(w, request)
	if w.Code != 303 || w.Header().Get("Location") != "/addons/demo/" || w.Header().Get("Referrer-Policy") != "no-referrer" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("launch status %d", w.Code)
	}
	cookies := w.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatal("expected one dashboard cookie")
	}
	cookie := cookies[0]
	if !cookie.Secure || !cookie.HttpOnly || !cookie.Partitioned || cookie.SameSite != http.SameSiteNoneMode ||
		cookie.MaxAge != sessionTTL || cookie.Path != "/addons/demo" || cookie.Domain != "" || cookie.Name != "demo_dashboard" ||
		cookie.Value == ticket {
		t.Fatal("invalid dashboard cookie attributes")
	}
	replica, err := FromEnv("/addons/demo", "demo_dashboard")
	if err != nil {
		t.Fatal(err)
	}
	replica.now = s.now
	r := httptest.NewRequest("GET", testOrigin+"/addons/demo/topic/orders", nil)
	r.AddCookie(cookie)
	if !replica.HasSession(r) {
		t.Fatal("other replica could not verify session")
	}
	now = now.Add(299 * time.Second)
	if !replica.HasSession(r) {
		t.Fatal("session expired early")
	}
	now = now.Add(time.Second)
	if replica.HasSession(r) {
		t.Fatal("session survived its original expiry")
	}
	now = now.Add(-time.Minute)
	r.Host = "other.example"
	if replica.HasSession(r) {
		t.Fatal("wrong host accepted")
	}
	r.Host = "phoenix.example"
	r.URL.Path = "/addons/demo-2"
	if replica.HasSession(r) {
		t.Fatal("wrong registration path accepted")
	}
	r.URL.Path = "/addons/demo"
	r.Method = http.MethodPost
	if replica.HasSession(r) {
		t.Fatal("dashboard cookie accepted for mutation")
	}
}

func TestLaunchInvalidFormsNeverRedeem(t *testing.T) {
	s := fixture(t, func(w http.ResponseWriter, r *http.Request) { t.Error("invalid form sent to redemption") })
	for _, mutate := range []func(*http.Request){
		func(r *http.Request) { r.Header.Del("Origin") }, func(r *http.Request) { r.Header.Set("Origin", "null") },
		func(r *http.Request) { r.Host = "other.example" }, func(r *http.Request) { r.Header.Set("Content-Type", "application/json") },
		func(r *http.Request) { r.URL.RawQuery = "sort=size" }, func(r *http.Request) { r.URL.Path = "/session" },
		func(r *http.Request) { r.Body = io.NopCloser(strings.NewReader("ticket=short")) },
		func(r *http.Request) {
			r.Body = io.NopCloser(strings.NewReader("ticket=" + randomToken(t) + "&ticket=" + randomToken(t)))
		},
	} {
		r := form(randomToken(t))
		mutate(r)
		w := httptest.NewRecorder()
		s.Exchange(w, r)
		if w.Code < 400 || len(w.Result().Cookies()) != 0 || w.Header().Get("Location") != "" {
			t.Fatalf("invalid form received %d", w.Code)
		}
	}
}

func TestLaunchUpstreamFailuresNeverCreateSession(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		response string
		want     int
	}{
		{"consumed", 400, "", 400}, {"receiver_auth", 401, "", 503}, {"store", 503, "", 503},
		{"redirect", 307, "", 503}, {"bad_json", 200, "{}", 503},
		{"wrong_audience", 200, strings.Replace(validGrant, "demo", "other", 1), 503},
		{"invalid_subject", 200, strings.Replace(validGrant, "\"41\"", "\"user\"", 1), 503},
		{"wrong_scope", 200, strings.Replace(validGrant, dashboardScope, "read", 1), 503},
		{"long_session", 200, strings.Replace(validGrant, "300", "360", 1), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != redeemPath {
					t.Error("redemption followed redirect")
				}
				w.Header().Set("Location", "/unexpected")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.response)
			})
			w := httptest.NewRecorder()
			s.Exchange(w, form(randomToken(t)))
			if w.Code != tc.want || w.Header().Get("Location") != "" || len(w.Result().Cookies()) != 0 {
				t.Fatalf("failure received %d", w.Code)
			}
		})
	}
}

func TestLaunchModesAndCredentialSeparation(t *testing.T) {
	for _, mode := range []string{"", "ingress"} {
		t.Setenv("PHOENIX_LAUNCH_MODE", mode)
		s, err := FromEnv("/", "demo")
		if err != nil || s != nil {
			t.Fatalf("legacy mode %q", mode)
		}
	}
	t.Setenv("PHOENIX_LAUNCH_MODE", "other")
	if _, err := FromEnv("/demo", "demo"); err == nil {
		t.Fatal("unknown launch mode accepted")
	}
	configure(t, testOrigin)
	for _, base := range []string{"/", "/api/demo", "/demo/", "/demo/page.html"} {
		if _, err := FromEnv(base, "demo"); err == nil {
			t.Errorf("invalid base %q", base)
		}
	}
	secret, err := os.ReadFile(os.Getenv("PHOENIX_LAUNCH_SECRET_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("UI_TOKEN", strings.TrimSpace(string(secret)))
	if _, err := FromEnv("/demo", "demo"); err == nil {
		t.Fatal("UI secret reuse accepted")
	}
	t.Setenv("UI_TOKEN", "")
	t.Setenv("PHOENIX_LAUNCH_SESSION_KEY_FILE", os.Getenv("PHOENIX_LAUNCH_SECRET_FILE"))
	if _, err := FromEnv("/demo", "demo"); err == nil {
		t.Fatal("shared receiver/session key accepted")
	}
}
