package http

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fiztoz/kafka-phoenix-ext/internal/launchticket"
)

// Run the receiver with its production TLS transport. A separate process
// loads the test issuer's CA without polluting the process-wide root pool.
func TestDashboardTicketAuthority(t *testing.T) {
	if os.Getenv("KAFKA_E2E_TICKET_RECEIVER_CHILD") == "1" {
		exerciseDashboardAuthority(t)
		return
	}
	var secret [32]byte
	rand.Read(secret[:])
	issuerSecret := base64.RawURLEncoding.EncodeToString(secret[:])
	issuer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/api/internal/extension-launch/v1/redeem" ||
			r.Header.Get("Authorization") != "Bearer "+issuerSecret {
			http.Error(w, "unauthorized", 401)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"aud":"kafka","sub":"7","scope":"dashboard:read","session_ttl_seconds":300}`)
	}))
	t.Cleanup(issuer.Close)
	tmp := t.TempDir()
	write := func(name, value string) string {
		path := filepath.Join(tmp, name)
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	rand.Read(secret[:])
	t.Setenv("PHOENIX_LAUNCH_MODE", "ticket-v1")
	t.Setenv("PHOENIX_LAUNCH_EXTENSION_ID", "kafka")
	t.Setenv("PHOENIX_LAUNCH_ORIGIN", "https://phoenix.example")
	t.Setenv("PHOENIX_LAUNCH_REDEEM_URL", issuer.URL+"/api/internal/extension-launch/v1/redeem")
	t.Setenv("PHOENIX_LAUNCH_SECRET_FILE", write("receiver", issuerSecret))
	t.Setenv("PHOENIX_LAUNCH_SESSION_KEY_FILE", write("session", base64.RawURLEncoding.EncodeToString(secret[:])))
	t.Setenv("SSL_CERT_FILE", write("ca.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.Certificate().Raw}))))
	t.Setenv("KAFKA_E2E_TICKET_RECEIVER_CHILD", "1")
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDashboardTicketAuthority$")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("receiver scenario failed: %s", out)
	}
}

func exerciseDashboardAuthority(t *testing.T) {
	rx, err := launchticket.FromEnv("/kafka", "kafka_dashboard_session")
	if err != nil {
		t.Fatal(err)
	}
	const oldToken = "test-existing-admin"
	s, _, _ := newTestServerAtWithAuthPolicy(t, sampleSnapshot(), oldToken, "/kafka", false)
	s.deps.Launch = rx
	h := s.Handler()
	var ticket [32]byte
	rand.Read(ticket[:])
	r := httptest.NewRequest("POST", "https://phoenix.example/kafka/session", strings.NewReader("ticket="+base64.RawURLEncoding.EncodeToString(ticket[:])))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", "https://phoenix.example")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	cookies := w.Result().Cookies()
	if w.Code != 303 || len(cookies) != 1 || w.Header().Get("Location") != "/kafka/" {
		t.Fatalf("exchange status %d", w.Code)
	}
	check := func(method, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, "https://phoenix.example"+path, nil)
		r.AddCookie(cookies[0])
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("%s %s: got %d, want %d", method, path, w.Code, want)
		}
		if len(w.Result().Cookies()) > 0 {
			t.Error("dashboard credential renewed or promoted")
		}
		return w
	}
	for _, path := range []string{"/kafka/", "/kafka/wallboard", "/kafka/broker/0", "/kafka/c/default", "/kafka/c/default/", "/kafka/c/default/wallboard"} {
		check("GET", path, 200)
	}
	topic := check("GET", "/kafka/topic/orders", 200)
	if strings.Contains(topic.Body.String(), "Save thresholds") {
		t.Error("read-only topic shows threshold mutation form")
	}
	for _, path := range []string{"/kafka/api/topics", "/kafka/api/v1/whoami", "/kafka/c/default/api/topics", "/kafka/health/thresholds/orders", "/topic/orders"} {
		check("GET", path, 401)
	}
	for _, path := range []string{"/kafka/thresholds", "/kafka/thresholds/delete", "/kafka/c/default/thresholds", "/kafka/mcp"} {
		check("POST", path, 401)
	}
	check("GET", "/kafka/?ui_token="+oldToken, 400)
}
