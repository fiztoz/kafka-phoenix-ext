package identity

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// testSecret is a public test fixture, not a credential: the 32-byte
// repeating hex-digit pattern the design spec fixes for the cross-repo
// golden vector. Phoenix's signer test uses the same inputs.
var testSecret = strings.Repeat("0123456789abcdef", 2)

func newTestVerifier(t *testing.T, now time.Time) *Verifier {
	t.Helper()
	v, err := NewVerifier(testSecret, "kafka-phoenix-ext")
	if err != nil {
		t.Fatal(err)
	}
	v.SetClock(func() time.Time { return now })
	return v
}

// signClaims mints a correctly signed token from arbitrary claims, so tests
// can omit or corrupt fields Sign would always fill in.
func signClaims(t *testing.T, claims map[string]any) string {
	t.Helper()
	enc := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(b)
	}
	head := enc(map[string]any{"alg": "HS256", "typ": "JWT"})
	body := enc(claims)
	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write([]byte(head + "." + body))
	return head + "." + body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestVerifyRoundTrip(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(t, now)
	tok := Sign(testSecret, "kafka-phoenix-ext",
		Principal{Subject: "42", Name: "alice", Kind: "api_key", Scopes: []string{ScopeRead, ScopeWrite}}, now, time.Minute)
	p, err := v.Verify(tok)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if p.Subject != "42" || p.Name != "alice" || p.Kind != "api_key" || !p.Has(ScopeRead) || !p.Has(ScopeWrite) || p.Has("admin") {
		t.Fatalf("principal = %+v", p)
	}
}

// aud may be a string or an array of strings naming the extension.
func TestVerifyAudienceArray(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(t, now)
	tok := signClaims(t, map[string]any{
		"iss": Issuer, "aud": []string{"other-ext", "kafka-phoenix-ext"},
		"sub": "42", "scope": "read",
		"iat": now.Unix(), "exp": now.Add(time.Minute).Unix(),
	})
	if _, err := v.Verify(tok); err != nil {
		t.Fatalf("aud array naming the extension rejected: %v", err)
	}
}

func TestVerifyRejects(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(t, now)
	good := Principal{Subject: "42", Scopes: []string{ScopeRead}}
	none := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	valid := Sign(testSecret, "kafka-phoenix-ext", good, now, time.Minute)
	body := strings.Split(valid, ".")[1]
	base := map[string]any{
		"iss": Issuer, "aud": "kafka-phoenix-ext", "sub": "42", "scope": "read",
		"iat": now.Unix(), "exp": now.Add(time.Minute).Unix(),
	}
	clone := func(mutate func(map[string]any)) map[string]any {
		m := map[string]any{}
		for k, val := range base {
			m[k] = val
		}
		mutate(m)
		return m
	}

	cases := map[string]string{
		"wrong secret":    Sign(strings.Repeat("x", 32), "kafka-phoenix-ext", good, now, time.Minute),
		"wrong audience":  Sign(testSecret, "ecs-phoenix-ext", good, now, time.Minute),
		"expired":         Sign(testSecret, "kafka-phoenix-ext", good, now.Add(-10*time.Minute), time.Minute),
		"future":          Sign(testSecret, "kafka-phoenix-ext", good, now.Add(10*time.Minute), time.Minute),
		"long-lived":      Sign(testSecret, "kafka-phoenix-ext", good, now, time.Hour),
		"no subject":      Sign(testSecret, "kafka-phoenix-ext", Principal{Scopes: []string{ScopeRead}}, now, time.Minute),
		"alg none":        none + "." + body + ".",
		"tampered claims": strings.Replace(valid, body, body+"x", 1),
		"garbage":         "not-a-token",
		"wrong issuer":    signClaims(t, clone(func(m map[string]any) { m["iss"] = "someone-else" })),
		"no iat":          signClaims(t, clone(func(m map[string]any) { delete(m, "iat") })),
		"no exp":          signClaims(t, clone(func(m map[string]any) { delete(m, "exp") })),
	}
	for name, tok := range cases {
		if _, err := v.Verify(tok); err == nil {
			t.Errorf("%s: Verify accepted the token", name)
		}
	}
}

func TestVerifyLeeway(t *testing.T) {
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(t, now)
	// Expired 10s ago: inside the clock-skew leeway.
	tok := Sign(testSecret, "kafka-phoenix-ext", Principal{Subject: "1", Scopes: []string{ScopeRead}},
		now.Add(-70*time.Second), time.Minute)
	if _, err := v.Verify(tok); err != nil {
		t.Fatalf("Verify within leeway: %v", err)
	}
}

func TestNewVerifierValidates(t *testing.T) {
	if _, err := NewVerifier("short", "kafka-phoenix-ext"); err == nil {
		t.Error("short secret accepted")
	}
	if _, err := NewVerifier(testSecret, " "); err == nil {
		t.Error("empty audience accepted")
	}
}
