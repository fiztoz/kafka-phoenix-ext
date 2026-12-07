package http

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// Exercise the public handler: ServeMux may redirect before a route-local
// check runs. No credential-bearing redirect or session may leave the server.
func TestLegacyIngressRejectsAuthParametersBeforeRouting(t *testing.T) {
	s, _, _ := newTestServerAt(t, sampleSnapshot(), t.Name(), "/kafka")
	base := "/kafka"
	h := s.Handler()
	legacyParam := "ui_token"
	query := url.Values{legacyParam: {""}}.Encode()
	ticketQuery := url.Values{"ticket": {""}}.Encode()
	for _, target := range []string{
		base + "/?" + query,
		base + "?" + query,
		base + "//wallboard?" + query,
		base + "/wallboard?%75i_token&" + query,
		base + "/?view=%ZZ",
		base + "/session?" + ticketQuery,
		"/wallboard?" + query,
	} {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != http.StatusBadRequest || res.Header().Get("Location") != "" ||
			res.Header().Get("Set-Cookie") != "" || res.Header().Get("Cache-Control") != "no-store" ||
			res.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Errorf("%s: expected a non-cacheable 400 without redirect or cookie (status %d)", target, res.Code)
		}
	}
}
