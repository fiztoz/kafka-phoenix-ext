package main

import (
	"net/http"
	"testing"
	"time"
)

func TestNewNetHTTPServerBoundsConnectionPhases(t *testing.T) {
	handler := http.NewServeMux()
	srv := newNetHTTPServer(":0", handler)

	if srv.Handler != handler {
		t.Fatal("configured handler was not preserved")
	}
	if srv.ReadHeaderTimeout != 10*time.Second {
		t.Fatalf("ReadHeaderTimeout = %v", srv.ReadHeaderTimeout)
	}
	if srv.ReadTimeout != 30*time.Second {
		t.Fatalf("ReadTimeout = %v", srv.ReadTimeout)
	}
	if srv.WriteTimeout != 30*time.Second {
		t.Fatalf("WriteTimeout = %v", srv.WriteTimeout)
	}
	if srv.IdleTimeout != 60*time.Second {
		t.Fatalf("IdleTimeout = %v", srv.IdleTimeout)
	}
}
