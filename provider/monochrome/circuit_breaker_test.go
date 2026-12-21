package monochrome

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestMonochromeStreamCircuitBreakerOn401(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"SESSION_REQUIRED"}`))
	}))
	defer srv.Close()

	prov := New(ClientOptions{BaseURL: srv.URL})
	if !prov.IsStreamHealthy() {
		t.Fatalf("expected healthy before first call")
	}

	if _, err := prov.GetStreamURL(context.Background(), "12345", "LOSSLESS", ""); err == nil {
		t.Fatalf("expected error on 401 SESSION_REQUIRED")
	}
	if prov.IsStreamHealthy() {
		t.Fatalf("expected circuit breaker open after 401")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 HTTP hit, got %d", hits.Load())
	}

	// Second call must fail fast in 0ms without hitting upstream again
	if _, err := prov.GetStreamURL(context.Background(), "67890", "LOSSLESS", ""); err == nil {
		t.Fatalf("expected fast-fail error while circuit breaker open")
	}
	if hits.Load() != 1 {
		t.Fatalf("expected circuit breaker to skip second HTTP hit, got %d", hits.Load())
	}
}
