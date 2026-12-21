package egressproxy

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestParseProxyList(t *testing.T) {
	raw := `
# Gluetun pool
socks5h://172.25.0.201:8888
socks5h://172.25.0.202:8888, http://127.0.0.1:8080
socks5h://172.25.0.201:8888
`
	got, err := ParseProxyList(raw)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 unique proxies, got %d: %v", len(got), got)
	}

	if _, err := ParseProxyList("ftp://1.2.3.4:21"); err == nil {
		t.Fatalf("expected error for unsupported scheme")
	}
}

func TestManagerRoundRobinAndToggle(t *testing.T) {
	m := NewManager()
	if err := m.SetProxies([]string{"socks5h://172.25.0.201:8888", "socks5h://172.25.0.202:8888"}); err != nil {
		t.Fatalf("SetProxies failed: %v", err)
	}

	// Default: qb enabled, yt disabled
	if !m.IsEnabled("qb") {
		t.Fatalf("expected qb proxy enabled by default")
	}
	if m.IsEnabled("yt") {
		t.Fatalf("expected yt proxy disabled by default")
	}
	if got := m.NextProxyFor("yt"); got != "" {
		t.Fatalf("expected empty proxy for disabled yt, got %q", got)
	}

	p1 := m.NextProxyFor("qb")
	p2 := m.NextProxyFor("qb")
	p3 := m.NextProxyFor("qb")
	if p1 == "" || p2 == "" || p1 == p2 || p3 != p1 {
		t.Fatalf("expected round-robin alternation, got %q, %q, %q", p1, p2, p3)
	}

	// Dynamic toggle
	m.SetEnabled("yt", true)
	if got := m.NextProxyFor("yt"); got == "" {
		t.Fatalf("expected proxy for enabled yt")
	}
	m.SetEnabled("qb", false)
	if got := m.NextProxyFor("qb"); got != "" {
		t.Fatalf("expected empty proxy after disabling qb, got %q", got)
	}
}

func TestLoadFromDBSeedsDefaults(t *testing.T) {
	store := make(map[string]string)
	getter := func(k, def string) string {
		if v, ok := store[k]; ok {
			return v
		}
		return def
	}
	setter := func(k, v string) error {
		store[k] = v
		return nil
	}

	m := NewManager()
	m.LoadFromDB(getter, setter)

	if len(m.Proxies()) != 6 {
		t.Fatalf("expected 6 seeded gluetun proxies, got %d", len(m.Proxies()))
	}
	if !strings.Contains(store[SettingKeyProxies], "socks5h://172.25.0.201:8888") {
		t.Fatalf("expected default gluetun proxies to be saved in DB, got %q", store[SettingKeyProxies])
	}
}

func TestDynamicTransportDirectWhenDisabled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	m := NewManager()
	m.SetEnabled("sc", false)
	c := &http.Client{
		Timeout:   5 * time.Second,
		Transport: m.Transport("sc", nil),
	}
	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatalf("direct request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
}
