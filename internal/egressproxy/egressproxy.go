package egressproxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/proxy"
)

const (
	// SettingKeyProxies stores the newline-separated list of egress proxy URLs.
	SettingKeyProxies = "egress_proxies"
)

// DefaultGluetunProxies matches the 6 local Gluetun SOCKS5h instances used by SearXNG on this host.
var DefaultGluetunProxies = []string{
	"socks5h://172.25.0.201:8888",
	"socks5h://172.25.0.202:8888",
	"socks5h://172.25.0.203:8888",
	"socks5h://172.25.0.204:8888",
	"socks5h://172.25.0.205:8888",
	"socks5h://172.25.0.206:8888",
}

// KnownPlatforms lists all provider IDs that can toggle egress proxy usage.
var KnownPlatforms = []string{"td", "yt", "sp", "qb", "dz", "am", "sc", "mc"}

// Manager coordinates the global egress proxy pool and per-platform proxy toggles.
type Manager struct {
	mu          sync.RWMutex
	proxies     []string
	enabled     map[string]bool
	transports  map[string]*http.Transport
	rrCounter   atomic.Uint64
	directTrans *http.Transport
}

var (
	defaultManager     *Manager
	defaultManagerOnce sync.Once
)

// Default returns the process-wide egress proxy Manager.
func Default() *Manager {
	defaultManagerOnce.Do(func() {
		defaultManager = NewManager()
	})
	return defaultManager
}

// NewManager creates a new Manager preloaded with the default Gluetun proxies and defaults (qb enabled).
func NewManager() *Manager {
	m := &Manager{
		proxies:     nil,
		enabled:     make(map[string]bool),
		transports:  make(map[string]*http.Transport),
		directTrans: newBaseTransport(),
	}
	for _, id := range KnownPlatforms {
		m.enabled[id] = defaultEnabledFor(id)
	}
	return m
}

func defaultEnabledFor(providerID string) bool {
	// Enable Qobuz by default to bypass datacenter IP Akamai 403 blocks.
	return providerID == "qb"
}

func newBaseTransport() *http.Transport {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		return dt.Clone()
	}
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// ParseProxyList parses a newline- or comma-separated list of proxy URLs, validating schemes.
func ParseProxyList(raw string) ([]string, error) {
	var out []string
	seen := make(map[string]bool)
	fields := strings.FieldsFunc(raw, func(r rune) bool {
		return r == '\n' || r == '\r' || r == ','
	})
	for _, f := range fields {
		s := strings.TrimSpace(f)
		if s == "" || strings.HasPrefix(s, "#") {
			continue
		}
		u, err := url.Parse(s)
		if err != nil {
			return nil, fmt.Errorf("invalid proxy URL %q: %w", s, err)
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "socks5" && scheme != "socks5h" && scheme != "http" && scheme != "https" {
			return nil, fmt.Errorf("unsupported proxy scheme %q in %q (use socks5h://, socks5://, http://, or https://)", u.Scheme, s)
		}
		if u.Host == "" {
			return nil, fmt.Errorf("proxy URL %q missing host:port", s)
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out, nil
}

// LoadFromDB loads persisted proxy URLs and per-platform toggles from DB.
// If no proxies are configured yet, it seeds the 6 default Gluetun instances.
func (m *Manager) LoadFromDB(getter func(key, defaultVal string) string, setter func(key, val string) error) {
	if getter == nil {
		return
	}

	raw := strings.TrimSpace(getter(SettingKeyProxies, ""))
	if raw == "" {
		defaults := strings.Join(DefaultGluetunProxies, "\n")
		if setter != nil {
			_ = setter(SettingKeyProxies, defaults)
		}
		_ = m.SetProxies(DefaultGluetunProxies)
	} else {
		if parsed, err := ParseProxyList(raw); err == nil {
			_ = m.SetProxies(parsed)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range KnownPlatforms {
		key := fmt.Sprintf("provider.%s.proxy", id)
		def := "false"
		if defaultEnabledFor(id) {
			def = "true"
		}
		val := getter(key, def)
		m.enabled[id] = val == "true" || val == "1"
	}
}

// SetProxies replaces the active proxy pool and refreshes cached transports.
func (m *Manager) SetProxies(urls []string) error {
	clean, err := ParseProxyList(strings.Join(urls, "\n"))
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.proxies = clean
	// Drop transports for removed proxy URLs
	keep := make(map[string]bool, len(clean))
	for _, u := range clean {
		keep[u] = true
	}
	for k, tr := range m.transports {
		if !keep[k] {
			tr.CloseIdleConnections()
			delete(m.transports, k)
		}
	}
	return nil
}

// Proxies returns a copy of the configured proxy URLs.
func (m *Manager) Proxies() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, len(m.proxies))
	copy(out, m.proxies)
	return out
}

// IsEnabled returns whether egress proxying is enabled for providerID.
func (m *Manager) IsEnabled(providerID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if v, ok := m.enabled[providerID]; ok {
		return v
	}
	return false
}

// SetEnabled enables or disables egress proxying for providerID at runtime.
func (m *Manager) SetEnabled(providerID string, enabled bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.enabled[providerID] = enabled
}

// NextProxyFor returns the next round-robin proxy URL if providerID has proxying enabled and the pool is non-empty.
func (m *Manager) NextProxyFor(providerID string) string {
	m.mu.RLock()
	enabled := m.enabled[providerID]
	n := len(m.proxies)
	if !enabled || n == 0 {
		m.mu.RUnlock()
		return ""
	}
	idx := m.rrCounter.Add(1) - 1
	chosen := m.proxies[idx%uint64(n)]
	m.mu.RUnlock()
	return chosen
}

func (m *Manager) transportForProxy(proxyRaw string) (*http.Transport, error) {
	m.mu.RLock()
	tr, ok := m.transports[proxyRaw]
	m.mu.RUnlock()
	if ok {
		return tr, nil
	}

	u, err := url.Parse(proxyRaw)
	if err != nil {
		return nil, err
	}

	built := newBaseTransport()
	built.Proxy = nil

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "socks5", "socks5h":
		var auth *proxy.Auth
		if u.User != nil {
			pw, _ := u.User.Password()
			auth = &proxy.Auth{
				User:     u.User.Username(),
				Password: pw,
			}
		}
		baseDialer := &net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		socksDialer, err := proxy.SOCKS5("tcp", u.Host, auth, baseDialer)
		if err != nil {
			return nil, fmt.Errorf("create socks5 dialer for %s: %w", proxyRaw, err)
		}
		if cd, ok := socksDialer.(proxy.ContextDialer); ok {
			built.DialContext = cd.DialContext
		} else {
			built.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				return socksDialer.Dial(network, addr)
			}
		}
	case "http", "https":
		built.Proxy = http.ProxyURL(u)
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q", scheme)
	}

	m.mu.Lock()
	if existing, ok := m.transports[proxyRaw]; ok {
		m.mu.Unlock()
		return existing, nil
	}
	m.transports[proxyRaw] = built
	m.mu.Unlock()
	return built, nil
}

type platformRoundTripper struct {
	manager    *Manager
	providerID string
	direct     http.RoundTripper
}

func (rt *platformRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	proxyURL := rt.manager.NextProxyFor(rt.providerID)
	if proxyURL == "" {
		if rt.direct != nil {
			return rt.direct.RoundTrip(req)
		}
		return rt.manager.directTrans.RoundTrip(req)
	}
	tr, err := rt.manager.transportForProxy(proxyURL)
	if err != nil {
		return nil, err
	}
	return tr.RoundTrip(req)
}

// Transport returns a dynamic http.RoundTripper bound to providerID.
// Toggling the platform's proxy setting in Manager takes effect immediately on the next request.
func (m *Manager) Transport(providerID string, direct http.RoundTripper) http.RoundTripper {
	return &platformRoundTripper{
		manager:    m,
		providerID: providerID,
		direct:     direct,
	}
}

// WrapClient attaches the dynamic platform RoundTripper to client (preserving Jar, Timeout, CheckRedirect, and direct Transport).
func WrapClient(providerID string, client *http.Client) *http.Client {
	if client == nil {
		client = &http.Client{}
	}
	client.Transport = Default().Transport(providerID, client.Transport)
	return client
}

// NewClient creates an *http.Client with timeout and dynamic per-platform egress proxy routing.
func NewClient(providerID string, timeout time.Duration) *http.Client {
	return WrapClient(providerID, &http.Client{Timeout: timeout})
}
