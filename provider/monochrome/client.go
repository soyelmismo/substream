package monochrome

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"go.senan.xyz/gonic/internal/egressproxy"
)

const DefaultBaseURL = "https://tracks.monochrome.st"

// Client handles HTTP calls to the Monochrome API
type Client struct {
	baseURL            string
	httpClient         *http.Client
	streamCheckClient  *http.Client
	mu                 sync.RWMutex
	streamBlockedUntil time.Time
	streamBlockReason  string
}

// ClientOptions configures the Monochrome Client
type ClientOptions struct {
	BaseURL string
}

// NewClient creates a new Monochrome client
func NewClient(opts ...ClientOptions) *Client {
	baseURL := DefaultBaseURL
	if len(opts) > 0 && opts[0].BaseURL != "" {
		baseURL = opts[0].BaseURL
	}

	return &Client{
		baseURL:           baseURL,
		httpClient:        egressproxy.NewClient("mc", 20*time.Second),
		streamCheckClient: egressproxy.NewClient("mc", 4*time.Second),
	}
}

func (c *Client) get(ctx context.Context, endpoint string, target interface{}) error {
	u := c.baseURL + endpoint
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	req.Header.Set("User-Agent", "SubStream/1.0 (Monochrome Provider)")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("monochrome upstream %s returned %d: %s", endpoint, resp.StatusCode, string(body))
	}

	if target != nil {
		if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
			return fmt.Errorf("decode json from %s: %w", endpoint, err)
		}
	}

	return nil
}

// SearchAll searches across tracks, releases, and artists
func (c *Client) SearchAll(ctx context.Context, query string) (*SearchAllResponse, error) {
	endpoint := fmt.Sprintf("/search?q=%s", url.QueryEscape(query))
	var res SearchAllResponse
	if err := c.get(ctx, endpoint, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// SearchTracks searches for tracks with an optional limit
func (c *Client) SearchTracks(ctx context.Context, query string, limit int) ([]MonochromeTrack, error) {
	if limit <= 0 {
		limit = 20
	}
	endpoint := fmt.Sprintf("/search/tracks?q=%s&limit=%d", url.QueryEscape(query), limit)
	var res SearchTracksResponse
	if err := c.get(ctx, endpoint, &res); err != nil {
		return nil, err
	}
	return res.Tracks, nil
}

// SearchReleases searches for albums/releases with an optional limit
func (c *Client) SearchReleases(ctx context.Context, query string, limit int) ([]MonochromeRelease, error) {
	if limit <= 0 {
		limit = 20
	}
	endpoint := fmt.Sprintf("/search/releases?q=%s&limit=%d", url.QueryEscape(query), limit)
	var res SearchReleasesResponse
	if err := c.get(ctx, endpoint, &res); err != nil {
		return nil, err
	}
	return res.Releases, nil
}

// SearchArtists searches for artists with an optional limit
func (c *Client) SearchArtists(ctx context.Context, query string, limit int) ([]MonochromeArtist, error) {
	if limit <= 0 {
		limit = 20
	}
	endpoint := fmt.Sprintf("/search/artists?q=%s&limit=%d", url.QueryEscape(query), limit)
	var res SearchArtistsResponse
	if err := c.get(ctx, endpoint, &res); err != nil {
		return nil, err
	}
	return res.Artists, nil
}

// GetRelease fetches a release and its tracks by ID
func (c *Client) GetRelease(ctx context.Context, releaseID string) (*MonochromeRelease, error) {
	endpoint := fmt.Sprintf("/releases/%s", url.PathEscape(releaseID))
	var rel MonochromeRelease
	if err := c.get(ctx, endpoint, &rel); err != nil {
		return nil, err
	}
	return &rel, nil
}

// GetArtist fetches an artist profile, discography, and top tracks by ID
func (c *Client) GetArtist(ctx context.Context, artistID string) (*MonochromeArtistDetail, error) {
	endpoint := fmt.Sprintf("/artists/%s", url.PathEscape(artistID))
	var art MonochromeArtistDetail
	if err := c.get(ctx, endpoint, &art); err != nil {
		return nil, err
	}
	return &art, nil
}

// GetStreamURL returns the direct FLAC audio stream URL
func (c *Client) GetStreamURL(trackID string) string {
	return fmt.Sprintf("%s/track/%s", c.baseURL, url.PathEscape(trackID))
}

// IsStreamHealthy returns false while the Monochrome stream circuit breaker is open.
func (c *Client) IsStreamHealthy() bool {
	c.mu.RLock()
	blockedUntil := c.streamBlockedUntil
	c.mu.RUnlock()
	return blockedUntil.IsZero() || time.Now().After(blockedUntil)
}

func (c *Client) tripStreamCircuitBreaker(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if now.After(c.streamBlockedUntil) {
		log.Printf("[MONOCHROME] ⚠️ %s. Stream circuit breaker open for 5m (skipping in 0ms).", reason)
	}
	c.streamBlockedUntil = now.Add(5 * time.Minute)
	c.streamBlockReason = reason
}

// CheckTrackStream sends a HEAD request to verify that the track is streamable.
// Trips a 5-minute circuit breaker on 401/403 (e.g. SESSION_REQUIRED) so fallbacks proceed in 0ms.
func (c *Client) CheckTrackStream(ctx context.Context, trackID string) (int64, error) {
	c.mu.RLock()
	blockedUntil := c.streamBlockedUntil
	blockReason := c.streamBlockReason
	c.mu.RUnlock()
	if !blockedUntil.IsZero() && time.Now().Before(blockedUntil) {
		return 0, fmt.Errorf("monochrome stream circuit breaker open: %s", blockReason)
	}

	u := c.GetStreamURL(trackID)
	req, err := http.NewRequestWithContext(ctx, "HEAD", u, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", "SubStream/1.0 (Monochrome Provider)")

	client := c.streamCheckClient
	if client == nil {
		client = c.httpClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		c.tripStreamCircuitBreaker(fmt.Sprintf("stream endpoint returned HTTP %d (session/auth required)", resp.StatusCode))
		return 0, fmt.Errorf("track %s stream returned status %d", trackID, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return 0, fmt.Errorf("track %s stream returned status %d", trackID, resp.StatusCode)
	}

	contentLength, _ := strconv.ParseInt(resp.Header.Get("Content-Length"), 10, 64)
	return contentLength, nil
}
