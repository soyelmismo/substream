package qobuz

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"go.senan.xyz/gonic/db"
	"go.senan.xyz/gonic/provider"
	"go.senan.xyz/gonic/server/ctrlsubsonic/spec"
	"go.senan.xyz/gonic/server/ctrlsubsonic/specid"
)

// Provider implements provider.MusicProvider for Qobuz
type Provider struct {
	client *Client
	worker *BackgroundWorker
}

// Ensure Provider implements provider.MusicProvider and provider.ISRCResolver
var (
	_ provider.MusicProvider       = (*Provider)(nil)
	_ provider.ISRCResolver        = (*Provider)(nil)
	_ provider.StreamHealthChecker = (*Provider)(nil)
)

// New creates a new Qobuz Provider
func New(opts ClientOptions) *Provider {
	client := NewClient(opts)
	var worker *BackgroundWorker
	if opts.DB != nil {
		worker = NewBackgroundWorker(opts.DB, client.Pool(), client.appID, client.appSecret, 1*time.Hour)
		worker.Start()
	}
	return &Provider{
		client: client,
		worker: worker,
	}
}

func (p *Provider) ID() string {
	return "qb"
}

// ResetCircuitBreaker clears any active Qobuz WAF/403 circuit breaker.
func (p *Provider) ResetCircuitBreaker() {
	if p.client != nil {
		p.client.ResetCircuitBreaker()
	}
}

func (p *Provider) IsStreamHealthy() bool {
	return p.client.IsStreamHealthy()
}

func (p *Provider) Name() string {
	return "Qobuz"
}

func (p *Provider) parseNumericID(raw string) (int64, error) {
	val, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid Qobuz numeric ID %q: %w", raw, err)
	}
	return val, nil
}

func sanitizeFilename(s string) string {
	replacer := strings.NewReplacer("/", "_", "\\", "_", ":", "_", "*", "_", "?", "_", "\"", "_", "<", "_", ">", "_", "|", "_")
	return replacer.Replace(s)
}

func parseYear(dateStr string) int {
	parts := strings.Split(dateStr, "-")
	if len(parts) > 0 && len(parts[0]) == 4 {
		y, _ := strconv.Atoi(parts[0])
		return y
	}
	return 0
}

func (p *Provider) trackToSpec(t *QobuzTrack) *spec.TrackChild {
	if t == nil {
		return nil
	}
	rawID := strconv.FormatInt(t.ID, 10)
	albumRawID := t.Album.ID
	if albumRawID == "" {
		albumRawID = "0"
	}
	artistRawID := strconv.FormatInt(t.Performer.ID, 10)
	if artistRawID == "0" {
		artistRawID = strconv.FormatInt(t.Album.Artist.ID, 10)
	}

	artistName := t.Performer.Name
	if artistName == "" {
		artistName = t.Album.Artist.Name
	}

	contentType := "audio/flac"
	suffix := "flac"
	bitrate := 1411
	if t.Hires {
		bitrate = 4608 // 24/96 avg
	}

	trackID := &specid.ID{URI: fmt.Sprintf("qb:tr:%s", rawID)}
	albumID := &specid.ID{URI: fmt.Sprintf("qb:al:%s", albumRawID)}
	artistID := &specid.ID{URI: fmt.Sprintf("qb:ar:%s", artistRawID)}
	coverID := &specid.ID{URI: fmt.Sprintf("qb:al:%s", albumRawID)}

	safeArtist := sanitizeFilename(artistName)
	safeTitle := sanitizeFilename(t.Title)
	path := fmt.Sprintf("audio/%s/%02d. %s - %s.%s", safeArtist, t.TrackNumber, safeArtist, safeTitle, suffix)

	return &spec.TrackChild{
		ID:          trackID,
		Title:       t.Title,
		Album:       t.Album.Title,
		AlbumID:     albumID,
		Artist:      artistName,
		ArtistID:    artistID,
		ParentID:    albumID,
		CoverID:     coverID,
		TrackNumber: t.TrackNumber,
		DiscNumber:  t.MediaNumber,
		Duration:    t.Duration,
		Bitrate:     bitrate,
		ContentType: contentType,
		Suffix:      suffix,
		Size:        t.Duration * 176400,
		IsDir:       false,
		Type:        "music",
		Path:        path,
		Year:        parseYear(t.ReleaseDateOriginal),
	}
}

func (p *Provider) albumToSpec(a *QobuzAlbum) *spec.Album {
	if a == nil {
		return nil
	}
	albumID := &specid.ID{URI: fmt.Sprintf("qb:al:%s", a.ID)}
	coverID := &specid.ID{URI: fmt.Sprintf("qb:al:%s", a.ID)}
	artistRawID := strconv.FormatInt(a.Artist.ID, 10)
	artistID := &specid.ID{URI: fmt.Sprintf("qb:ar:%s", artistRawID)}

	return &spec.Album{
		ID:         albumID,
		ParentID:   artistID,
		Name:       a.Title,
		Artist:     a.Artist.Name,
		ArtistID:   artistID,
		CoverID:    coverID,
		TrackCount: a.TracksCount,
		Duration:   a.Duration,
		Year:       parseYear(a.ReleaseDateOriginal),
	}
}

func (p *Provider) artistToSpec(a *QobuzArtist) *spec.Artist {
	if a == nil {
		return nil
	}
	rawID := strconv.FormatInt(a.ID, 10)
	id := &specid.ID{URI: fmt.Sprintf("qb:ar:%s", rawID)}
	coverID := &specid.ID{URI: fmt.Sprintf("qb:ar:%s", rawID)}
	return &spec.Artist{
		ID:      id,
		Name:    a.Name,
		CoverID: coverID,
	}
}

func (p *Provider) GetTrack(ctx context.Context, rawID string) (*spec.TrackChild, error) {
	id, err := p.parseNumericID(rawID)
	if err != nil {
		return nil, err
	}
	t, err := p.client.GetTrack(ctx, id)
	if err != nil {
		return nil, err
	}
	return p.trackToSpec(t), nil
}

func (p *Provider) GetTracksBatch(ctx context.Context, rawIDs []string) []*spec.TrackChild {
	res := make([]*spec.TrackChild, len(rawIDs))
	for i, raw := range rawIDs {
		t, err := p.GetTrack(ctx, raw)
		if err == nil {
			res[i] = t
		}
	}
	return res
}

func (p *Provider) GetAlbum(ctx context.Context, rawID string) (*spec.Album, error) {
	a, err := p.client.GetAlbum(ctx, rawID)
	if err != nil {
		return nil, err
	}
	albumSpec := p.albumToSpec(a)
	return albumSpec, nil
}

func (p *Provider) GetArtist(ctx context.Context, rawID string) (*spec.Artist, error) {
	id, err := p.parseNumericID(rawID)
	if err != nil {
		return nil, err
	}
	a, err := p.client.GetArtist(ctx, id, "albums")
	if err != nil {
		return nil, err
	}
	return p.artistToSpec(a), nil
}

func (p *Provider) GetArtistAlbums(ctx context.Context, rawID string, skipTracks bool) ([]*spec.Album, []*spec.TrackChild, error) {
	id, err := p.parseNumericID(rawID)
	if err != nil {
		return nil, nil, err
	}
	a, err := p.client.GetArtist(ctx, id, "albums")
	if err != nil {
		return nil, nil, err
	}

	albums := make([]*spec.Album, 0, len(a.Albums.Items))
	for _, alb := range a.Albums.Items {
		albums = append(albums, p.albumToSpec(&alb))
	}

	var tracks []*spec.TrackChild
	if !skipTracks {
		tracks = make([]*spec.TrackChild, 0, len(a.Tracks.Items))
		for _, trk := range a.Tracks.Items {
			tracks = append(tracks, p.trackToSpec(&trk))
		}
	}

	return albums, tracks, nil
}

func (p *Provider) SearchTracks(ctx context.Context, query string, limit, offset int) ([]*spec.TrackChild, error) {
	items, err := p.client.SearchTracks(ctx, query, limit, offset)
	if err != nil {
		return nil, err
	}
	res := make([]*spec.TrackChild, 0, len(items))
	for i := range items {
		res = append(res, p.trackToSpec(&items[i]))
	}
	return res, nil
}

func (p *Provider) SearchAlbums(ctx context.Context, query string, limit, offset int) ([]*spec.Album, error) {
	items, err := p.client.SearchAlbums(ctx, query, limit, offset)
	if err != nil {
		return nil, err
	}
	res := make([]*spec.Album, 0, len(items))
	for _, a := range items {
		res = append(res, p.albumToSpec(&a))
	}
	return res, nil
}

func (p *Provider) SearchArtists(ctx context.Context, query string, limit, offset int) ([]*spec.Artist, error) {
	items, err := p.client.SearchArtists(ctx, query, limit, offset)
	if err != nil {
		return nil, err
	}
	res := make([]*spec.Artist, 0, len(items))
	for _, a := range items {
		res = append(res, p.artistToSpec(&a))
	}
	return res, nil
}

func (p *Provider) Search(ctx context.Context, query string, limit, offset int) (*provider.SearchResults, error) {
	tracks, _ := p.SearchTracks(ctx, query, limit, offset)
	albums, _ := p.SearchAlbums(ctx, query, limit, offset)
	artists, _ := p.SearchArtists(ctx, query, limit, offset)

	return &provider.SearchResults{
		Tracks:  tracks,
		Albums:  albums,
		Artists: artists,
	}, nil
}

func (p *Provider) GetStreamURL(ctx context.Context, rawID string, quality string, clientIP string) (string, error) {
	id, err := p.parseNumericID(rawID)
	if err != nil {
		return "", err
	}
	return p.client.GetStreamURL(ctx, id, quality)
}

func (p *Provider) GetCoverURL(coverID string, size int) string {
	if strings.HasPrefix(coverID, "http") {
		return coverID
	}
	return fmt.Sprintf("https://static.qobuz.com/images/covers/%s", coverID)
}

func (p *Provider) GetLyrics(ctx context.Context, rawID string) (*spec.StructuredLyrics, error) {
	return nil, fmt.Errorf("qobuz lyrics not supported")
}

func (p *Provider) GetTopTracks(ctx context.Context, limit int) ([]*spec.TrackChild, error) {
	return p.SearchTracks(ctx, "top", limit, 0)
}

func (p *Provider) GetArtistTopTracks(ctx context.Context, artistRawID string, limit int) ([]*spec.TrackChild, error) {
	id, err := p.parseNumericID(artistRawID)
	if err != nil {
		return nil, err
	}
	a, err := p.client.GetArtist(ctx, id, "tracks")
	if err != nil {
		return nil, err
	}
	count := len(a.Tracks.Items)
	if count > limit && limit > 0 {
		count = limit
	}
	res := make([]*spec.TrackChild, 0, count)
	for i := 0; i < count; i++ {
		res = append(res, p.trackToSpec(&a.Tracks.Items[i]))
	}
	return res, nil
}

func (p *Provider) GetSimilarArtists(ctx context.Context, artistRawID string) ([]*spec.Artist, error) {
	return nil, nil
}

func (p *Provider) GetRecommendations(ctx context.Context, trackRawID string) ([]*spec.TrackChild, error) {
	return nil, nil
}

// GetTrackByISRC looks up a Qobuz track by its international standard recording code
func (p *Provider) GetTrackByISRC(ctx context.Context, isrc string) (*spec.TrackChild, error) {
	t, err := p.client.SearchByISRC(ctx, isrc)
	if err != nil {
		return nil, err
	}
	return p.trackToSpec(t), nil
}

// SyncAccounts synchronizes active accounts with the underlying client
func (p *Provider) SyncAccounts(accounts []*db.QobuzAccount) {
	p.client.SyncAccounts(accounts)
}

// SetDB updates the database reference on the underlying client
func (p *Provider) SetDB(dbc *db.DB) {
	p.client.SetDB(dbc)
}

// StartBackgroundMaintenance starts periodic account validation with a custom interval
func (p *Provider) StartBackgroundMaintenance(interval time.Duration) {
	if p.worker != nil {
		p.worker.Stop()
	}
	if p.client != nil && p.client.pool != nil && p.client.pool.db != nil {
		p.worker = NewBackgroundWorker(p.client.pool.db, p.client.Pool(), p.client.appID, p.client.appSecret, interval)
		p.worker.Start()
	}
}

// Close terminates any background workers
func (p *Provider) Close() {
	if p.worker != nil {
		p.worker.Stop()
	}
}

// SetCredentials updates the application ID and application secret dynamically
func (p *Provider) SetCredentials(appID, appSecret string) {
	if p.client != nil {
		p.client.SetCredentials(appID, appSecret)
	}
	if p.worker != nil {
		p.worker.appID = appID
		p.worker.appSecret = appSecret
	}
}

// Client returns the underlying Qobuz client
func (p *Provider) Client() *Client {
	return p.client
}

func cleanMatchString(s string) string {
	s = strings.ToLower(s)
	var out strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == ' ' {
			out.WriteRune(r)
		} else {
			out.WriteRune(' ')
		}
	}
	return strings.Join(strings.Fields(out.String()), " ")
}

// MatchTrackByMetadata matches a track by artist, title, and duration for cross-provider fallback
func (p *Provider) MatchTrackByMetadata(ctx context.Context, artist, title string, expectedDuration int) (*spec.TrackChild, error) {
	q := strings.TrimSpace(fmt.Sprintf("%s %s", artist, title))
	tracks, err := p.SearchTracks(ctx, q, 15, 0)
	if (err != nil || len(tracks) == 0) && title != "" {
		tracks, err = p.SearchTracks(ctx, title, 15, 0)
	}
	if err != nil || len(tracks) == 0 {
		return nil, fmt.Errorf("no qobuz tracks found for %q: %v", q, err)
	}

	normTargetArtist := cleanMatchString(artist)
	normTargetTitle := cleanMatchString(title)
	isSnippet := expectedDuration > 0 && expectedDuration <= 35

	var bestTrack *spec.TrackChild
	bestScore := -1

	for _, t := range tracks {
		if t == nil {
			continue
		}
		normCandArtist := cleanMatchString(t.Artist)
		normCandTitle := cleanMatchString(t.Title)

		titleMatches := normCandTitle == normTargetTitle ||
			(normTargetTitle != "" && strings.Contains(normCandTitle, normTargetTitle)) ||
			(normCandTitle != "" && strings.Contains(normTargetTitle, normCandTitle))

		artistMatches := normCandArtist == normTargetArtist ||
			(normTargetArtist != "" && strings.Contains(normCandArtist, normTargetArtist)) ||
			(normCandArtist != "" && strings.Contains(normTargetArtist, normCandArtist)) ||
			normTargetArtist == ""

		score := 0
		if titleMatches {
			score += 50
			if normCandTitle == normTargetTitle {
				score += 20
			}
		}
		if artistMatches {
			score += 30
		}

		if expectedDuration > 0 && t.Duration > 0 {
			diff := t.Duration - expectedDuration
			if diff < 0 {
				diff = -diff
			}
			if isSnippet {
				score += 20
			} else if diff <= 3 {
				score += 40
			} else if diff <= 8 {
				score += 25
			} else if diff <= 15 {
				score += 10
			} else if diff > 30 {
				score -= 30
			}
		}

		if score > bestScore {
			bestScore = score
			bestTrack = t
		}
	}

	if bestTrack == nil || bestScore < 40 {
		return nil, fmt.Errorf("no suitable qobuz match for %q by %q (best score %d)", title, artist, bestScore)
	}

	log.Printf("[QOBUZ] ✅ Matched track %q by %q with Qobuz track %s (score %d)", title, artist, bestTrack.ID.RawID(), bestScore)
	return bestTrack, nil
}
