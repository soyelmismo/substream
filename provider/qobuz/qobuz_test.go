package qobuz

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
)

func TestQobuzSignature(t *testing.T) {
	client := NewClient(ClientOptions{
		AppID:     "712109809",
		AppSecret: "589be88e4538daea11f509d29e4a23b1",
	})

	params := url.Values{
		"query": {"USAT21400808"},
		"limit": {"5"},
	}
	ts := "1788445000"
	sig := client.qobuzRequestSignature("track/search", params, ts)
	if len(sig) != 32 {
		t.Fatalf("expected 32 hex char MD5, got %s (len %d)", sig, len(sig))
	}
}

func TestQobuzProviderBasic(t *testing.T) {
	prov := New(ClientOptions{})
	if prov.ID() != "qb" {
		t.Errorf("expected ID 'qb', got %s", prov.ID())
	}
	if prov.Name() != "Qobuz" {
		t.Errorf("expected Name 'Qobuz', got %s", prov.Name())
	}
}

func TestQobuzSearchLive(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live test in short mode")
	}

	prov := New(ClientOptions{})
	res, err := prov.SearchTracks(context.Background(), "USAT21400808", 1, 0)
	if err != nil {
		t.Logf("Live Qobuz search error (network dependent): %v", err)
		return
	}
	if len(res) == 0 {
		t.Logf("No results returned for ISRC USAT21400808")
		return
	}
	track := res[0]
	if track.Title != "Fire Away (with Kid Harpoon)" {
		t.Errorf("unexpected track title: %s", track.Title)
	}
	if track.ID.Provider() != "qb" {
		t.Errorf("expected provider 'qb', got %s", track.ID.Provider())
	}

	streamURL, err := prov.GetStreamURL(context.Background(), track.ID.RawID(), "LOSSLESS", "")
	t.Logf("Qobuz stream resolution for %s (%s): url=%q, err=%v", track.Title, track.ID.RawID(), streamURL, err)
}

func TestLiveQobuzUserGet(t *testing.T) {
	tok := os.Getenv("QOBUZ_TOKEN")
	appID := os.Getenv("SUBSTREAM_QOBUZ_APP_ID")
	appSecret := os.Getenv("SUBSTREAM_QOBUZ_APP_SECRET")
	if tok == "" {
		t.Skip("skipping test: QOBUZ_TOKEN not set")
	}

	client := NewClient(ClientOptions{
		AppID:         appID,
		AppSecret:     appSecret,
		UserAuthToken: tok,
	})

	var res map[string]interface{}
	err := client.doSignedRequest(context.Background(), "user/get", nil, &res)
	if err != nil {
		t.Fatalf("user/get request failed: %v", err)
	}
	t.Logf("user/get response: %+v", res)
}

func TestLiveQobuzGetStreamURL(t *testing.T) {
	tok := os.Getenv("QOBUZ_TOKEN")
	appID := os.Getenv("SUBSTREAM_QOBUZ_APP_ID")
	appSecret := os.Getenv("SUBSTREAM_QOBUZ_APP_SECRET")
	if tok == "" {
		t.Skip("skipping test: QOBUZ_TOKEN not set")
	}

	client := NewClient(ClientOptions{
		AppID:         appID,
		AppSecret:     appSecret,
		UserAuthToken: tok,
	})

	// Search a track to get a valid Qobuz track ID
	res, err := client.SearchTracks(context.Background(), "daft punk one more time", 1, 0)
	if err != nil || len(res) == 0 {
		t.Fatalf("search track failed: %v", err)
	}
	track := res[0]
	t.Logf("Found track: %d (%s by %s, hires=%v)", track.ID, track.Title, track.Performer.Name, track.Hires)

	url, err := client.GetStreamURL(context.Background(), track.ID, "LOSSLESS")
	if err != nil {
		t.Fatalf("GetStreamURL failed: %v", err)
	}
	t.Logf("Successfully acquired raw FLAC stream URL: %s", url)
}

func TestQobuzMatchTrackByMetadataSweetTrip(t *testing.T) {
	prov := New(ClientOptions{})
	ctx := context.Background()

	matched, err := prov.MatchTrackByMetadata(ctx, "Sweet Trip", "Conservation of Two", 180)
	if err != nil {
		t.Fatalf("MatchTrackByMetadata failed: %v", err)
	}
	if matched == nil {
		t.Fatalf("expected matched track, got nil")
	}
	t.Logf("Matched track: Title=%q, Artist=%q, ID=%s", matched.Title, matched.Artist, matched.ID.String())
	if !strings.EqualFold(matched.Title, "Conservation of Two") {
		t.Errorf("expected title 'Conservation of Two', got %q", matched.Title)
	}
}

func TestQobuzGetAlbumPopulatesTracksAndCachesCover(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/album/get") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":                    "bx4z7gpu4nuyb",
			"title":                 "Visions (Remixes)",
			"duration":              1646,
			"tracks_count":          2,
			"release_date_original": "2019-06-14",
			"image": map[string]string{
				"small":     "https://static.qobuz.com/images/covers/yb/nu/bx4z7gpu4nuyb_50.jpg",
				"thumbnail": "https://static.qobuz.com/images/covers/yb/nu/bx4z7gpu4nuyb_230.jpg",
				"large":     "https://static.qobuz.com/images/covers/yb/nu/bx4z7gpu4nuyb_600.jpg",
			},
			"artist": map[string]any{
				"id":   1064193,
				"name": "Stereo:Type",
			},
			"tracks": map[string]any{
				"total": 2,
				"items": []map[string]any{
					{
						"id":           101,
						"title":        "Track One",
						"duration":     300,
						"track_number": 1,
						"media_number": 1,
						"performer":    map[string]any{"id": 1064193, "name": "Stereo:Type"},
					},
					{
						"id":           102,
						"title":        "Track Two",
						"duration":     320,
						"track_number": 2,
						"media_number": 1,
					},
				},
			},
		})
	}))
	defer srv.Close()

	prov := New(ClientOptions{BaseURL: srv.URL})
	alb, err := prov.GetAlbum(context.Background(), "bx4z7gpu4nuyb")
	if err != nil {
		t.Fatalf("GetAlbum failed: %v", err)
	}
	if len(alb.Tracks) != 2 {
		t.Fatalf("expected 2 tracks, got %d", len(alb.Tracks))
	}
	if alb.Tracks[0].Title != "Track One" || alb.Tracks[0].Album != "Visions (Remixes)" {
		t.Errorf("unexpected track[0]: %+v", alb.Tracks[0])
	}
	if alb.Tracks[1].Artist != "Stereo:Type" || alb.Tracks[1].AlbumID.String() != "qb:al:bx4z7gpu4nuyb" || alb.Tracks[1].Year != 2019 {
		t.Errorf("track[1] did not inherit album metadata: %+v", alb.Tracks[1])
	}

	gotCover := prov.GetCoverURL("qb:al:bx4z7gpu4nuyb", 300)
	wantCover := "https://static.qobuz.com/images/covers/yb/nu/bx4z7gpu4nuyb_600.jpg"
	if gotCover != wantCover {
		t.Errorf("GetCoverURL = %q, want %q", gotCover, wantCover)
	}
}

func TestQobuzGetCoverURLOnDemandFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/album/get"):
			if r.URL.Query().Get("album_id") == "missing" {
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "al123",
				"image": map[string]string{
					"large": "https://static.qobuz.com/images/covers/23/12/al123_600.jpg",
				},
			})
		case strings.HasSuffix(r.URL.Path, "/artist/get"):
			if r.URL.Query().Get("artist_id") == "200" {
				// Artist without direct image falls back to first album image
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":   200,
					"name": "Fallback Artist",
					"albums": map[string]any{
						"items": []map[string]any{
							{"id": "alb1", "image": map[string]string{"large": "https://static.qobuz.com/images/covers/01/02/alb1_600.jpg"}},
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":   100,
				"name": "Direct Artist",
				"image": map[string]string{
					"large": "https://static.qobuz.com/images/artists/covers/large/artist100.jpg",
				},
			})
		case strings.HasSuffix(r.URL.Path, "/track/get"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 999,
				"album": map[string]any{
					"id": "al999",
					"image": map[string]string{
						"large": "https://static.qobuz.com/images/covers/99/99/al999_600.jpg",
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	prov := New(ClientOptions{BaseURL: srv.URL})

	if got := prov.GetCoverURL("qb:al:al123", 300); got != "https://static.qobuz.com/images/covers/23/12/al123_600.jpg" {
		t.Errorf("album cover = %q", got)
	}
	if got := prov.GetCoverURL("qb:ar:100", 300); got != "https://static.qobuz.com/images/artists/covers/large/artist100.jpg" {
		t.Errorf("artist direct cover = %q", got)
	}
	if got := prov.GetCoverURL("qb:ar:200", 300); got != "https://static.qobuz.com/images/covers/01/02/alb1_600.jpg" {
		t.Errorf("artist album-fallback cover = %q", got)
	}
	if got := prov.GetCoverURL("qb:tr:999", 300); got != "https://static.qobuz.com/images/covers/99/99/al999_600.jpg" {
		t.Errorf("track cover = %q", got)
	}
	if got := prov.GetCoverURL("qb:al:missing", 300); got != "" {
		t.Errorf("missing cover should be empty, got %q", got)
	}
}
