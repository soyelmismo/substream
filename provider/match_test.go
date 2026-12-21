package provider

import (
	"testing"

	"go.senan.xyz/gonic/server/ctrlsubsonic/spec"
	"go.senan.xyz/gonic/server/ctrlsubsonic/specid"
)

func TestMatchBestTrackRejectsWrongArtistSameTitle(t *testing.T) {
	tracks := []*spec.TrackChild{
		{
			ID:       &specid.ID{URI: "qb:tr:244616465"},
			Title:    "Satoshi Nakamoto",
			Artist:   "Gramatik",
			Duration: 295,
		},
	}
	got, _ := MatchBestTrack(tracks, "Moody Good", "Satoshi Nakamoto", 296)
	if got != nil {
		t.Fatalf("expected nil for mismatched artist, got %q by %q", got.Title, got.Artist)
	}
}

func TestMatchBestTrackAcceptsExactAndCollaborator(t *testing.T) {
	tracks := []*spec.TrackChild{
		{
			ID:       &specid.ID{URI: "qb:tr:1"},
			Title:    "Satoshi Nakamoto",
			Artist:   "Random HipHop",
			Duration: 296,
		},
		{
			ID:       &specid.ID{URI: "qb:tr:2"},
			Title:    "Satoshi Nakamoto",
			Artist:   "Moody Good",
			Duration: 296,
		},
	}
	got, score := MatchBestTrack(tracks, "Moody Good feat. Knytro", "Satoshi Nakamoto", 296)
	if got == nil || got.ID.URI != "qb:tr:2" {
		t.Fatalf("expected qb:tr:2, got %+v (score=%d)", got, score)
	}
}

func TestMatchBestTrackRejectsHugeDurationMismatch(t *testing.T) {
	tracks := []*spec.TrackChild{
		{
			ID:       &specid.ID{URI: "qb:tr:3"},
			Title:    "One More Time",
			Artist:   "Daft Punk",
			Duration: 600,
		},
	}
	got, _ := MatchBestTrack(tracks, "Daft Punk", "One More Time", 320)
	if got != nil {
		t.Fatalf("expected nil for >30s duration mismatch, got %+v", got)
	}
}

func TestMatchBestTrackSnippetAllowsFullDuration(t *testing.T) {
	tracks := []*spec.TrackChild{
		{
			ID:       &specid.ID{URI: "dz:tr:1"},
			Title:    "onderwaterwereld (Z1)",
			Artist:   "gladde paling",
			Duration: 73,
		},
	}
	got, _ := MatchBestTrack(tracks, "gladde paling", "onderwaterwereld (Z1)", 30)
	if got == nil || got.ID.URI != "dz:tr:1" {
		t.Fatalf("expected snippet match dz:tr:1, got %+v", got)
	}
}
