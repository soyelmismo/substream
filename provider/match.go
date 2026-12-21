package provider

import (
	"strings"

	"go.senan.xyz/gonic/server/ctrlsubsonic/spec"
)

const (
	maxDurationDiffSeconds = 30
	minMatchScore          = 80
)

// CleanMatchString normalizes a metadata string to lowercase ASCII alphanumeric tokens.
func CleanMatchString(s string) string {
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

func primaryArtistName(artist string) string {
	lower := strings.ToLower(artist)
	for _, sep := range []string{" feat.", " feat ", " ft.", " ft ", " & ", ",", " x "} {
		if idx := strings.Index(lower, sep); idx > 0 {
			return CleanMatchString(artist[:idx])
		}
	}
	return CleanMatchString(artist)
}

func artistMetadataMatches(targetArtist, candArtist string) bool {
	normTarget := CleanMatchString(targetArtist)
	if normTarget == "" {
		return true
	}
	normCand := CleanMatchString(candArtist)
	if normCand == "" {
		return false
	}
	if normCand == normTarget ||
		strings.Contains(normCand, normTarget) ||
		strings.Contains(normTarget, normCand) {
		return true
	}
	// Handle featured/collaborator credits like "Moody Good feat. Knytro" vs "Moody Good"
	primTarget := primaryArtistName(targetArtist)
	primCand := primaryArtistName(candArtist)
	if len(primTarget) >= 3 && (primCand == primTarget || strings.Contains(normCand, primTarget)) {
		return true
	}
	if len(primCand) >= 3 && strings.Contains(normTarget, primCand) {
		return true
	}
	return false
}

// MatchBestTrack selects the best candidate track that strictly matches BOTH
// title and artist (and duration within tolerance for non-snippets).
// Returns (nil, -1) if no trustworthy candidate exists.
func MatchBestTrack(tracks []*spec.TrackChild, artist, title string, expectedDuration int) (*spec.TrackChild, int) {
	normTargetTitle := CleanMatchString(title)
	normTargetArtist := CleanMatchString(artist)
	isSnippet := expectedDuration > 0 && expectedDuration <= 35

	var bestTrack *spec.TrackChild
	bestScore := -1

	for _, t := range tracks {
		if t == nil {
			continue
		}
		normCandTitle := CleanMatchString(t.Title)
		if normTargetTitle == "" || normCandTitle == "" {
			continue
		}
		titleMatches := normCandTitle == normTargetTitle ||
			strings.Contains(normCandTitle, normTargetTitle) ||
			strings.Contains(normTargetTitle, normCandTitle)
		if !titleMatches {
			continue
		}

		if !artistMetadataMatches(artist, t.Artist) {
			continue
		}

		score := 50
		if normCandTitle == normTargetTitle {
			score += 20
		}
		score += 30
		if CleanMatchString(t.Artist) == normTargetArtist && normTargetArtist != "" {
			score += 10
		}

		if isSnippet {
			if t.Duration >= expectedDuration {
				score += 30
				if t.Duration > 40 {
					score += 10
				}
			}
		} else if expectedDuration > 0 && t.Duration > 0 {
			diff := t.Duration - expectedDuration
			if diff < 0 {
				diff = -diff
			}
			if diff > maxDurationDiffSeconds {
				continue
			}
			if diff <= 3 {
				score += 40
			} else if diff <= 8 {
				score += 25
			} else if diff <= 15 {
				score += 10
			}
		}

		if score > bestScore {
			bestScore = score
			bestTrack = t
		}
	}

	if bestTrack == nil || bestScore < minMatchScore {
		return nil, bestScore
	}
	return bestTrack, bestScore
}
