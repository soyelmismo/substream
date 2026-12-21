package ctrlsubsonic

import (
	"regexp"
	"testing"
)

func TestDefaultInternetRadioStationIDsAreTempusSafe(t *testing.T) {
	safeID := regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	if len(defaultInternetRadioStations) == 0 {
		t.Fatal("expected non-empty defaultInternetRadioStations")
	}
	for _, st := range defaultInternetRadioStations {
		if st == nil || st.ID == nil {
			t.Fatal("nil radio station or ID")
		}
		id := st.ID.String()
		if !safeID.MatchString(id) {
			t.Errorf("radio station %q has unsafe ID %q (must match %s)", st.Name, id, safeID.String())
		}
	}
}
