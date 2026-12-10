package marketintel

import (
	"encoding/json"
	"os"
	"testing"
)

// This test reads the same golden vectors as the Python
// tests/test_id_golden.py suite. Both planes must derive identical IDs.

type goldenFile struct {
	Version int `json:"version"`
	EventID []struct {
		Source    string `json:"source"`
		EntityID  string `json:"entity_id"`
		EventType string `json:"event_type"`
		EventTSUS int64  `json:"event_ts_us"`
		Seq       uint64 `json:"seq"`
		Expected  string `json:"expected"`
	} `json:"event_id"`
	SignalID []struct {
		SignalType    string `json:"signal_type"`
		EntityID      string `json:"entity_id"`
		WindowEndTSUS int64  `json:"window_end_ts_us"`
		ModelVersion  string `json:"model_version"`
		Expected      string `json:"expected"`
	} `json:"signal_id"`
	OpportunityID []struct {
		Strategy     string `json:"strategy"`
		Subject      string `json:"subject"`
		Horizon      string `json:"horizon"`
		ComputedTSUS int64  `json:"computed_ts_us"`
		ModelVersion string `json:"model_version"`
		Expected     string `json:"expected"`
	} `json:"opportunity_id"`
	CanonicalEntityID []struct {
		Symbol   string  `json:"symbol"`
		Venue    *string `json:"venue"`
		Expected string  `json:"expected"`
	} `json:"canonical_entity_id"`
	Invalid struct {
		EventID []struct {
			Source    string `json:"source"`
			EntityID  string `json:"entity_id"`
			EventType string `json:"event_type"`
			EventTSUS int64  `json:"event_ts_us"`
			Seq       uint64 `json:"seq"`
		} `json:"event_id"`
		CanonicalEntityID []struct {
			Symbol string  `json:"symbol"`
			Venue  *string `json:"venue"`
		} `json:"canonical_entity_id"`
	} `json:"invalid"`
}

func loadGolden(t *testing.T) goldenFile {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/id_vectors.json")
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var golden goldenFile
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatalf("parse golden vectors: %v", err)
	}
	if golden.Version != 1 {
		t.Fatalf("golden version = %d, want 1", golden.Version)
	}
	return golden
}

func TestGoldenEventIDParity(t *testing.T) {
	golden := loadGolden(t)
	if len(golden.EventID) == 0 {
		t.Fatal("golden event vectors are empty")
	}
	for i, tc := range golden.EventID {
		got, err := EventID(tc.Source, tc.EntityID, tc.EventType, tc.EventTSUS, tc.Seq)
		if err != nil {
			t.Fatalf("case %d: EventID: %v", i, err)
		}
		if got != tc.Expected {
			t.Fatalf("case %d: EventID = %q, want %q", i, got, tc.Expected)
		}
		dedup, err := DedupKey(tc.Source, tc.EntityID, tc.EventType, tc.EventTSUS, tc.Seq)
		if err != nil {
			t.Fatalf("case %d: DedupKey: %v", i, err)
		}
		if dedup != tc.Expected {
			t.Fatalf("case %d: DedupKey = %q, want %q", i, dedup, tc.Expected)
		}
	}
}

func TestGoldenSignalAndOpportunityParity(t *testing.T) {
	golden := loadGolden(t)
	if len(golden.SignalID) == 0 || len(golden.OpportunityID) == 0 {
		t.Fatal("golden signal/opportunity vectors are empty")
	}
	for i, tc := range golden.SignalID {
		got, err := SignalID(tc.SignalType, tc.EntityID, tc.WindowEndTSUS, tc.ModelVersion)
		if err != nil {
			t.Fatalf("signal case %d: %v", i, err)
		}
		if got != tc.Expected {
			t.Fatalf("signal case %d: %q, want %q", i, got, tc.Expected)
		}
	}
	for i, tc := range golden.OpportunityID {
		got, err := OpportunityID(tc.Strategy, tc.Subject, tc.Horizon, tc.ComputedTSUS, tc.ModelVersion)
		if err != nil {
			t.Fatalf("opportunity case %d: %v", i, err)
		}
		if got != tc.Expected {
			t.Fatalf("opportunity case %d: %q, want %q", i, got, tc.Expected)
		}
	}
}

func TestGoldenCanonicalEntityIDParity(t *testing.T) {
	golden := loadGolden(t)
	if len(golden.CanonicalEntityID) == 0 {
		t.Fatal("golden canonical entity vectors are empty")
	}
	for i, tc := range golden.CanonicalEntityID {
		var got string
		var err error
		if tc.Venue == nil {
			got, err = CanonicalEntityID(tc.Symbol)
		} else {
			got, err = CanonicalEntityID(tc.Symbol, *tc.Venue)
		}
		if err != nil {
			t.Fatalf("canonical case %d: %v", i, err)
		}
		if got != tc.Expected {
			t.Fatalf("canonical case %d: %q, want %q", i, got, tc.Expected)
		}
	}
}

func TestGoldenInvalidInputs(t *testing.T) {
	golden := loadGolden(t)
	for i, tc := range golden.Invalid.EventID {
		if _, err := EventID(tc.Source, tc.EntityID, tc.EventType, tc.EventTSUS, tc.Seq); err == nil {
			t.Fatalf("invalid event case %d: expected error", i)
		}
	}
	for i, tc := range golden.Invalid.CanonicalEntityID {
		var err error
		if tc.Venue == nil {
			_, err = CanonicalEntityID(tc.Symbol)
		} else {
			_, err = CanonicalEntityID(tc.Symbol, *tc.Venue)
		}
		if err == nil {
			t.Fatalf("invalid canonical case %d: expected error", i)
		}
	}
}
