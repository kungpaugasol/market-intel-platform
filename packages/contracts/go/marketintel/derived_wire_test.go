package marketintel

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	marketintelv1 "github.com/kungpaugasol/market-intel-platform/packages/contracts/gen/go/market_intel/v1"
	"google.golang.org/protobuf/proto"
)

// This test shares testdata/derived_event_vectors.json with the Python suite.
// Matching deterministic bytes proves both runtimes agree on field numbers,
// types, map/list encoding, and ID derivation for derived contracts.

type derivedVectors struct {
	Version     int `json:"version"`
	SignalEvent struct {
		Fields struct {
			EntityID         string            `json:"entity_id"`
			SignalType       string            `json:"signal_type"`
			Value            float64           `json:"value"`
			Confidence       float64           `json:"confidence"`
			WindowStartTsUS  int64             `json:"window_start_ts_us"`
			WindowEndTsUS    int64             `json:"window_end_ts_us"`
			ComputedTsUS     int64             `json:"computed_ts_us"`
			WatermarkUS      int64             `json:"watermark_us"`
			ModelVersion     string            `json:"model_version"`
			UpstreamEventIDs []string          `json:"upstream_event_ids"`
			Metadata         map[string]string `json:"metadata"`
		} `json:"fields"`
		ExpectedID      string `json:"expected_id"`
		ExpectedWireHex string `json:"expected_wire_hex"`
	} `json:"signal_event"`
	OpportunityEvent struct {
		Fields struct {
			Strategy        string            `json:"strategy"`
			Subject         string            `json:"subject"`
			RankingScore    float64           `json:"ranking_score"`
			Horizon         string            `json:"horizon"`
			SignalIDs       []string          `json:"signal_ids"`
			Rationale       string            `json:"rationale"`
			ComputedTsUS    int64             `json:"computed_ts_us"`
			WindowStartTsUS int64             `json:"window_start_ts_us"`
			WindowEndTsUS   int64             `json:"window_end_ts_us"`
			WatermarkUS     int64             `json:"watermark_us"`
			ModelVersion    string            `json:"model_version"`
			Metadata        map[string]string `json:"metadata"`
		} `json:"fields"`
		ExpectedID      string `json:"expected_id"`
		ExpectedWireHex string `json:"expected_wire_hex"`
	} `json:"opportunity_event"`
}

func loadDerivedVectors(t *testing.T) derivedVectors {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/derived_event_vectors.json")
	if err != nil {
		t.Fatalf("read derived vectors: %v", err)
	}
	var vectors derivedVectors
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatalf("parse derived vectors: %v", err)
	}
	if vectors.Version != 1 {
		t.Fatalf("derived vector version = %d, want 1", vectors.Version)
	}
	return vectors
}

func TestDerivedSignalEventWireParity(t *testing.T) {
	vectors := loadDerivedVectors(t)
	fields := vectors.SignalEvent.Fields

	id, err := SignalID(fields.SignalType, fields.EntityID, fields.WindowEndTsUS, fields.ModelVersion)
	if err != nil {
		t.Fatalf("SignalID: %v", err)
	}
	if id != vectors.SignalEvent.ExpectedID {
		t.Fatalf("SignalID = %q, want %q", id, vectors.SignalEvent.ExpectedID)
	}

	message := &marketintelv1.SignalEvent{
		SignalId:         id,
		EntityId:         fields.EntityID,
		SignalType:       fields.SignalType,
		Value:            fields.Value,
		Confidence:       fields.Confidence,
		WindowStartTsUs:  fields.WindowStartTsUS,
		WindowEndTsUs:    fields.WindowEndTsUS,
		ComputedTsUs:     fields.ComputedTsUS,
		ModelVersion:     fields.ModelVersion,
		UpstreamEventIds: fields.UpstreamEventIDs,
		SchemaVersion:    "1.0",
		Metadata:         fields.Metadata,
		WatermarkUs:      fields.WatermarkUS,
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
	if err != nil {
		t.Fatalf("marshal signal: %v", err)
	}
	if got := hex.EncodeToString(raw); got != vectors.SignalEvent.ExpectedWireHex {
		t.Fatalf("signal wire mismatch:\n got %s\nwant %s", got, vectors.SignalEvent.ExpectedWireHex)
	}

	decoded := &marketintelv1.SignalEvent{}
	if err := proto.Unmarshal(raw, decoded); err != nil {
		t.Fatalf("unmarshal signal: %v", err)
	}
	if !proto.Equal(message, decoded) {
		t.Fatal("decoded signal differs from encoded message")
	}
}

func TestDerivedOpportunityEventWireParity(t *testing.T) {
	vectors := loadDerivedVectors(t)
	fields := vectors.OpportunityEvent.Fields

	id, err := OpportunityID(
		fields.Strategy,
		fields.Subject,
		fields.Horizon,
		fields.ComputedTsUS,
		fields.ModelVersion,
	)
	if err != nil {
		t.Fatalf("OpportunityID: %v", err)
	}
	if id != vectors.OpportunityEvent.ExpectedID {
		t.Fatalf("OpportunityID = %q, want %q", id, vectors.OpportunityEvent.ExpectedID)
	}

	message := &marketintelv1.OpportunityEvent{
		OpportunityId:   id,
		Subject:         fields.Subject,
		RankingScore:    fields.RankingScore,
		Horizon:         fields.Horizon,
		SignalIds:       fields.SignalIDs,
		Rationale:       fields.Rationale,
		ComputedTsUs:    fields.ComputedTsUS,
		ModelVersion:    fields.ModelVersion,
		SchemaVersion:   "1.0",
		Strategy:        fields.Strategy,
		Metadata:        fields.Metadata,
		WindowStartTsUs: fields.WindowStartTsUS,
		WindowEndTsUs:   fields.WindowEndTsUS,
		WatermarkUs:     fields.WatermarkUS,
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
	if err != nil {
		t.Fatalf("marshal opportunity: %v", err)
	}
	if got := hex.EncodeToString(raw); got != vectors.OpportunityEvent.ExpectedWireHex {
		t.Fatalf(
			"opportunity wire mismatch:\n got %s\nwant %s",
			got,
			vectors.OpportunityEvent.ExpectedWireHex,
		)
	}

	decoded := &marketintelv1.OpportunityEvent{}
	if err := proto.Unmarshal(raw, decoded); err != nil {
		t.Fatalf("unmarshal opportunity: %v", err)
	}
	if !proto.Equal(message, decoded) {
		t.Fatal("decoded opportunity differs from encoded message")
	}
}
