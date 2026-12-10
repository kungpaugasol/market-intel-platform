package marketintel

import "testing"

func TestEventIDParityWithPython(t *testing.T) {
	got, err := EventID("feed-a", "AAPL", "TRADE", 1_700_000_000_000_000, 1)
	if err != nil {
		t.Fatalf("EventID: %v", err)
	}
	if want := "1c55f1d463aa643bd6978707c8babcf7"; got != want {
		t.Fatalf("EventID = %q, want %q", got, want)
	}
}

func TestEventIDBatchParityWithPython(t *testing.T) {
	got, err := EventID("synthetic", "AAPL", "BAR", 1_767_571_200_000_000, 0)
	if err != nil {
		t.Fatalf("EventID: %v", err)
	}
	if want := "fcb1a9f1ad356f95d386ea65a5b94d11"; got != want {
		t.Fatalf("EventID = %q, want %q", got, want)
	}
}

func TestEventIDNormalizesTypeOnly(t *testing.T) {
	a, err := EventID("feed-a", "AAPL", "trade", 1_700_000_000_000_000, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := EventID("feed-a", "AAPL", "TRADE", 1_700_000_000_000_000, 1)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("event type normalization mismatch: %q != %q", a, b)
	}
}

func TestEventIDRejectsInvalid(t *testing.T) {
	cases := []struct {
		name string
		call func() (string, error)
	}{
		{"empty source", func() (string, error) { return EventID("", "AAPL", "TRADE", 1, 0) }},
		{"empty entity", func() (string, error) { return EventID("s", "", "TRADE", 1, 0) }},
		{"zero ts", func() (string, error) { return EventID("s", "AAPL", "TRADE", 0, 0) }},
		{"negative ts", func() (string, error) { return EventID("s", "AAPL", "TRADE", -1, 0) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.call(); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestCanonicalEntityID(t *testing.T) {
	got, err := CanonicalEntityID(" aapl ")
	if err != nil || got != "AAPL" {
		t.Fatalf("CanonicalEntityID = %q, %v", got, err)
	}
	got, err = CanonicalEntityID("aapl", "xnas")
	if err != nil || got != "XNAS:AAPL" {
		t.Fatalf("CanonicalEntityID with venue = %q, %v", got, err)
	}
}

func TestSignalAndOpportunityIDParityWithPython(t *testing.T) {
	sig, err := SignalID("momentum", "AAPL", 1_700_000_000_000_000, "momentum-v1")
	if err != nil {
		t.Fatal(err)
	}
	if want := "634e959510dcf0398c64d4d2a24ed56a"; sig != want {
		t.Fatalf("SignalID = %q, want %q", sig, want)
	}
	opp, err := OpportunityID("xsec-rank", "AAPL", "1d", 1_700_000_000_000_000, "rank-v1")
	if err != nil {
		t.Fatal(err)
	}
	if want := "688d37ff3890b43480be05c5c5bfbf13"; opp != want {
		t.Fatalf("OpportunityID = %q, want %q", opp, want)
	}
}
