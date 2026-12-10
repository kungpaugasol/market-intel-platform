package watermark

import (
	"testing"
	"time"
)

func TestWatermarkAdvances(t *testing.T) {
	w := New(10 * time.Second)
	if wm, late := w.Observe(100_000_000); wm != 90_000_000 || late {
		t.Fatalf("first observe = (%d, %v), want (90000000, false)", wm, late)
	}
	if wm, late := w.Observe(130_000_000); wm != 120_000_000 || late {
		t.Fatalf("second observe = (%d, %v), want (120000000, false)", wm, late)
	}
	if got := w.Current(); got != 120_000_000 {
		t.Fatalf("Current = %d, want 120000000", got)
	}
}

func TestWatermarkMarksLateData(t *testing.T) {
	w := New(1 * time.Second)
	w.Observe(10_000_000)
	// watermark is now 9s; an event at 8s is late, at 9.5s is not.
	if _, late := w.Observe(8_000_000); !late {
		t.Fatal("expected event at 8s to be late")
	}
	if _, late := w.Observe(9_500_000); late {
		t.Fatal("expected event at 9.5s not to be late")
	}
}

func TestZeroLateness(t *testing.T) {
	w := New(0)
	w.Observe(5)
	if _, late := w.Observe(5); late {
		t.Fatal("same timestamp should not be late with zero lateness")
	}
	if _, late := w.Observe(4); !late {
		t.Fatal("older timestamp should be late")
	}
}
