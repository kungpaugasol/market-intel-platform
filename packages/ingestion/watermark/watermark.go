// Package watermark tracks the max observed event time and classifies late data.
package watermark

import (
	"sync"
	"time"
)

// Watermark fires when max(event_ts_us) - allowed_lateness passes a point.
type Watermark struct {
	mu                sync.Mutex
	allowedLatenessUS int64
	maxSeenUS         int64
	seen              bool
}

func New(allowedLateness time.Duration) *Watermark {
	us := allowedLateness.Microseconds()
	if us < 0 {
		us = 0
	}
	return &Watermark{allowedLatenessUS: us}
}

// Observe records an event timestamp and reports the current watermark plus
// whether the event arrived below the previous watermark (i.e. is late).
func (w *Watermark) Observe(eventTSUS int64) (watermarkUS int64, late bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.seen {
		previous := w.maxSeenUS - w.allowedLatenessUS
		if previous < 0 {
			previous = 0
		}
		late = eventTSUS < previous
	}
	if !w.seen || eventTSUS > w.maxSeenUS {
		w.maxSeenUS = eventTSUS
		w.seen = true
	}
	watermarkUS = w.maxSeenUS - w.allowedLatenessUS
	if watermarkUS < 0 {
		watermarkUS = 0
	}
	return watermarkUS, late
}

// Current returns the watermark without observing a new event.
func (w *Watermark) Current() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.seen {
		return 0
	}
	wm := w.maxSeenUS - w.allowedLatenessUS
	if wm < 0 {
		return 0
	}
	return wm
}
