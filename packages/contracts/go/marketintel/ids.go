package marketintel

// Deterministic identifiers shared by the Go ingestion plane and the Python
// compute/batch planes. The byte-level algorithm MUST stay in lock-step with
// packages/contracts/src/market_intel_contracts/ids.py:
//
//	sha256(domain || 0x00 || for each part: uint32_be(len) || part)
//
// and the first 32 hex characters are used. IDs are the deduplication keys, so
// live and batch records deriving the same inputs collapse on write.

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"unicode"
)

const idHexLen = 32

func digest(domain string, parts ...string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	_, _ = h.Write([]byte{0})
	var length [4]byte
	for _, part := range parts {
		binary.BigEndian.PutUint32(length[:], uint32(len(part)))
		_, _ = h.Write(length[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))[:idHexLen]
}

func requireStr(name, value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", errors.New(name + " must be a non-empty string")
	}
	return trimmed, nil
}

func requireUS(name string, value int64) error {
	if value <= 0 {
		return errors.New(name + " must be a positive UTC epoch-microseconds int")
	}
	return nil
}

// containsSpace mirrors Python's “any(ch.isspace() for ch in s)“ so that an
// entity such as "AA\u00a0BB" is rejected identically in both planes.
func containsSpace(s string) bool {
	for _, r := range s {
		if unicode.IsSpace(r) {
			return true
		}
	}
	return false
}

// CanonicalEntityID returns the canonical uppercase entity id, optionally
// prefixed with a venue (e.g. "XNAS:AAPL").
func CanonicalEntityID(symbol string, venue ...string) (string, error) {
	normalized, err := requireStr("symbol", symbol)
	if err != nil {
		return "", err
	}
	normalized = strings.ToUpper(normalized)
	if containsSpace(normalized) {
		return "", errors.New("symbol must not contain whitespace")
	}
	if len(venue) == 0 || venue[0] == "" {
		return normalized, nil
	}
	normalizedVenue, err := requireStr("venue", venue[0])
	if err != nil {
		return "", err
	}
	normalizedVenue = strings.ToUpper(normalizedVenue)
	if containsSpace(normalizedVenue) {
		return "", errors.New("venue must not contain whitespace")
	}
	return normalizedVenue + ":" + normalized, nil
}

// EventID derives the deterministic MarketEvent/BatchRecord id.
//
// event_ts_us is an opaque UTC epoch-microseconds value: neither plane converts
// time zones, it hashes the decimal integer verbatim. seq is hashed as its
// unsigned decimal representation, matching Python's str(int) for seq >= 0.
func EventID(source, entityID, eventType string, eventTSUS int64, seq uint64) (string, error) {
	src, err := requireStr("source", source)
	if err != nil {
		return "", err
	}
	entity, err := requireStr("entity_id", entityID)
	if err != nil {
		return "", err
	}
	kind, err := requireStr("event_type", eventType)
	if err != nil {
		return "", err
	}
	if err := requireUS("event_ts_us", eventTSUS); err != nil {
		return "", err
	}
	return digest(
		"market_event.v1",
		src,
		entity,
		strings.ToUpper(kind),
		strconv.FormatInt(eventTSUS, 10),
		strconv.FormatUint(seq, 10),
	), nil
}

// DedupKey is the event id; the id is the deduplication key.
func DedupKey(source, entityID, eventType string, eventTSUS int64, seq uint64) (string, error) {
	return EventID(source, entityID, eventType, eventTSUS, seq)
}

// SignalID derives the deterministic SignalEvent id.
func SignalID(signalType, entityID string, windowEndTSUS int64, modelVersion string) (string, error) {
	kind, err := requireStr("signal_type", signalType)
	if err != nil {
		return "", err
	}
	entity, err := requireStr("entity_id", entityID)
	if err != nil {
		return "", err
	}
	if err := requireUS("window_end_ts_us", windowEndTSUS); err != nil {
		return "", err
	}
	model, err := requireStr("model_version", modelVersion)
	if err != nil {
		return "", err
	}
	return digest("signal_event.v1", kind, entity, strconv.FormatInt(windowEndTSUS, 10), model), nil
}

// OpportunityID derives the deterministic OpportunityEvent id.
//
// computedTSUS is wall-clock metadata and is intentionally excluded from the
// digest; it is still validated so callers cannot pass a malformed timestamp.
// The domain is v2 because Stage 3 changed the underlying byte stream.
func OpportunityID(strategy, subject, horizon string, computedTSUS int64, modelVersion string) (string, error) {
	strat, err := requireStr("strategy", strategy)
	if err != nil {
		return "", err
	}
	subj, err := requireStr("subject", subject)
	if err != nil {
		return "", err
	}
	hor, err := requireStr("horizon", horizon)
	if err != nil {
		return "", err
	}
	if err := requireUS("computed_ts_us", computedTSUS); err != nil {
		return "", err
	}
	model, err := requireStr("model_version", modelVersion)
	if err != nil {
		return "", err
	}
	return digest(
		"opportunity_event.v2",
		strat,
		subj,
		hor,
		model,
	), nil
}
