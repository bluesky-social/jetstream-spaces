package segment

import (
	"fmt"
	"unicode/utf8"

	"github.com/jcalabro/atmos/cbor"
)

// ScopeData is the service-owned lifecycle payload of a KindScope row. The
// outer Event carries space, original author (for repoRemoved), seq and time.
// LastKnownRev is historical source state, never an authored removal revision.
type ScopeData struct {
	Operation    string
	Cause        string
	LastKnownRev string
}

func validateScope(data ScopeData) error {
	if data.Operation != "repoRemoved" && data.Operation != "spaceDeleted" {
		return fmt.Errorf("segment: invalid scope operation %q", data.Operation)
	}
	if !utf8.ValidString(data.Cause) || !utf8.ValidString(data.LastKnownRev) {
		return fmt.Errorf("segment: scope strings must be valid UTF-8")
	}
	return nil
}

// MarshalScope returns canonical DAG-CBOR containing only operation and the
// optional cause/lastKnownRev fields. It does not fabricate author metadata.
func MarshalScope(data ScopeData) ([]byte, error) {
	if err := validateScope(data); err != nil {
		return nil, err
	}
	count := uint64(1)
	if data.Cause != "" {
		count++
	}
	if data.LastKnownRev != "" {
		count++
	}
	buf := cbor.AppendMapHeader(make([]byte, 0, 40+len(data.Operation)+len(data.Cause)+len(data.LastKnownRev)), count)
	// DAG-CBOR map keys are sorted by encoded length, then bytes.
	if data.Cause != "" {
		buf = cbor.AppendText(buf, "cause")
		buf = cbor.AppendText(buf, data.Cause)
	}
	buf = cbor.AppendText(buf, "operation")
	buf = cbor.AppendText(buf, data.Operation)
	if data.LastKnownRev != "" {
		buf = cbor.AppendText(buf, "lastKnownRev")
		buf = cbor.AppendText(buf, data.LastKnownRev)
	}
	return buf, nil
}

// UnmarshalScope strictly decodes the canonical lifecycle payload, rejecting
// unknown fields, non-string values, duplicate/out-of-order keys and trailers.
// Returned strings alias payload; callers must treat it as immutable.
func UnmarshalScope(payload []byte) (ScopeData, error) {
	count, pos, err := cbor.ReadMapHeader(payload, 0)
	if err != nil {
		return ScopeData{}, fmt.Errorf("segment: scope map: %w", err)
	}
	if count < 1 || count > 3 {
		return ScopeData{}, fmt.Errorf("segment: invalid scope field count %d", count)
	}
	var data ScopeData
	var prevStart, prevEnd int
	for i := uint64(0); i < count; i++ {
		start, end, next, err := cbor.ReadTextKey(payload, pos)
		if err != nil {
			return ScopeData{}, fmt.Errorf("segment: scope key: %w", err)
		}
		if i > 0 {
			if err := cbor.CheckMapKeyOrder(payload, prevStart, prevEnd, start, end); err != nil {
				return ScopeData{}, fmt.Errorf("segment: scope key order: %w", err)
			}
		}
		value, next, err := cbor.ReadText(payload, next)
		if err != nil {
			return ScopeData{}, fmt.Errorf("segment: scope value: %w", err)
		}
		switch string(payload[start:end]) {
		case "operation":
			data.Operation = value
		case "cause":
			data.Cause = value
		case "lastKnownRev":
			data.LastKnownRev = value
		default:
			return ScopeData{}, fmt.Errorf("segment: unknown scope field %q", payload[start:end])
		}
		prevStart, prevEnd, pos = start, end, next
	}
	if pos != len(payload) {
		return ScopeData{}, fmt.Errorf("segment: trailing scope bytes")
	}
	if err := validateScope(data); err != nil {
		return ScopeData{}, err
	}
	return data, nil
}
