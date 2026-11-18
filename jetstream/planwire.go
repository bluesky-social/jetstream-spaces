package jetstream

import (
	"fmt"

	"github.com/bluesky-social/jetstream-spaces/jetstream/api/jetstream"
	"github.com/jcalabro/atmos/cbor"
)

// Generated decoders preserve fields but do not enforce required presence. An
// absent sealed tip must not masquerade as an empty archive at the live seam.
type checkedPlanOutput struct {
	jetstream.JetstreamPlanSnapshot_Output
}

func (out *checkedPlanOutput) UnmarshalJSON(data []byte) error {
	pos, err := cbor.ReadJSONObjectStart(data, 0)
	if err != nil {
		return err
	}
	var seen uint8
	for {
		var done bool
		pos, done = cbor.ReadJSONObjectEnd(data, pos)
		if done {
			break
		}
		key, next, err := cbor.ReadJSONKey(data, pos)
		if err != nil {
			return err
		}
		pos = next
		var bit uint8
		switch key {
		case "plannedThroughSeq":
			bit = 1
		case "sealedTipSeq":
			bit = 2
		case "segments":
			bit = 4
		case "stats":
			bit = 8
		}
		if bit != 0 {
			if seen&bit != 0 || cbor.IsJSONNull(data, pos) {
				return fmt.Errorf("jetstream: planSnapshot duplicate or null %s", key)
			}
			seen |= bit
		}
		pos, err = cbor.SkipJSONValue(data, pos)
		if err != nil {
			return err
		}
		pos = cbor.SkipJSONComma(data, pos)
	}
	if seen != 15 {
		return fmt.Errorf("jetstream: planSnapshot missing required response fields")
	}
	return out.JetstreamPlanSnapshot_Output.UnmarshalJSON(data)
}
