//go:build integration

package segment

import (
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSealReaderRoundtripProperty(t *testing.T) {
	t.Parallel()

	iters := 30
	if !testing.Short() {
		iters = 500
	}

	r := rand.New(rand.NewPCG(42, 99))
	for it := range iters {
		dir := t.TempDir()
		path := filepath.Join(dir, "seg.jss")

		nEvents := 1 + r.IntN(50)
		maxPerBlock := 1 + r.IntN(8)

		w, err := New(Config{Path: path, MaxEventsPerBlock: maxPerBlock})
		require.NoErrorf(t, err, "iter %d", it)
		var events []Event
		for i := range nEvents {
			ev := Event{
				Seq:         uint64(i + 1),
				WitnessedAt: int64(it*1000 + i),
				Kind:        Kind(1 + r.IntN(7)),
				DID:         "did:plc:" + string(rune('a'+r.IntN(26))),
				Collection:  "app.bsky.feed." + string(rune('a'+r.IntN(5))),
				Rkey:        "k" + string(rune('a'+r.IntN(26))),
				Rev:         "rev" + string(rune('a'+r.IntN(26))),
				Payload:     []byte{byte(r.IntN(256))},
			}
			events = append(events, ev)
			full, err := w.Append(ev)
			require.NoErrorf(t, err, "iter %d append %d", it, i)
			if full {
				require.NoError(t, w.Flush())
			}
		}

		res, err := w.Seal()
		require.NoErrorf(t, err, "iter %d seal", it)
		require.EqualValues(t, len(events), res.EventCount)

		rdr, err := Open(ReaderConfig{Path: path})
		require.NoErrorf(t, err, "iter %d open", it)

		// Verify segment-level bloom: every DID we put in must come back
		// true. (False positives are allowed; we don't assert on them.)
		for _, ev := range events {
			require.Truef(t, rdr.SegmentBloom().TestString(ev.DID),
				"iter %d DID %q missing from segment bloom", it, ev.DID)
		}

		// Walk every block via DecodeBlock and reassemble the stream.
		var got []Event
		for i := range rdr.Blocks() {
			evs, err := rdr.DecodeBlock(i)
			require.NoErrorf(t, err, "iter %d block %d", it, i)
			got = append(got, evs...)
		}
		require.Lenf(t, got, len(events), "iter %d", it)
		for i := range events {
			require.Truef(t, eventsEqual(events[i], got[i]),
				"iter %d event %d mismatch", it, i)
		}

		require.NoError(t, rdr.Close())
	}
}
