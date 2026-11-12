//go:build integration

package subscribe

import (
	"context"
	"sync"
	"testing"

	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/stretchr/testify/require"
)

func TestTail_ReadFrom_ConcurrentEvictionNoRace(t *testing.T) {
	t.Parallel()
	cold := func(_ context.Context, cursor uint64, _ int) ([]*Entry, uint64, error) {
		return []*Entry{newEntry(&segment.Event{Seq: cursor, Kind: segment.KindCreate, DID: "did:plc:c"})}, cursor + 1, nil
	}
	tl, w := newReadLogTail(t, 4096, cold)

	const total = 50_000
	ctx := t.Context()

	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			cursor := uint64(1)
			for cursor < total {
				batch, next, err := tl.ReadFrom(ctx, cursor, 64)
				if err != nil {
					return
				}
				for _, e := range batch {
					_ = e.Event.Seq
				}
				cursor = next
			}
		})
	}

	for range total {
		appendToWriter(t, w, &segment.Event{Kind: segment.KindCreate, DID: "did:plc:c", Payload: make([]byte, 32)})
	}
	wg.Wait()
}
