package spacesync

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream/archive"
)

func TestConcurrentReceiptsAreDurableBeforeAcknowledgementAndIsolated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	live := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "live")
	deleted := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "deleted")
	m, err := New(Options{PublicOrigin: "https://app.example", Directory: identity.NewMockDirectory(), Authorization: fixtureAuthorization(), App: testAppCaller{root: "http://127.0.0.1:1"}, PublicJetstreamURL: "http://127.0.0.1:1", DataDir: t.TempDir(), AllowLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	m.catalogue = catalogue{spaces: map[syntax.SpaceRef]struct{}{live: {}, deleted: {}}}
	launchWithdrawalRuntime(t, ctx, m.opts.DataDir, append(m.Routes(), m.PublicRoutes()...), testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	// The archive alone knows this deletion, so the batch commit itself is
	// refused and must not take the neighbouring receipts down with it.
	if err := m.state.Journal([]archive.Mutation{{Key: []byte("source/deletedSpace/" + encoded(deleted.String())), Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	writer := func(i int) syntax.DID { return syntax.DID(fmt.Sprintf("did:web:writer-%03d.example", i)) }
	batch := []*receiptRequest{
		{receipt: sourceReceipt{Space: live, Repo: writer(0)}, done: make(chan error, 1)},
		{receipt: sourceReceipt{Space: deleted, Repo: writer(1)}, done: make(chan error, 1)},
		{receipt: sourceReceipt{Space: live, Repo: writer(2)}, done: make(chan error, 1)},
	}
	m.admitReceipts(batch)
	for i, request := range batch {
		if err := <-request.done; err != nil {
			t.Fatalf("receipt %d: %v", i, err)
		}
	}

	const concurrent = 64
	var wg sync.WaitGroup
	failures := make(chan error, concurrent)
	for i := range concurrent {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.receipt(sourceReceipt{Space: live, Repo: writer(100 + i)}); err != nil {
				failures <- err
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}

	rows, err := m.state.Scan([]byte("source/receipts/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2+concurrent {
		t.Fatalf("admitted receipts=%d, want %d", len(rows), 2+concurrent)
	}
	for _, row := range rows {
		if _, found, err := m.state.GetDurable(row.Key); err != nil || !found {
			t.Fatalf("acknowledged receipt index is not durable: found=%t err=%v", found, err)
		}
		if _, found, err := m.state.GetDurable(row.Value); err != nil || !found {
			t.Fatalf("acknowledged receipt payload is not durable: found=%t err=%v", found, err)
		}
	}
	deletedRows, err := m.state.Scan([]byte("source/receipts/" + encoded(deleted.String()) + "/"))
	if err != nil {
		t.Fatal(err)
	}
	if len(deletedRows) != 0 {
		t.Fatalf("deleted space admitted %d receipts", len(deletedRows))
	}
}
