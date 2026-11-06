package spacesync

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstream "github.com/bluesky-social/jetstream"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/jetstream/segment"
)

// publicAccountFeedFixture gives an archive-backed account source public API
// names. Production account consumers still use the public Jetstream contract.
func publicAccountFeedFixture(t *testing.T, runtime *archive.Runtime) string {
	t.Helper()
	publicTarget, err := url.Parse("http://" + runtime.Addr())
	if err != nil {
		t.Fatal(err)
	}
	publicProxy := httputil.NewSingleHostReverseProxy(publicTarget)
	publicFeed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/xrpc/network.bsky.jetstream.getCapabilities":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"protocolVersions":[2],"formatVersions":[1,2],"requiredProtocolVersion":2,"eventKinds":["commit","identity","account","sync","scope"]}`)
			return
		case "/xrpc/network.bsky.jetstream.subscribeEvents":
			r.URL.Path = "/xrpc/network.bsky.jetstream.spaces.subscribeEvents"
		case "/xrpc/network.bsky.jetstream.getZstdDictionary":
			r.URL.Path = "/xrpc/network.bsky.jetstream.spaces.getZstdDictionary"
		default:
			http.NotFound(w, r)
			return
		}
		publicProxy.ServeHTTP(w, r)
	}))
	t.Cleanup(publicFeed.Close)
	return publicFeed.URL
}

// Controlled seams are upstream production, current-PDS status, and a public
// feed facade over the Spaces archive fixture. The facade preserves the public
// client's negotiated URLs while the backing archive uses the Spaces contract.
// Both account streams retain inclusive websocket resume after admission closes.
func TestAccountDeletionLiveResumeAndSourcePurgeAcrossSpaces(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	launch := func(source testSource, dir string) (*archive.Runtime, *archive.Sink) {
		t.Helper()
		sinks := make(chan *archive.Sink, 1)
		run := source.run
		source.run = func(ctx context.Context, sink *archive.Sink) error {
			sinks <- sink
			if run != nil {
				return run(ctx, sink)
			}
			<-ctx.Done()
			return ctx.Err()
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		runtime, err := archive.New(archive.Config{DataDir: dir, Listener: listener, Upstream: source, LogOutput: io.Discard, MaxEventsPerBlock: 2, ShutdownTimeout: 5 * time.Second})
		if err != nil {
			_ = listener.Close()
			t.Fatal(err)
		}
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- runtime.Run(runCtx) }()
		t.Cleanup(func() {
			stop()
			if err := runtime.Close(); err != nil {
				t.Error(err)
			}
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
		select {
		case sink := <-sinks:
			if err := runtime.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			return runtime, sink
		case err := <-done:
			done <- err
			t.Fatalf("runtime exited before steady source: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return nil, nil
	}
	waitFor := func(label string, predicate func() bool) {
		t.Helper()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for !predicate() {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("%s: %v", label, ctx.Err())
			}
		}
	}
	public, publicSink := launch(testSource{start: func(*archive.State) error { return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }}, t.TempDir())
	publicFeedURL := publicAccountFeedFixture(t, public)
	did := syntax.DID("did:web:writer.example")
	other := syntax.DID("did:web:other.example")
	confirmation := make(chan struct{})
	releaseConfirmation := make(chan struct{})
	var confirmationOnce sync.Once
	var releaseConfirmationOnce sync.Once
	t.Cleanup(func() { releaseConfirmationOnce.Do(func() { close(releaseConfirmation) }) })
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String() {
			t.Errorf("unexpected current-PDS request: %s", r.URL)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		confirmationOnce.Do(func() { close(confirmation) })
		select {
		case <-releaseConfirmation:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"did":"`+did.String()+`","active":false,"status":"deleted"}`)
	}))
	t.Cleanup(pds.Close)
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
	m := &Manager{
		opts: Options{PublicOrigin: "https://app.example", Directory: directory, PublicJetstreamURL: publicFeedURL, AllowLoopback: true, ReconcileInterval: time.Hour, MaxConcurrentSpaces: 1},
		wake: make(chan struct{}, 1), deletedAccounts: make(map[syntax.DID]bool), errors: make(map[string]string),
	}
	spaces := []syntax.SpaceRef{syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a"), syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b")}
	recordPayload, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record"})
	if err != nil {
		t.Fatal(err)
	}
	headKey := func(space syntax.SpaceRef, author syntax.DID) []byte {
		return []byte(repoPrefix(space, author) + "head")
	}
	private, privateSink := launch(testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			var rows []segment.Event
			var mutations []archive.Mutation
			for _, space := range spaces {
				for _, author := range []syntax.DID{did, other} {
					rows = append(rows, segment.Event{Kind: segment.KindCreate, Space: space.String(), DID: author.String(), Collection: "com.example.record", Rkey: "same", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: recordPayload})
					mutations = append(mutations, archive.Mutation{Key: headKey(space, author), Value: []byte("applied-head")})
				}
			}
			_, err := sink.Apply(ctx, events(rows...), mutations)
			return err
		},
		run: func(ctx context.Context, sink *archive.Sink) error {
			accountsCtx, stopAccounts := context.WithCancel(ctx)
			accountsDone := make(chan struct{})
			go func() { defer close(accountsDone); m.consumeAccounts(accountsCtx) }()
			err := m.Run(ctx, sink)
			stopAccounts()
			<-accountsDone
			return err
		},
	}, t.TempDir())
	if err := m.waitAccountReady(ctx); err != nil {
		t.Fatal(err)
	}
	client, err := jetstream.Subscribe("http://"+private.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithBatchSize(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	delivered := make(chan jetstream.Event, 16)
	fatal := make(chan error, 1)
	go func() {
		for batch, err := range client.Events(ctx) {
			if err != nil {
				if errors.Is(err, jetstream.ErrFatal) {
					fatal <- err
					return
				}
				continue
			}
			for _, event := range batch.Events() {
				select {
				case delivered <- event:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	next := func(kind jetstream.Kind) jetstream.Event {
		t.Helper()
		for {
			select {
			case event := <-delivered:
				if event.Kind == kind {
					return event
				}
			case err := <-fatal:
				t.Fatal(err)
			case <-ctx.Done():
				t.Fatalf("waiting for %s: %v", kind, ctx.Err())
			}
		}
	}
	for range 4 {
		_ = next(jetstream.KindCommit)
	}
	account := jetstream.Account{DID: did.String(), Active: false, Status: "suspended", Seq: 9001, Time: "2026-10-08T00:00:00Z"}
	publish := func(account jetstream.Account) segment.Event {
		t.Helper()
		payload, err := accountPayload(account)
		if err != nil {
			t.Fatal(err)
		}
		return segment.Event{Kind: segment.KindAccount, DID: did.String(), WitnessedAt: time.Now().UnixMicro(), UpstreamRelayCursor: account.Seq, Payload: payload}
	}
	if _, err := publicSink.Apply(ctx, events(publish(account)), nil); err != nil {
		t.Fatal(err)
	}
	suspension := next(jetstream.KindAccount)
	if suspension.Account == nil || *suspension.Account != account {
		t.Fatalf("suspension lost original public payload: %+v", suspension)
	}
	waitFor("live subscriber before deletion", func() bool { return client.Stats().LiveConnected })
	if err := publicSink.State().Journal([]archive.Mutation{{Key: []byte("source/deletedAccount/" + encoded(did.String())), Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	waitFor("accepted deletion cancels public account reader", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.accountClient != nil && !m.accountClient.Stats().LiveConnected
	})
	assertClosed := func() {
		t.Helper()
		response, err := http.Get("http://" + public.Addr() + "/xrpc/network.bsky.jetstream.spaces.listSegments?protocolVersion=2")
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("accepted/pending purge served payload: HTTP %d", response.StatusCode)
		}
	}
	assertClosed()
	account.Status, account.Seq, account.Time = "deleted", 9002, "2026-10-08T00:00:01Z"
	deletion := publish(account)
	appended := make(chan struct{})
	releasePurge := make(chan struct{})
	var releasePurgeOnce sync.Once
	t.Cleanup(func() { releasePurgeOnce.Do(func() { close(releasePurge) }) })
	purged := make(chan error, 1)
	go func() {
		_, err := publicSink.Apply(ctx, func(yield func(segment.Event, error) bool) {
			if yield(deletion, nil) {
				close(appended)
				select {
				case <-releasePurge:
				case <-ctx.Done():
				}
			}
		}, nil)
		purged <- err
	}()
	select {
	case <-appended:
	case err := <-purged:
		t.Fatalf("canonical deletion failed before reader drain: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertClosed()
	releasePurgeOnce.Do(func() { close(releasePurge) })
	select {
	case err := <-purged:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-confirmation:
	case <-ctx.Done():
		t.Fatal("reconnected standard account client never replayed canonical deletion")
	}
	for _, space := range spaces {
		_, found, err := privateSink.State().Get(headKey(space, did))
		if err != nil || !found {
			t.Fatalf("private source purged before fresh current-PDS confirmation: found=%t err=%v", found, err)
		}
	}
	releaseConfirmationOnce.Do(func() { close(releaseConfirmation) })
	deleted := next(jetstream.KindAccount)
	if deleted.Seq <= suspension.Seq || deleted.Account == nil || *deleted.Account != account {
		t.Fatalf("inclusive resume lost canonical deletion or original payload: %+v", deleted)
	}
	for _, space := range spaces {
		for _, author := range []syntax.DID{did, other} {
			_, found, err := privateSink.State().Get(headKey(space, author))
			if err != nil || found != (author == other) {
				t.Fatalf("source purge crossed author boundary in %s for %s: found=%t err=%v", space, author, found, err)
			}
		}
	}
	waitFor("canonical deletion source cursor commit", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.accountReceived != 0 && m.accountApplied == m.accountReceived
	})
	m.mu.Lock()
	received, applied := m.accountReceived, m.accountApplied
	m.mu.Unlock()
	if received != applied || received == 0 {
		t.Fatalf("account drain did not durably advance: received=%s applied=%s", strconv.FormatUint(received, 10), strconv.FormatUint(applied, 10))
	}
	for _, endpoint := range []string{"http://" + public.Addr(), "http://" + private.Addr()} {
		replay, err := jetstream.Subscribe(endpoint, jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithKinds([]jetstream.Kind{jetstream.KindAccount}), jetstream.WithBatchSize(1))
		if err != nil {
			t.Fatal(err)
		}
		var accounts []jetstream.Account
		for batch, err := range replay.Events(ctx) {
			if err != nil {
				_ = replay.Close()
				t.Fatal(err)
			}
			for _, event := range batch.Events() {
				accounts = append(accounts, *event.Account)
			}
		}
		_ = replay.Close()
		if len(accounts) != 2 || accounts[0] != *suspension.Account || accounts[1] != account {
			t.Fatalf("purge lost original public account history at %s: %+v", endpoint, accounts)
		}
	}
}
