package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/bluesky-social/space-sync/protocol"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/identitycache"
	jetstream "github.com/bluesky-social/space-sync/jetstream"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/jetstream/segment"
	"github.com/coder/websocket"
)

// Admission fixtures supply genuine public receipts; confirmation, durable
// deletion admission, canonical publication, recovery and replay are production.
func queueAccountReceipt(t *testing.T, m *Manager, receipt accountReceipt) []byte {
	t.Helper()
	m.admission.Lock()
	defer m.admission.Unlock()
	value, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte(fmt.Sprintf("source/account/receipt/%020d/%s", receipt.Cursor, encoded(receipt.Account.DID)))
	if err := m.state.Journal([]archive.Mutation{{Key: key, Value: value}, {Key: []byte(accountReceivedKey), Value: []byte(strconv.FormatUint(receipt.Cursor, 10))}}); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.accountReceived = receipt.Cursor
	m.mu.Unlock()
	return key
}

func accountFixtureManager(t *testing.T, directory identity.Directory, publicURL, dir string, diagnostics ...io.Writer) *Manager {
	t.Helper()
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "accounts"})
	}))
	t.Cleanup(app.Close)
	opts := Options{PublicOrigin: "https://app.example", Directory: directory, Authorization: fixtureAuthorization(), App: testAppCaller{root: app.URL}, PublicJetstreamURL: publicURL, DataDir: dir, AllowLoopback: true}
	if len(diagnostics) > 0 {
		opts.Diagnostics = diagnostics[0]
	}
	m, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func replayAccountFixture(t *testing.T, ctx context.Context, runtime *archive.Runtime) []jetstream.Event {
	t.Helper()
	client, err := jetstream.Subscribe("http://"+runtime.Addr(), jetstream.WithSpaces(), jetstream.WithAfterSeq(0), jetstream.WithSnapshotOnly(), jetstream.WithBatchSize(1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	var rows []jetstream.Event
	for batch, err := range client.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, batch.Events()...)
	}
	return rows
}

func assertAccountCursor(t *testing.T, m *Manager, key string, want uint64) {
	t.Helper()
	value, found, err := m.state.Get([]byte(key))
	if err != nil || !found || string(value) != strconv.FormatUint(want, 10) {
		t.Fatalf("durable %s=%q found=%t err=%v, want %d", key, value, found, err, want)
	}
}

func TestAccountAcceptedDeletionSurvivesCanceledPublicationAndRestart(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	did := syntax.DID("did:web:writer.example")
	other := syntax.DID("did:web:other.example")
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	var confirmations atomic.Int32
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		confirmations.Add(1)
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String() {
			t.Errorf("unexpected deletion confirmation: %s", r.URL)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"})
	}))
	defer pds.Close()
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
	public, _, _ := launchWithdrawalRuntime(t, ctx, t.TempDir(), nil, testSource{start: func(*archive.State) error { return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	if err := public.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	m := accountFixtureManager(t, directory, publicAccountFeedFixture(t, public), dir)
	payload, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "private": "account payload"})
	if err != nil {
		t.Fatal(err)
	}
	headKey := func(author syntax.DID) []byte { return []byte(repoPrefix(ref, author) + "head") }
	record := func(author syntax.DID) segment.Event {
		return segment.Event{Kind: segment.KindCreate, Space: ref.String(), DID: author.String(), Collection: "com.example.record", Rkey: "same", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: payload}
	}
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(record(did), record(other)), []archive.Mutation{{Key: headKey(did), Value: []byte("deleted head")}, {Key: headKey(other), Value: []byte("retained head")}})
			return err
		},
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	account := jetstream.Account{DID: did.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:00Z"}
	receiptKey := queueAccountReceipt(t, m, accountReceipt{Cursor: 7, TimeUS: time.Now().UnixMicro(), Account: account})
	applyCtx, stopApply := context.WithCancel(ctx)
	defer stopApply()
	m.apply.Lock()
	var unlock sync.Once
	release := func() { unlock.Do(m.apply.Unlock) }
	defer release()
	applied := make(chan error, 1)
	go func() { applied <- m.drainAccounts(applyCtx, sink) }()
	flag := []byte("source/deletedAccount/" + encoded(did.String()))
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		_, found, err := m.state.Get(flag)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			break
		}
		select {
		case <-ticker.C:
		case err := <-applied:
			t.Fatalf("deletion returned before durable acceptance: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	assertWithdrawalServing(t, ctx, runtime, http.StatusServiceUnavailable)
	if _, err := sink.Apply(ctx, events(record(did)), nil); !errors.Is(err, archive.ErrDeletedScope) {
		t.Fatalf("accepted deletion admitted a new record: %v", err)
	}
	stopApply()
	release()
	select {
	case err := <-applied:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled publication returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, found, err := m.state.Get(receiptKey); err != nil || !found {
		t.Fatalf("canceled publication lost genuine receipt: found=%t err=%v", found, err)
	}
	if _, found, err := m.state.Get([]byte(accountAppliedKey)); err != nil || found {
		t.Fatalf("canceled publication advanced applied cursor: found=%t err=%v", found, err)
	}
	assertAccountCursor(t, m, accountReceivedKey, 7)
	stop()

	// Resolution now fails: recovery must use the durable accepted decision,
	// not re-confirm a hosting signal that was already authenticated.
	restarted := accountFixtureManager(t, failedDIDDirectory{directory}, publicAccountFeedFixture(t, public), dir)
	runtime, sink, stop = launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start:     func(state *archive.State) error { return restarted.Start(ctx, state) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		close:     restarted.Close,
	})
	assertWithdrawalServing(t, ctx, runtime, http.StatusServiceUnavailable)
	if err := restarted.waitAccountReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restarted.drainAccounts(ctx, sink); err != nil {
		t.Fatalf("accepted deletion could not recover without new DID evidence: %v", err)
	}
	assertWithdrawalServing(t, ctx, runtime, http.StatusOK)
	assertAccountCursor(t, restarted, accountReceivedKey, 7)
	assertAccountCursor(t, restarted, accountAppliedKey, 7)
	if confirmations.Load() != 1 {
		t.Fatalf("recovery repeated accepted confirmation: calls=%d", confirmations.Load())
	}
	for _, author := range []syntax.DID{did, other} {
		if _, found, err := restarted.state.Get(headKey(author)); err != nil || found != (author == other) {
			t.Fatalf("recovered source purge for %s: found=%t err=%v", author, found, err)
		}
	}
	if _, found, err := restarted.state.Get(receiptKey); err != nil || found {
		t.Fatalf("canonical recovery left receipt pending: found=%t err=%v", found, err)
	}
	rows := replayAccountFixture(t, ctx, runtime)
	if len(rows) != 2 || rows[0].DID != other.String() || rows[0].Kind != jetstream.KindCommit || rows[1].Kind != jetstream.KindAccount || rows[1].Account == nil || *rows[1].Account != account {
		t.Fatalf("consumer replay lost canonical deletion or retained deleted records: %+v", rows)
	}
	if _, err := sink.Apply(ctx, events(record(did)), nil); !errors.Is(err, archive.ErrDeletedScope) {
		t.Fatalf("recovered deletion resurrected an author: %v", err)
	}
	stop()
}

func TestAccountDrainLeavesReceiptsAdmittedDuringConfirmationPending(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	did := syntax.DID("did:web:deleted.example")
	other := syntax.DID("did:web:other.example")
	confirming := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(confirming)
		select {
		case <-release:
			_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"})
		case <-r.Context().Done():
		}
	}))
	defer pds.Close()
	defer unblock()
	directory := identity.NewMockDirectory()
	directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
	m := accountFixtureManager(t, directory, pds.URL, t.TempDir())
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	deleted := jetstream.Account{DID: did.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:00Z"}
	queueAccountReceipt(t, m, accountReceipt{Cursor: 7, TimeUS: time.Now().UnixMicro(), Account: deleted})
	done := make(chan error, 1)
	go func() { done <- m.drainAccounts(ctx, sink) }()
	select {
	case <-confirming:
	case err := <-done:
		t.Fatalf("drain returned before confirmation: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	active := jetstream.Account{DID: other.String(), Active: true, Seq: 702, Time: "2026-10-08T00:00:01Z"}
	pending := queueAccountReceipt(t, m, accountReceipt{Cursor: 8, TimeUS: time.Now().UnixMicro(), Account: active})
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertAccountCursor(t, m, accountReceivedKey, 8)
	assertAccountCursor(t, m, accountAppliedKey, 7)
	if _, found, err := m.state.Get(pending); err != nil || !found {
		t.Fatalf("new admission was consumed without publication: found=%t err=%v", found, err)
	}
	rows := replayAccountFixture(t, ctx, runtime)
	if len(rows) != 1 || rows[0].Account == nil || *rows[0].Account != deleted {
		t.Fatalf("snapshot drain crossed its admission boundary: %+v", rows)
	}
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	assertAccountCursor(t, m, accountAppliedKey, 8)
	stop()
	runtime, _, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	rows = replayAccountFixture(t, ctx, runtime)
	if len(rows) != 2 || rows[1].Account == nil || *rows[1].Account != active {
		t.Fatalf("later admission was skipped rather than published: %+v", rows)
	}
}

func TestAccountConfirmationFailuresKeepReceiptsAndRecordsUntilRetry(t *testing.T) {
	t.Parallel()

	for _, failure := range []string{"network", "wrong-did", "canceled"} {
		t.Run(failure, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			did := syntax.DID("did:web:writer.example")
			other := syntax.DID("did:web:other.example")
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
			var calls atomic.Int32
			confirming := make(chan struct{})
			pds := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					switch failure {
					case "network":
						http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
					case "wrong-did":
						_ = json.NewEncoder(w).Encode(map[string]any{"did": other.String(), "active": false, "status": "deleted"})
					case "canceled":
						close(confirming)
						<-r.Context().Done()
					}
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"})
			}))
			defer pds.Close()
			directory := identity.NewMockDirectory()
			directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: pds.URL}}})
			public, _, _ := launchWithdrawalRuntime(t, ctx, t.TempDir(), nil, testSource{start: func(*archive.State) error { return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
			if err := public.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			m := accountFixtureManager(t, directory, publicAccountFeedFixture(t, public), t.TempDir())
			payload, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "private": "retained until confirmed"})
			if err != nil {
				t.Fatal(err)
			}
			runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
				start: func(state *archive.State) error { m.state = state; return nil },
				bootstrap: func(ctx context.Context, sink *archive.Sink) error {
					_, err := sink.Apply(ctx, events(segment.Event{Kind: segment.KindCreate, Space: ref.String(), DID: did.String(), Collection: "com.example.record", Rkey: "same", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: payload}), nil)
					return err
				},
			})
			if err := runtime.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			accountsDone := make(chan struct{})
			go func() { defer close(accountsDone); m.consumeAccounts(ctx) }()
			defer func() { cancel(); <-accountsDone }()
			if err := m.waitAccountReady(ctx); err != nil {
				t.Fatal(err)
			}
			deleted := jetstream.Account{DID: did.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:00Z"}
			queueAccountReceipt(t, m, accountReceipt{Cursor: 7, TimeUS: time.Now().UnixMicro(), Account: deleted})
			suspended := jetstream.Account{DID: other.String(), Active: false, Status: "suspended", Seq: 702, Time: "2026-10-08T00:00:01Z"}
			queueAccountReceipt(t, m, accountReceipt{Cursor: 8, TimeUS: time.Now().UnixMicro(), Account: suspended})
			applyCtx, stopApply := context.WithCancel(ctx)
			defer stopApply()
			if failure == "canceled" {
				done := make(chan error, 1)
				go func() { done <- m.drainAccounts(applyCtx, sink) }()
				select {
				case <-confirming:
					stopApply()
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				select {
				case err = <-done:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled confirmation returned %v", err)
				}
			} else {
				err = m.drainAccounts(applyCtx, sink)
			}
			if err == nil || !retryableSourceFailure(err) {
				t.Fatalf("confirmation failure did not preserve retryable work: %v", err)
			}
			if _, found, err := m.state.Get([]byte("source/deletedAccount/" + encoded(did.String()))); err != nil || found {
				t.Fatalf("failed confirmation accepted deletion: found=%t err=%v", found, err)
			}
			if _, found, err := m.state.Get([]byte(accountAppliedKey)); err != nil || found {
				t.Fatalf("failed confirmation skipped pending lifecycle work: found=%t err=%v", found, err)
			}
			pending, err := m.state.Scan([]byte("source/account/receipt/"))
			if err != nil || len(pending) != 2 {
				t.Fatalf("failed confirmation lost receipts: count=%d err=%v", len(pending), err)
			}
			assertAccountCursor(t, m, accountReceivedKey, 8)
			assertWithdrawalServing(t, ctx, runtime, http.StatusOK)
			rows := replayAccountFixture(t, ctx, runtime)
			if len(rows) != 1 || rows[0].DID != did.String() || rows[0].Kind != jetstream.KindCommit {
				t.Fatalf("failed confirmation changed consumer records: %+v", rows)
			}
			if err := m.drainAccounts(ctx, sink); err != nil {
				t.Fatalf("confirmation retry could not apply original receipts: %v", err)
			}
			assertAccountCursor(t, m, accountAppliedKey, 8)
			stop()
			runtime, _, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
				start:     func(state *archive.State) error { m.state = state; return nil },
				bootstrap: func(context.Context, *archive.Sink) error { return nil },
			})
			rows = replayAccountFixture(t, ctx, runtime)
			if len(rows) != 2 || rows[0].Account == nil || *rows[0].Account != deleted || rows[1].Account == nil || *rows[1].Account != suspended {
				t.Fatalf("retry lost canonical deletion or later lifecycle work: %+v", rows)
			}
			if calls.Load() != 2 {
				t.Fatalf("confirmation retry requests=%d, want 2", calls.Load())
			}
		})
	}
}

func TestAccountReceiptsReplayTransitionsInOrderAcrossRestart(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	did := syntax.DID("did:web:writer.example")
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	public, _, _ := launchWithdrawalRuntime(t, ctx, t.TempDir(), nil, testSource{start: func(*archive.State) error { return nil }, bootstrap: func(context.Context, *archive.Sink) error { return nil }})
	if err := public.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	directory := failedDIDDirectory{identity.NewMockDirectory()}
	dir := t.TempDir()
	m := accountFixtureManager(t, directory, publicAccountFeedFixture(t, public), dir)
	payload, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": "survives inactivity"})
	if err != nil {
		t.Fatal(err)
	}
	runtime, _, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(segment.Event{Kind: segment.KindCreate, Space: ref.String(), DID: did.String(), Collection: "com.example.record", Rkey: "same", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: payload}), nil)
			return err
		},
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := []jetstream.Account{
		{DID: did.String(), Active: false, Status: "suspended", Seq: 901, Time: "2026-10-08T00:00:00Z"},
		{DID: did.String(), Active: false, Status: "deactivated", Seq: 105, Time: "2026-10-08T00:00:01Z"},
		{DID: did.String(), Active: true, Seq: 1201, Time: "2026-10-08T00:00:02Z"},
	}
	for i, account := range accounts {
		queueAccountReceipt(t, m, accountReceipt{Cursor: uint64(7 + 2*i), TimeUS: time.Now().UnixMicro(), Account: account})
	}
	assertAccountCursor(t, m, accountReceivedKey, 11)
	if _, found, err := m.state.Get([]byte(accountAppliedKey)); err != nil || found {
		t.Fatalf("unpublished receipts advanced applied cursor: found=%t err=%v", found, err)
	}
	stop()
	restarted := accountFixtureManager(t, directory, publicAccountFeedFixture(t, public), dir)
	_, sink, stop := launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start:     func(state *archive.State) error { return restarted.Start(ctx, state) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		close:     restarted.Close,
	})
	if err := restarted.waitAccountReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restarted.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	assertAccountCursor(t, restarted, accountReceivedKey, 11)
	assertAccountCursor(t, restarted, accountAppliedKey, 11)
	value, found, err := restarted.state.Get([]byte("source/account/status/" + encoded(did.String())))
	var status jetstream.Account
	if err != nil || !found {
		t.Fatalf("restart lost latest applied hosting status: found=%t err=%v", found, err)
	}
	if err := json.Unmarshal(value, &status); err != nil || status != accounts[len(accounts)-1] {
		t.Fatalf("latest hosting status did not follow receipt order: %+v err=%v", status, err)
	}
	if pending, err := restarted.state.Scan([]byte("source/account/receipt/")); err != nil || len(pending) != 0 {
		t.Fatalf("restart left applied lifecycle work pending: count=%d err=%v", len(pending), err)
	}
	if err := restarted.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}
	stop()
	runtime, _, _ = launchWithdrawalRuntime(t, ctx, dir, nil, testSource{
		start:     func(state *archive.State) error { restarted.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	rows := replayAccountFixture(t, ctx, runtime)
	if len(rows) != 4 || rows[0].Kind != jetstream.KindCommit || rows[0].DID != did.String() {
		t.Fatalf("non-deletion lifecycle transitions purged records: %+v", rows)
	}
	for i, account := range accounts {
		if rows[i+1].Account == nil || *rows[i+1].Account != account || rows[i+1].Seq <= rows[i].Seq {
			t.Fatalf("restart reordered or changed lifecycle transition %d: %+v", i, rows[i+1])
		}
	}
}

func TestAccountMigrationRetiresOldHostDeletionWithoutInventingLifecycle(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	did := syntax.DID("did:web:writer.example")
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "board")
	var oldCalls, currentCalls atomic.Int32
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		oldCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": false, "status": "deleted"})
	}))
	defer old.Close()
	current := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		currentCalls.Add(1)
		if r.URL.Path != "/xrpc/com.atproto.sync.getRepoStatus" || r.URL.Query().Get("did") != did.String() {
			t.Errorf("unexpected migration confirmation: %s", r.URL)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"did": did.String(), "active": true})
	}))
	defer current.Close()
	directory := identity.NewMockDirectory()
	setHost := func(host string) {
		directory.Insert(identity.Identity{DID: did, Services: map[string]identity.ServiceEndpoint{"atproto_pds": {Type: "AtprotoPersonalDataServer", URL: host}}})
	}
	setHost(old.URL)
	cache := identitycache.NewCacheDirectory(directory, 32, time.Hour, time.Minute, time.Minute)
	if _, err := cache.LookupDID(ctx, did); err != nil {
		t.Fatal(err)
	}
	m := accountFixtureManager(t, cache, current.URL, t.TempDir())
	payload, err := atdata.MarshalCBOR(map[string]any{"$type": "com.example.record", "value": "migrated account"})
	if err != nil {
		t.Fatal(err)
	}
	runtime, sink, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start: func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(ctx context.Context, sink *archive.Sink) error {
			_, err := sink.Apply(ctx, events(segment.Event{Kind: segment.KindCreate, Space: ref.String(), DID: did.String(), Collection: "com.example.record", Rkey: "same", Rev: "3l54abcde2222", WitnessedAt: time.Now().UnixMicro(), Payload: payload}), nil)
			return err
		},
	})
	if err := runtime.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	suspended := jetstream.Account{DID: did.String(), Active: false, Status: "suspended", Seq: 700, Time: "2026-10-08T00:00:00Z"}
	queueAccountReceipt(t, m, accountReceipt{Cursor: 6, TimeUS: time.Now().UnixMicro(), Account: suspended})
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	setHost(current.URL)
	deleted := jetstream.Account{DID: did.String(), Active: false, Status: "deleted", Seq: 701, Time: "2026-10-08T00:00:01Z"}
	queueAccountReceipt(t, m, accountReceipt{Cursor: 7, TimeUS: time.Now().UnixMicro(), Account: deleted})
	if err := m.drainAccounts(ctx, sink); err != nil {
		t.Fatal(err)
	}
	assertAccountCursor(t, m, accountAppliedKey, 7)
	if oldCalls.Load() != 0 || currentCalls.Load() != 1 {
		t.Fatalf("stale cache decided migrated deletion: old=%d current=%d", oldCalls.Load(), currentCalls.Load())
	}
	if _, found, err := m.state.Get([]byte("source/deletedAccount/" + encoded(did.String()))); err != nil || found {
		t.Fatalf("old hosting signal permanently deleted current account: found=%t err=%v", found, err)
	}
	assertWithdrawalServing(t, ctx, runtime, http.StatusOK)
	stop()
	runtime, _, _ = launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	rows := replayAccountFixture(t, ctx, runtime)
	if len(rows) != 2 || rows[0].DID != did.String() || rows[0].Kind != jetstream.KindCommit || rows[1].Account == nil || *rows[1].Account != suspended {
		t.Fatalf("migration purged records or fabricated a replacement lifecycle: %+v", rows)
	}
	if pending, err := m.state.Scan([]byte("source/account/receipt/")); err != nil || len(pending) != 0 {
		t.Fatalf("superseded hosting signal remained pending: count=%d err=%v", len(pending), err)
	}
}

func TestRuntimeCloseStopsAccountSubscription(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	connected := make(chan struct{})
	disconnected := make(chan struct{})
	var connectOnce, disconnectOnce sync.Once
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/xrpc/network.bsky.jetstream.subscribeEvents" {
			http.NotFound(w, r)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"xrpc.v1.json"}})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		connectOnce.Do(func() { close(connected) })
		_, _, _ = conn.Read(ctx)
		disconnectOnce.Do(func() { close(disconnected) })
	}))
	t.Cleanup(public.Close)
	m := accountFixtureManager(t, identity.NewMockDirectory(), public.URL, t.TempDir())
	_, _, stop := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { return m.Start(ctx, state) },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
		close:     m.Close,
	})
	select {
	case <-connected:
	case <-ctx.Done():
		t.Fatal("account subscription did not connect")
	}
	stop()
	select {
	case <-disconnected:
		if err := ctx.Err(); err != nil {
			t.Fatal("account subscription stopped only when the test context expired")
		}
	case <-ctx.Done():
		t.Fatal("runtime closed its database without stopping the account subscription")
	}
}
