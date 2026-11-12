package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/semaphore"
)

func TestHintAdmissionStopsWaitingWhenContextEnds(t *testing.T) {
	t.Parallel()

	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadline=%v", deadline), func(t *testing.T) {
			m, _ := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "waiting")
			body, err := json.Marshal(protocol.NotifySpaceAvailableParams{Space: ref.String()})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			if deadline {
				cancel()
				ctx, cancel = context.WithTimeout(t.Context(), 10*time.Millisecond)
			}
			defer cancel()
			// Retirement holds this lock while waiting on an archive apply.
			if err := m.hintMu.Acquire(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			done, started := make(chan error, 1), make(chan struct{})
			var responded atomic.Bool
			go func() {
				close(started)
				done <- m.handleAppRequest(ctx, "notifySpaceAvailable", body, func(any) error {
					responded.Store(true)
					return nil
				})
			}()
			<-started
			if !deadline {
				cancel()
			}
			<-ctx.Done()
			select {
			case err = <-done:
				m.hintMu.Release(1)
			case <-time.After(time.Second):
				m.hintMu.Release(1)
				<-done
				t.Fatal("hint handler kept waiting for the retirement lock after its context ended")
			}
			var failure *protocol.Error
			if !errors.As(err, &failure) || failure.Code != protocol.CodeUnavailable || responded.Load() {
				t.Fatalf("expired hint did not return Unavailable without a success response: err=%v responded=%v", err, responded.Load())
			}
			key := []byte("source/hint/" + encoded(ref.String()))
			_, exists, err := m.state.GetDurable(key)
			if err != nil || exists || len(m.pendingHints) != 0 || m.nextHintGeneration != 0 {
				t.Fatalf("expired hint changed durable or pending state: exists=%v pending=%v generation=%d err=%v", exists, m.pendingHints, m.nextHintGeneration, err)
			}
			// An expired waiter must not prevent a fresh submission after release.
			sendTestAppHint(t, m, ref)
			_, exists, err = m.state.GetDurable(key)
			if err != nil || !exists || m.pendingHints[ref] == 0 {
				t.Fatalf("fresh hint failed after the expired waiter: exists=%v pending=%v err=%v", exists, m.pendingHints, err)
			}
		})
	}
}

func TestHintsKeepAdmissionsDuringCatalogueFetch(t *testing.T) {
	t.Parallel()

	for _, relayOnly := range []bool{false, true} {
		for _, initiallyListed := range []bool{false, true} {
			t.Run(fmt.Sprintf("relay=%v/listed=%v", relayOnly, initiallyListed), func(t *testing.T) {
				ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "hinted")
				started, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(release) })
				var listed atomic.Bool
				listed.Store(initiallyListed)
				var requests atomic.Int32
				m, sink := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					spaces := []string{}
					if listed.Load() {
						spaces = append(spaces, ref.String())
					}
					if requests.Add(1) == 1 {
						close(started)
						select {
						case <-release:
						case <-r.Context().Done():
							return
						}
					}
					_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: spaces, Revision: "snapshot"})
				}), func(opts *Options) { opts.RelayOnly = relayOnly })
				sendTestAppHint(t, m, ref)
				done := make(chan error, 1)
				go func() { done <- m.drainHints(t.Context(), sink) }()
				select {
				case <-started:
				case <-t.Context().Done():
					t.Fatal(t.Context().Err())
				}
				// The app commits membership and sends a new hint while the
				// previous immutable catalogue snapshot is still in flight.
				listed.Store(true)
				sendTestAppHint(t, m, ref)
				once.Do(func() { close(release) })
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				hints, err := m.state.Scan([]byte("source/hint/"))
				if err != nil || len(hints) != 1 {
					t.Fatalf("newly acknowledged hint was lost: durable=%d err=%v", len(hints), err)
				}
				if err := m.drainHints(t.Context(), sink); err != nil {
					t.Fatal(err)
				}
				assertHintsRetired(t, m)
				if m.workers[ref] == nil || requests.Load() != 2 {
					t.Fatal("new hint did not trigger a fresh catalogue fetch and enrollment")
				}
			})
		}
	}
}

func TestHintAdmissionRacingRetirementRemainsDurable(t *testing.T) {
	t.Parallel()

	m, sink := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "1"})
	}))
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "racing")
	hint := archive.Mutation{Key: []byte("source/hint/" + encoded(ref.String()))}
	body, err := json.Marshal(protocol.NotifySpaceAvailableParams{Space: ref.String()})
	if err != nil {
		t.Fatal(err)
	}
	for range 50 {
		sendTestAppHint(t, m, ref)
		cutoff := m.nextHintGeneration
		start, done := make(chan struct{}), make(chan error, 2)
		go func() {
			<-start
			_, err := m.retireHint(t.Context(), sink, hint, ref, cutoff)
			done <- err
		}()
		go func() {
			<-start
			done <- m.handleAppRequest(t.Context(), "notifySpaceAvailable", body, func(any) error { return nil })
		}()
		close(start)
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		for _, read := range []func([]byte) ([]byte, bool, error){m.state.Get, m.state.GetDurable} {
			value, exists, err := read(hint.Key)
			if err != nil || !exists || string(value) != ref.String() {
				t.Fatalf("acknowledged hint did not survive retirement: exists=%v err=%v", exists, err)
			}
		}
		if generation := m.pendingHints[ref]; generation <= cutoff {
			t.Fatalf("new hint generation was lost: generation=%d cutoff=%d", generation, cutoff)
		}
	}
}

func TestRestoreHintsRebuildsLocalGenerations(t *testing.T) {
	t.Parallel()

	m, _ := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	a := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a")
	b := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b")
	sendTestAppHint(t, m, a)
	sendTestAppHint(t, m, b)
	// A new process reconstructs generations from the unchanged durable format.
	restored := &Manager{state: m.state, pendingHints: make(map[syntax.SpaceRef]uint64), hintMu: semaphore.NewWeighted(1)}
	if err := restored.restoreHints(t.Context()); err != nil {
		t.Fatal(err)
	}
	ga, gb := restored.pendingHints[a], restored.pendingHints[b]
	if ga == 0 || gb == 0 || ga == gb {
		t.Fatalf("recovered hints lack distinct generations: a=%d b=%d", ga, gb)
	}
	// Loading during startup must not replace a generation assigned by admission.
	if err := restored.restoreHints(t.Context()); err != nil {
		t.Fatal(err)
	}
	if restored.pendingHints[a] != ga || restored.pendingHints[b] != gb {
		t.Fatal("restoration replaced existing hint generations")
	}
}

func TestHintsRetireUncataloguedSpacesWithoutRepeatedFetches(t *testing.T) {
	t.Parallel()

	listed := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "listed")
	absent := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "absent")
	var requests atomic.Int32
	m, sink := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{listed.String()}, Revision: "1"})
	}))
	sendTestAppHint(t, m, absent)
	sendTestAppHint(t, m, listed)
	if err := m.drainHints(t.Context(), sink); err != nil {
		t.Fatalf("draining hints failed: %.200s", err)
	}
	assertHintsRetired(t, m)
	if m.workers[absent] != nil || m.workers[listed] == nil {
		t.Fatal("hint retirement changed catalogue enrollment")
	}
	if got := m.workers[listed].hintGeneration; got != 1 {
		t.Fatalf("catalogued hint was not scheduled: generation=%d", got)
	}
	if err := m.drainHints(t.Context(), sink); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("retired hints caused another catalogue fetch: requests=%d", got)
	}
	families, err := m.opts.MetricsRegisterer.(*prometheus.Registry).Gather()
	if err != nil {
		t.Fatal(err)
	}
	if got := metricValue(t, families, "space_sync_hints_drained_total", nil); got != 2 {
		t.Fatalf("retired hints were not counted: drained=%v", got)
	}
}

func TestHintsRetireUncataloguedSpacesToFreeCapacity(t *testing.T) {
	t.Parallel()

	m, sink := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "1"})
	}))
	for i := range 1024 {
		ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", syntax.RecordKey(fmt.Sprintf("space%d", i)))
		sendTestAppHint(t, m, ref)
	}
	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "next")
	body, err := json.Marshal(protocol.NotifySpaceAvailableParams{Space: ref.String()})
	if err != nil {
		t.Fatal(err)
	}
	err = m.handleAppRequest(t.Context(), "notifySpaceAvailable", body, func(any) error { return nil })
	var failure *protocol.Error
	if !errors.As(err, &failure) || failure.Code != "Unavailable" {
		t.Fatalf("full hint queue did not reject a new hint: %v", err)
	}
	if err := m.drainHints(t.Context(), sink); err != nil {
		t.Fatal(err)
	}
	assertHintsRetired(t, m)
	sendTestAppHint(t, m, ref)
}

func TestHintsSurviveIncompleteCatalogueFetch(t *testing.T) {
	t.Parallel()

	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial=%v", partial), func(t *testing.T) {
			var recovered atomic.Bool
			m, sink := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if recovered.Load() {
					_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "2"})
					return
				}
				if partial && r.URL.Query().Get("cursor") == "" {
					_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Revision: "1", Cursor: new("next")})
					return
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "hinted")
			sendTestAppHint(t, m, ref)
			if err := m.drainHints(t.Context(), sink); err == nil || !retryableSourceFailure(err) {
				t.Fatalf("failed catalogue fetch did not remain retryable: %v", err)
			}
			hints, err := m.state.Scan([]byte("source/hint/"))
			if err != nil || len(hints) != 1 || m.pendingHints[ref] == 0 {
				t.Fatalf("failed catalogue fetch lost the hint: hints=%d pending=%v err=%v", len(hints), m.pendingHints[ref], err)
			}
			recovered.Store(true)
			if err := m.drainHints(t.Context(), sink); err != nil {
				t.Fatal(err)
			}
			assertHintsRetired(t, m)
		})
	}
}

func TestReconcileEnrollsSpaceAfterItsHintWasRetired(t *testing.T) {
	t.Parallel()

	ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "later")
	var added atomic.Bool
	m, sink := newHintTestManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		spaces := []string{}
		if added.Load() {
			spaces = append(spaces, ref.String())
		}
		_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: spaces, Revision: fmt.Sprint(added.Load())})
	}))
	sendTestAppHint(t, m, ref)
	if err := m.drainHints(t.Context(), sink); err != nil {
		t.Fatal(err)
	}
	assertHintsRetired(t, m)
	added.Store(true)
	if err := m.reconcile(t.Context(), sink); err != nil {
		t.Fatal(err)
	}
	value, exists, err := m.state.Get([]byte("source/catalogue/" + encoded(ref.String())))
	if err != nil || !exists || string(value) != ref.String() || m.workers[ref] == nil {
		t.Fatalf("regular reconcile did not enroll the space: exists=%v err=%v", exists, err)
	}
	assertHintsRetired(t, m)
}

func newHintTestManager(t *testing.T, handler http.Handler, options ...func(*Options)) (*Manager, *archive.Sink) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	app := httptest.NewServer(handler)
	t.Cleanup(app.Close)
	opts := Options{
		PublicOrigin:       "https://app.example",
		Directory:          identity.NewMockDirectory(),
		Authorization:      fixtureAuthorization(),
		App:                testAppCaller{root: app.URL},
		PublicJetstreamURL: app.URL,
		DataDir:            t.TempDir(),
		AllowLoopback:      true,
		MetricsRegisterer:  prometheus.NewRegistry(),
	}
	for _, option := range options {
		option(&opts)
	}
	m, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	_, sink, _ := launchWithdrawalRuntime(t, ctx, m.opts.DataDir, nil, testSource{
		start:     func(state *archive.State) error { m.state = state; return nil },
		bootstrap: func(context.Context, *archive.Sink) error { return nil },
	})
	return m, sink
}

func sendTestAppHint(t *testing.T, m *Manager, ref syntax.SpaceRef) {
	t.Helper()
	body, err := json.Marshal(protocol.NotifySpaceAvailableParams{Space: ref.String()})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.handleAppRequest(t.Context(), "notifySpaceAvailable", body, func(any) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func assertHintsRetired(t *testing.T, m *Manager) {
	t.Helper()
	hints, err := m.state.Scan([]byte("source/hint/"))
	if err != nil || len(hints) != 0 || len(m.pendingHints) != 0 {
		t.Fatalf("retired hints remain: durable=%d pending=%d err=%v", len(hints), len(m.pendingHints), err)
	}
}
