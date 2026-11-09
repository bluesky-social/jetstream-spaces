package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream/archive"
	"github.com/bluesky-social/space-sync/protocol"
	"github.com/prometheus/client_golang/prometheus"
)

func TestHintsRetireUncataloguedSpacesWithoutRepeatedFetches(t *testing.T) {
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
			if err != nil || len(hints) != 1 || !m.pendingHints[ref] {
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

func newHintTestManager(t *testing.T, handler http.Handler) (*Manager, *archive.Sink) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	app := httptest.NewServer(handler)
	t.Cleanup(app.Close)
	m, err := New(Options{
		PublicOrigin:       "https://app.example",
		Directory:          identity.NewMockDirectory(),
		Authorization:      fixtureAuthorization(),
		App:                testAppCaller{root: app.URL},
		PublicJetstreamURL: app.URL,
		DataDir:            t.TempDir(),
		AllowLoopback:      true,
		MetricsRegisterer:  prometheus.NewRegistry(),
	})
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
