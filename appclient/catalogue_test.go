package appclient

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

type cataloguePage struct {
	Spaces   []string `json:"spaces"`
	Revision string   `json:"revision"`
	Cursor   string   `json:"cursor"`
}

func page(t *testing.T, s *Client, params string) cataloguePage {
	t.Helper()
	raw, err := invoke(s, "listManagedSpaces", params)
	if err != nil {
		t.Fatal(err)
	}
	var out cataloguePage
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func pageParams(t *testing.T, cursor string) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"limit": 1, "cursor": cursor})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func catalogueRetained(s *Client) bool {
	s.catalogue.mu.Lock()
	defer s.catalogue.mu.Unlock()
	return s.catalogue.snapshot != nil || s.catalogue.timer != nil
}

func TestCatalogueSnapshotPagination(t *testing.T) {
	t.Parallel()

	backend := &memoryBackend{spaces: []syntax.SpaceRef{refB, refA}}
	s := server(t, backend)
	defer s.catalogue.clear()
	first := page(t, s, `{"limit":1}`)
	if len(first.Spaces) != 1 || first.Spaces[0] != refA.String() || first.Cursor == "" || first.Revision == "" {
		t.Fatal("wrong first page")
	}
	if backend.spaces[0] != refB {
		t.Fatal("backend snapshot mutated")
	}
	// A membership change affects the next traversal, not the current pages.
	backend.spaces[0] = refA
	backend.spaces = backend.spaces[:1]
	params := pageParams(t, first.Cursor)
	second := page(t, s, params)
	if len(second.Spaces) != 1 || second.Spaces[0] != refB.String() || second.Cursor != "" || second.Revision != first.Revision {
		t.Fatal("wrong continuation")
	}
	if got := backend.listCalls.Load(); got != 1 {
		t.Fatalf("backend calls for one traversal = %d, want 1", got)
	}
	if catalogueRetained(s) {
		t.Fatal("completed traversal retained its snapshot")
	}
	_, err := invoke(s, "listManagedSpaces", params)
	assertCode(t, err, "InvalidRequest")
	fresh := page(t, s, `{}`)
	if len(fresh.Spaces) != 1 || fresh.Spaces[0] != refA.String() || fresh.Revision == first.Revision || backend.listCalls.Load() != 2 {
		t.Fatal("new traversal did not reload current membership")
	}
}

func TestCatalogueNewTraversalRetiresCursor(t *testing.T) {
	t.Parallel()

	backend := &memoryBackend{spaces: []syntax.SpaceRef{refA, refB}}
	s := server(t, backend)
	defer s.catalogue.clear()
	first := page(t, s, `{"limit":1}`)
	next := page(t, s, `{"limit":1}`)
	if next.Revision != first.Revision || next.Cursor == first.Cursor {
		t.Fatal("traversals need distinct cursors even for the same membership")
	}
	_, err := invoke(s, "listManagedSpaces", pageParams(t, first.Cursor))
	assertCode(t, err, "InvalidRequest")
	last := page(t, s, pageParams(t, next.Cursor))
	if len(last.Spaces) != 1 || last.Spaces[0] != refB.String() || backend.listCalls.Load() != 2 {
		t.Fatal("replacement traversal lost its snapshot")
	}
}

func TestCatalogueSnapshotExpiresAfterIdleTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		refC := mustRef("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/c")
		backend := &memoryBackend{spaces: []syntax.SpaceRef{refA, refB, refC}}
		s := server(t, backend)
		defer s.catalogue.clear()
		first := page(t, s, `{"limit":1}`)
		time.Sleep(catalogueSnapshotTTL - time.Second)
		second := page(t, s, pageParams(t, first.Cursor))
		if len(second.Spaces) != 1 || second.Spaces[0] != refB.String() || second.Cursor == "" {
			t.Fatal("wrong middle page")
		}
		// The first page's timer must not expire a recently used snapshot.
		time.Sleep(time.Second)
		synctest.Wait()
		if !catalogueRetained(s) {
			t.Fatal("page request did not renew snapshot expiry")
		}
		time.Sleep(catalogueSnapshotTTL - time.Second)
		synctest.Wait()
		if catalogueRetained(s) {
			t.Fatal("idle snapshot was retained without further requests")
		}
		_, err := invoke(s, "listManagedSpaces", pageParams(t, second.Cursor))
		assertCode(t, err, "InvalidRequest")
		if backend.listCalls.Load() != 1 {
			t.Fatal("expired cursor reloaded the backend")
		}
		fresh := page(t, s, `{"limit":1}`)
		if fresh.Revision != first.Revision || fresh.Cursor == first.Cursor || backend.listCalls.Load() != 2 {
			t.Fatal("new traversal did not recover after expiry")
		}
	})
}

func TestCatalogueContinuationAdmissionRenewsExpiry(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		refC := mustRef("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/c")
		s := server(t, &memoryBackend{spaces: []syntax.SpaceRef{refA, refB, refC}})
		defer s.catalogue.clear()
		first := page(t, s, `{"limit":1}`)
		var cursor catalogueCursor
		body, err := base64.RawURLEncoding.DecodeString(first.Cursor)
		if err != nil || json.Unmarshal(body, &cursor) != nil {
			t.Fatal("invalid first cursor")
		}
		time.Sleep(catalogueSnapshotTTL - time.Second)
		snapshot, start, generation := s.catalogue.resume(cursor)
		if snapshot == nil || start != 1 || generation == 0 {
			t.Fatal("valid continuation was not admitted")
		}
		// Admission must stop the old expiry even before the page is written.
		time.Sleep(time.Second)
		synctest.Wait()
		if !catalogueRetained(s) {
			t.Fatal("old timer expired an admitted continuation")
		}
		time.Sleep(catalogueSnapshotTTL - time.Second)
		synctest.Wait()
		if catalogueRetained(s) {
			t.Fatal("renewed snapshot did not expire")
		}
		// A late renewal must not bring an already expired snapshot back.
		if snapshot, _, _ := s.catalogue.resume(cursor); snapshot != nil {
			t.Fatal("expired continuation resurrected its snapshot")
		}
	})
}

func TestCatalogueResponseFailureRetiresSnapshot(t *testing.T) {
	t.Parallel()

	for _, continuation := range []bool{false, true} {
		t.Run(map[bool]string{false: "first-page", true: "continuation"}[continuation], func(t *testing.T) {
			refC := mustRef("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/c")
			backend := &memoryBackend{spaces: []syntax.SpaceRef{refA, refB, refC}}
			s := server(t, backend)
			defer s.catalogue.clear()
			params := `{"limit":1}`
			if continuation {
				first := page(t, s, params)
				params = pageParams(t, first.Cursor)
			}
			writeErr := errors.New("response write failed")
			err := s.handleRequest(t.Context(), "listManagedSpaces", json.RawMessage(params), func(any) error { return writeErr })
			if !errors.Is(err, writeErr) || catalogueRetained(s) {
				t.Fatalf("failed response retained a snapshot: %v", err)
			}
			if backend.listCalls.Load() != 1 {
				t.Fatal("continuation reloaded the backend")
			}
		})
	}
}

func TestCatalogueNextPageCanArriveBeforeResponseReturns(t *testing.T) {
	t.Parallel()

	backend := &memoryBackend{spaces: []syntax.SpaceRef{refA, refB}}
	s := server(t, backend)
	defer s.catalogue.clear()
	err := s.handleRequest(t.Context(), "listManagedSpaces", json.RawMessage(`{"limit":1}`), func(value any) error {
		var first cataloguePage
		body, err := json.Marshal(value)
		if err != nil || json.Unmarshal(body, &first) != nil || first.Cursor == "" {
			t.Fatal("invalid first page")
		}
		// A peer can read a response and request the next page while its write
		// callback is still waiting to return on the app's goroutine.
		last := page(t, s, pageParams(t, first.Cursor))
		if len(last.Spaces) != 1 || last.Spaces[0] != refB.String() || last.Cursor != "" {
			t.Fatal("next page could not finish while the previous response returned")
		}
		return nil
	})
	if err != nil || backend.listCalls.Load() != 1 || catalogueRetained(s) {
		t.Fatalf("sequential pages did not complete: %v", err)
	}
}

func TestCatalogueFailedResponseDoesNotRetireReplacement(t *testing.T) {
	t.Parallel()

	s := server(t, &memoryBackend{spaces: []syntax.SpaceRef{refA, refB}})
	defer s.catalogue.clear()
	var replacement cataloguePage
	writeErr := errors.New("response write failed")
	err := s.handleRequest(t.Context(), "listManagedSpaces", json.RawMessage(`{"limit":1}`), func(any) error {
		replacement = page(t, s, `{"limit":1}`)
		return writeErr
	})
	if !errors.Is(err, writeErr) {
		t.Fatalf("response error = %v, want %v", err, writeErr)
	}
	last := page(t, s, pageParams(t, replacement.Cursor))
	if len(last.Spaces) != 1 || last.Spaces[0] != refB.String() {
		t.Fatal("previous response failure retired a replacement traversal")
	}
}

func TestCatalogueFailedResponseDoesNotRetireLaterPage(t *testing.T) {
	t.Parallel()

	refC := mustRef("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/com.example.board/c")
	backend := &memoryBackend{spaces: []syntax.SpaceRef{refA, refB, refC}}
	s := server(t, backend)
	defer s.catalogue.clear()
	var second cataloguePage
	writeErr := errors.New("response write failed")
	err := s.handleRequest(t.Context(), "listManagedSpaces", json.RawMessage(`{"limit":1}`), func(value any) error {
		var first cataloguePage
		body, err := json.Marshal(value)
		if err != nil || json.Unmarshal(body, &first) != nil {
			t.Fatal("invalid first page")
		}
		second = page(t, s, pageParams(t, first.Cursor))
		return writeErr
	})
	if !errors.Is(err, writeErr) {
		t.Fatalf("response error = %v, want %v", err, writeErr)
	}
	last := page(t, s, pageParams(t, second.Cursor))
	if len(last.Spaces) != 1 || last.Spaces[0] != refC.String() || backend.listCalls.Load() != 1 {
		t.Fatal("earlier response failure retired a successful later page")
	}
}

func TestCatalogueConcurrentLoadsAreBounded(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	release := make(chan struct{})
	backend := &memoryBackend{list: func(context.Context) ([]syntax.SpaceRef, error) {
		close(started)
		<-release
		return []syntax.SpaceRef{refA, refB}, nil
	}}
	s := server(t, backend)
	defer s.catalogue.clear()
	done := make(chan error, 1)
	go func() {
		_, err := invoke(s, "listManagedSpaces", `{"limit":1}`)
		done <- err
	}()
	<-started
	_, err := invoke(s, "listManagedSpaces", `{}`)
	close(release)
	firstErr := <-done
	assertCode(t, err, "Unavailable")
	if firstErr != nil || backend.listCalls.Load() != 1 {
		t.Fatalf("concurrent loads reached backend: %v", firstErr)
	}
}

func TestCatalogueCanceledLoadDoesNotRetainSnapshot(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	backend := &memoryBackend{list: func(context.Context) ([]syntax.SpaceRef, error) {
		cancel()
		return []syntax.SpaceRef{refA, refB}, nil
	}}
	s := server(t, backend)
	defer s.catalogue.clear()
	err := s.handleRequest(ctx, "listManagedSpaces", json.RawMessage(`{"limit":1}`), func(any) error {
		t.Fatal("canceled load responded with a snapshot")
		return nil
	})
	assertCode(t, err, "Unavailable")
	if catalogueRetained(s) {
		t.Fatal("canceled load retained its snapshot")
	}
}

func TestCatalogueValidation(t *testing.T) {
	t.Parallel()

	backend := &memoryBackend{}
	s := server(t, backend)
	for _, params := range []string{`null`, `[]`, `{} {}`, `{"limit":0}`, `{"limit":1001}`, `{"limit":1.5}`, `{"limit":"1"}`, `{"limit":null}`, `{"cursor":null}`, `{"cursor":""}`, `{"cursor":"invalid"}`, `{"unknown":true}`} {
		_, err := invoke(s, "listManagedSpaces", params)
		assertCode(t, err, "InvalidRequest")
	}
	if backend.listCalls.Load() != 0 {
		t.Fatal("invalid page requests loaded the backend")
	}
	raw, err := invoke(s, "listManagedSpaces", `{}`)
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]json.RawMessage
	_ = json.Unmarshal(raw, &result)
	if string(result["spaces"]) != "[]" || result["service"] != nil {
		t.Fatal("empty catalogue or service ownership incorrect")
	}
	for _, backend := range []*memoryBackend{{spaces: []syntax.SpaceRef{refA, refA}}, {spaces: []syntax.SpaceRef{syntax.SpaceRef("")}}, {listErr: errors.New("private failure")}} {
		_, err := invoke(server(t, backend), "listManagedSpaces", `{}`)
		assertCode(t, err, "InternalServerError")
	}
}
