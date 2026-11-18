package jetstreamspaces

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCatalogueRejectsInvalidPaginationWithoutPartialResult(t *testing.T) {
	t.Parallel()

	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a").String()
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b").String()
	page := func(refs []string, cursor *string) string {
		body, err := json.Marshal(protocol.ListManagedSpacesResult{Spaces: refs, Cursor: cursor, Revision: "1"})
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	for _, scenario := range []struct {
		name  string
		pages []string
	}{
		{"empty-cursor", []string{page([]string{refA}, new(""))}},
		{"cursor-cycle", []string{page([]string{}, new("opaque-a")), page([]string{}, new("opaque-b")), page([]string{}, new("opaque-a"))}},
		{"cross-page-order", []string{page([]string{refB}, new("opaque")), page([]string{refA}, nil)}},
		{"duplicate-space", []string{page([]string{refA, refA}, nil)}},
		{"missing-spaces", []string{`{"service":"did:web:app.example","revision":"1"}`}},
		{"missing-revision", []string{`{"service":"did:web:app.example","spaces":[]}`}},
		{"null-page", []string{`null`}},
		{"array-page", []string{`[]`}},
		{"scalar-page", []string{`"not-an-object"`}},
		{"invalid-space", []string{page([]string{"not-a-space"}, nil)}},
		{"trailing-json", []string{page([]string{refA}, nil) + `{}`}},
		{"oversized-body", []string{`{"revision":"1","spaces":[],"padding":"` + strings.Repeat("x", 4<<20) + `"}`}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				index := int(requests.Add(1)) - 1
				if index >= len(scenario.pages) {
					t.Errorf("invalid catalogue caused another page request")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				_, _ = w.Write([]byte(scenario.pages[index]))
			}))
			defer server.Close()
			result, err := fetchCatalogue(context.Background(), testAppCaller{root: server.URL})
			require.False(t, err == nil || len(result.spaces) != 0 || result.revision != "", "invalid pagination exposed provisional selection: catalogue=%+v err=%v", result, err)
			if requests.Load() != int32(len(scenario.pages)) {
				t.Fatalf("invalid pagination was not bounded: requests=%d", requests.Load())
			}
		})
	}
}

func TestCatalogueChangedPageRestartsWholeSelection(t *testing.T) {
	t.Parallel()

	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a").String()
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b").String()
	t.Run("revision", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			revision := "1"
			switch requests.Add(1) {
			case 1:
				_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refA}, Cursor: new("opaque"), Revision: revision})
			case 2:
				assert.Equal(t, "opaque", r.URL.Query().Get("cursor"), "changed-page request lost opaque cursor")
				revision = "2"
				_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refB}, Revision: revision})
			case 3:
				if _, present := r.URL.Query()["cursor"]; present {
					t.Error("whole-catalogue restart retained stale cursor")
				}
				_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refB}, Revision: "3"})
			default:
				t.Error("unexpected restart request")
				w.WriteHeader(http.StatusInternalServerError)
			}
		}))
		defer server.Close()
		result, err := fetchCatalogue(context.Background(), testAppCaller{root: server.URL})
		require.False(t, err != nil || result.revision != "3" || len(result.spaces) != 1, "changed page did not recover a complete catalogue: %+v %v", result, err)
		if _, present := result.spaces[syntax.SpaceRef(refB)]; !present {
			t.Fatal("restart lost replacement selection")
		}
		if requests.Load() != 3 {
			t.Fatalf("restart requests=%d", requests.Load())
		}
	})
}

func TestCatalogueStaleCursorRestartsWholeSelection(t *testing.T) {
	t.Parallel()

	refA := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "a").String()
	refB := syntax.NewSpaceRef("did:web:authority.example", "com.example.space", "b").String()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch requests.Add(1) {
		case 1:
			_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refA}, Cursor: new("stale"), Revision: "1"})
		case 2:
			assert.Equal(t, "stale", r.URL.Query().Get("cursor"), "stale-page request lost opaque cursor")
			w.WriteHeader(http.StatusBadRequest)
		case 3:
			if _, present := r.URL.Query()["cursor"]; present {
				t.Error("whole-catalogue restart retained stale cursor")
			}
			_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{refB}, Revision: "2"})
		default:
			t.Error("unexpected restart request")
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	result, err := fetchCatalogue(context.Background(), testAppCaller{root: server.URL})
	require.False(t, err != nil || result.revision != "2" || len(result.spaces) != 1, "stale cursor did not recover the replacement catalogue: %+v %v", result, err)
	if _, present := result.spaces[syntax.SpaceRef(refB)]; !present {
		t.Fatal("stale cursor restart exposed the provisional selection")
	}
	if requests.Load() != 3 {
		t.Fatalf("restart requests=%d", requests.Load())
	}
}

func TestCatalogueRepeatedStaleCursorsAndCancellationAreBounded(t *testing.T) {
	t.Parallel()

	t.Run("stale-restart-limit", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("cursor") != "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Cursor: new("stale"), Revision: "1"})
		}))
		defer server.Close()
		result, err := fetchCatalogue(context.Background(), testAppCaller{root: server.URL})
		if err == nil || len(result.spaces) != 0 || requests.Load() != 8 {
			t.Fatalf("stale cursor restart was not bounded: requests=%d result=%+v err=%v", requests.Load(), result, err)
		}
	})
	t.Run("cancel-pagination", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		started := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("cursor") == "" {
				_ = json.NewEncoder(w).Encode(protocol.ListManagedSpacesResult{Spaces: []string{}, Cursor: new("opaque"), Revision: "1"})
				return
			}
			close(started)
			<-r.Context().Done()
		}))
		defer server.Close()
		finished := make(chan error, 1)
		go func() { _, err := fetchCatalogue(ctx, testAppCaller{root: server.URL}); finished <- err }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("catalogue did not reach continuation page")
		}
		cancel()
		select {
		case err := <-finished:
			require.ErrorIs(t, err, context.Canceled, "catalogue cancellation did not release pagination: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("catalogue cancellation leaked pagination")
		}
	})
}
