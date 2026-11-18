package jetstreamspaces

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	"github.com/bluesky-social/indigo/atproto/syntax"
	jetstreamspacesapi "github.com/bluesky-social/jetstream-spaces/api/jetstreamspaces"
	"github.com/stretchr/testify/require"
)

func TestAuthorizationStatusPaginationPreservesTotalsAndCoverage(t *testing.T) {
	t.Parallel()

	m := &Manager{catalogue: catalogue{spaces: make(map[syntax.SpaceRef]struct{})}, completed: make(map[syntax.SpaceRef]bool), errors: make(map[string]string), phase: "steady"}
	var expected []string
	for _, key := range []string{"alpha", "bravo", "charlie", "delta", "echo"} {
		ref := syntax.NewSpaceRef("did:web:authority.example", "com.example.board", syntax.RecordKey(key))
		m.catalogue.spaces[ref] = struct{}{}
		m.completed[ref] = key == "alpha" || key == "charlie" || key == "echo"
		expected = append(expected, ref.String())
	}
	slices.Sort(expected)
	server := httptest.NewServer(http.HandlerFunc(m.getStatus))
	defer server.Close()
	cursor := ""
	var seen []string
	for {
		query := url.Values{"limit": {"2"}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		response, err := server.Client().Get(server.URL + "?" + query.Encode())
		require.NoError(t, err)
		var page jetstreamspacesapi.JetstreamSpacesGetStatus_Output
		err = json.NewDecoder(response.Body).Decode(&page)
		_ = response.Body.Close()
		if err != nil || response.StatusCode != 200 {
			t.Fatalf("status page HTTP %d: %v", response.StatusCode, err)
		}
		if page.KnownSpaces != 5 || page.CompletedSpaces != 3 {
			t.Fatalf("status totals became page-local: known=%d complete=%d", page.KnownSpaces, page.CompletedSpaces)
		}
		if len(page.Sources) > 2 {
			t.Fatalf("status ignored page limit: %+v", page.Sources)
		}
		for _, source := range page.Sources {
			seen = append(seen, source.Space)
			if source.Complete != m.completed[syntax.SpaceRef(source.Space)] {
				t.Fatalf("historical coverage changed for %s", source.Space)
			}
		}
		if page.Cursor == nil {
			break
		}
		require.False(t, *page.Cursor == "" || *page.Cursor == cursor, "status cursor did not advance")
		cursor = *page.Cursor
	}
	require.True(t, slices.Equal(seen, expected), "paged status skipped or repeated sources: got=%v want=%v", seen, expected)
	for _, query := range []string{"limit=0", "limit=1001", "limit=NaN", "cursor=not-base64!", "limit=2&limit=3", "unknown=true"} {
		response, err := server.Client().Get(server.URL + "?" + query)
		require.NoError(t, err)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid status query accepted: %s HTTP %d", query, response.StatusCode)
		}
	}
}
