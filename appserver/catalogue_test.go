package appserver_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

type cataloguePage struct {
	Service  string   `json:"service"`
	Spaces   []string `json:"spaces"`
	Revision string   `json:"revision"`
	Cursor   string   `json:"cursor"`
}

func TestCatalogueRevisionAndStrictPagination(t *testing.T) {
	c := &memoryCatalogue{managed: []syntax.SpaceRef{refB, refA}}
	cfg := config(c)
	h := private(server(t, cfg))
	first := request(h, http.MethodGet, cataloguePath+"?limit=1", nil, "")
	var page cataloguePage
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if first.Code != 200 || !slices.Equal(page.Spaces, []string{refA.String()}) || page.Cursor == "" || page.Revision == "" || page.Service != service {
		t.Fatal("catalogue did not return first ordered page")
	}
	if !slices.Equal(c.managed, []syntax.SpaceRef{refB, refA}) {
		t.Fatal("catalogue sorted app-owned storage in place")
	}
	target := cataloguePath + "?cursor=" + url.QueryEscape(page.Cursor) + "&limit=1"
	second := request(h, http.MethodGet, target, nil, "")
	var next cataloguePage
	if err := json.Unmarshal(second.Body.Bytes(), &next); err != nil {
		t.Fatal(err)
	}
	if second.Code != 200 || !slices.Equal(next.Spaces, []string{refB.String()}) || next.Revision != page.Revision || next.Cursor != "" {
		t.Fatal("catalogue pages lost ordering, revision, or terminal cursor")
	}
	c.managed = []syntax.SpaceRef{refA, refB}
	unchanged := request(h, http.MethodGet, cataloguePath, nil, "")
	var same cataloguePage
	if err := json.Unmarshal(unchanged.Body.Bytes(), &same); err != nil || same.Revision != page.Revision {
		t.Fatal("input ordering changed snapshot revision")
	}
	cfg.NotificationService = "did:web:other-app.example#space-sync"
	if got := request(private(server(t, cfg)), http.MethodGet, target, nil, "").Code; got != 400 {
		t.Fatal("cursor crossed notification service identity")
	}
	c.managed = []syntax.SpaceRef{refA}
	if got := request(h, http.MethodGet, target, nil, "").Code; got != 400 {
		t.Fatal("stale catalogue cursor was accepted")
	}
	for _, query := range []string{
		"limit=0", "limit=1001", "limit=1&limit=2", "limit=%zz", "limit=1;cursor=x",
		"limit=", "unknown=x", "cursor=", "cursor=bad", "cursor=" + strings.Repeat("A", 8193),
	} {
		if got := request(h, http.MethodGet, cataloguePath+"?"+query, nil, "").Code; got != 400 {
			t.Fatalf("accepted malformed query %q", query)
		}
	}
	current := request(h, http.MethodGet, cataloguePath, nil, "")
	var currentPage cataloguePage
	if err := json.Unmarshal(current.Body.Bytes(), &currentPage); err != nil {
		t.Fatal(err)
	}
	for _, after := range []string{refA.String(), refB.String(), ""} {
		raw, _ := json.Marshal(map[string]string{"r": currentPage.Revision, "a": after})
		cursor := base64.RawURLEncoding.EncodeToString(raw)
		if got := request(h, http.MethodGet, cataloguePath+"?cursor="+cursor, nil, "").Code; got != 400 {
			t.Fatal("invalid or stale cursor accepted")
		}
	}
}

func TestCatalogueRequiresValidUniqueDIDReferences(t *testing.T) {
	for _, refs := range [][]syntax.SpaceRef{
		{refA, refA}, {"not-a-space"}, {"at://handle.example/space/com.example.board/a"},
	} {
		w := request(private(server(t, config(&memoryCatalogue{managed: refs}))), http.MethodGet, cataloguePath, nil, "")
		if w.Code != 500 || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("invalid app catalogue returned %d", w.Code)
		}
	}
	w := request(private(server(t, config(&memoryCatalogue{}))), http.MethodGet, cataloguePath, nil, "")
	var page cataloguePage
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || page.Spaces == nil || len(page.Spaces) != 0 || page.Cursor != "" {
		t.Fatal("empty catalogue must encode [] without a cursor")
	}
}

func TestCatalogueMaximumPageStaysWithinBodyBound(t *testing.T) {
	refs := make([]syntax.SpaceRef, 1001)
	did := syntax.DID("did:web:" + strings.Repeat("a", 2040))
	for i := range refs {
		refs[i] = syntax.NewSpaceRef(did, "com.example.board", syntax.RecordKey(fmt.Sprintf("%0512d", i)))
	}
	h := private(server(t, config(&memoryCatalogue{managed: refs})))
	w := request(h, http.MethodGet, cataloguePath+"?limit=1000", nil, "")
	var page cataloguePage
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if w.Code != 200 || len(page.Spaces) != 1000 || page.Cursor == "" || w.Body.Len() > 4<<20 {
		t.Fatal("maximum catalogue page violated count or body bound")
	}
	last := request(h, http.MethodGet, cataloguePath+"?cursor="+url.QueryEscape(page.Cursor), nil, "")
	page = cataloguePage{}
	if err := json.Unmarshal(last.Body.Bytes(), &page); err != nil || last.Code != 200 || len(page.Spaces) != 1 || page.Cursor != "" {
		t.Fatal("long reference cursor failed to continue")
	}
}
