package appclient

import (
	"encoding/json"
	"errors"
	"testing"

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
func TestCatalogueSnapshotPagination(t *testing.T) {
	backend := &memoryBackend{spaces: []syntax.SpaceRef{refB, refA}}
	s := server(t, backend)
	first := page(t, s, `{"limit":1}`)
	if len(first.Spaces) != 1 || first.Spaces[0] != refA.String() || first.Cursor == "" || first.Revision == "" {
		t.Fatal("wrong first page")
	}
	params, _ := json.Marshal(map[string]any{"limit": 1, "cursor": first.Cursor})
	second := page(t, s, string(params))
	if len(second.Spaces) != 1 || second.Spaces[0] != refB.String() || second.Cursor != "" || second.Revision != first.Revision {
		t.Fatal("wrong continuation")
	}
	if backend.spaces[0] != refB {
		t.Fatal("backend snapshot mutated")
	}
	backend.spaces = []syntax.SpaceRef{refA}
	_, err := invoke(s, "listManagedSpaces", string(params))
	assertCode(t, err, "InvalidRequest")
}
func TestCatalogueValidation(t *testing.T) {
	s := server(t, &memoryBackend{})
	for _, params := range []string{`null`, `[]`, `{} {}`, `{"limit":0}`, `{"limit":1001}`, `{"limit":1.5}`, `{"limit":"1"}`, `{"limit":null}`, `{"cursor":null}`, `{"cursor":""}`, `{"cursor":"invalid"}`, `{"unknown":true}`} {
		_, err := invoke(s, "listManagedSpaces", params)
		assertCode(t, err, "InvalidRequest")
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
