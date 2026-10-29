package appclient

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/internal/appwire"
	"github.com/bluesky-social/space-sync/protocol"
)

const catalogueResponseLimit = 4 << 20

type catalogueCursor struct {
	Revision string `json:"r"`
	After    string `json:"a"`
}

func (s *Client) listManagedSpaces(ctx context.Context, raw json.RawMessage, respond func(any) error) error {
	var input struct {
		Limit  *int    `json:"limit,omitempty"`
		Cursor *string `json:"cursor,omitempty"`
	}
	invalid := &protocol.Error{Code: protocol.CodeInvalidRequest}
	internal := &protocol.Error{Code: protocol.CodeInternalServerError}
	if appwire.Decode(raw, &input) != nil {
		return invalid
	}
	// Explicit null is not an integer or string.
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(raw, &fields)
	if _, ok := fields["limit"]; ok && input.Limit == nil {
		return invalid
	}
	if _, ok := fields["cursor"]; ok && input.Cursor == nil {
		return invalid
	}
	limit := 100
	if input.Limit != nil {
		limit = *input.Limit
	}
	if limit < 1 || limit > 1000 {
		return invalid
	}
	managed, err := s.backend.ListManagedSpaces(ctx)
	if err != nil {
		return internal
	}
	all := make([]string, len(managed))
	for i, ref := range managed {
		if _, err := syntax.ParseSpaceRef(ref.String()); err != nil {
			return internal
		}
		all[i] = ref.String()
	}
	slices.Sort(all)
	hash := sha256.New()
	for i, ref := range all {
		if i > 0 && all[i-1] == ref {
			return internal
		}
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(ref))
	}
	revision := hex.EncodeToString(hash.Sum(nil))
	start := 0
	if input.Cursor != nil {
		if len(*input.Cursor) > 8192 {
			return invalid
		}
		var cursor catalogueCursor
		decoded, err := base64.RawURLEncoding.DecodeString(*input.Cursor)
		if err != nil || appwire.Decode(decoded, &cursor) != nil || cursor.Revision != revision || cursor.After == "" {
			return invalid
		}
		index, found := slices.BinarySearch(all, cursor.After)
		if !found || index+1 == len(all) {
			return invalid
		}
		start = index + 1
	}
	end := min(start+limit, len(all))
	out := protocol.ListManagedSpacesResult{Spaces: all[start:end], Revision: revision}
	if end < len(all) {
		encoded, _ := json.Marshal(catalogueCursor{Revision: revision, After: all[end-1]})
		cursor := base64.RawURLEncoding.EncodeToString(encoded)
		out.Cursor = &cursor
	}
	body, err := json.Marshal(out)
	if err != nil || len(body) > catalogueResponseLimit {
		return internal
	}
	return respond(json.RawMessage(body))
}
