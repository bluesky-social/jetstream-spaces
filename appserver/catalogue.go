package appserver

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

const catalogueResponseLimit = 4 << 20

type catalogueCursor struct {
	Revision string `json:"r"`
	After    string `json:"a"`
}

func (s *Server) listManagedSpaces(w http.ResponseWriter, r *http.Request) {
	query, err := strictQuery(r, "limit", "cursor")
	if err != nil {
		protocolError(w, http.StatusBadRequest, "InvalidRequest")
		return
	}
	limit := 100
	if raw, ok := query["limit"]; ok {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 1000 {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
	}
	managed, err := s.catalogue.ListManagedSpaces(r.Context())
	if err != nil {
		protocolError(w, http.StatusInternalServerError, "InternalServerError")
		return
	}
	// App slices may be shared with policy and storage. Sort only our own copy.
	all := make([]string, len(managed))
	for i, ref := range managed {
		if _, err := syntax.ParseSpaceRef(ref.String()); err != nil {
			protocolError(w, http.StatusInternalServerError, "InternalServerError")
			return
		}
		all[i] = ref.String()
	}
	slices.Sort(all)
	hash := sha256.New()
	_, _ = hash.Write([]byte(s.notificationService))
	for i, ref := range all {
		if i > 0 && all[i-1] == ref {
			protocolError(w, http.StatusInternalServerError, "InternalServerError")
			return
		}
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(ref))
	}
	revision := hex.EncodeToString(hash.Sum(nil))
	start := 0
	if raw, ok := query["cursor"]; ok {
		var cursor catalogueCursor
		if len(raw) > 8192 {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		decoded, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || decodeJSON(decoded, &cursor) != nil || cursor.Revision != revision || cursor.After == "" {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		index, found := slices.BinarySearch(all, cursor.After)
		if !found || index+1 == len(all) {
			protocolError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		start = index + 1
	}
	end := min(start+limit, len(all))
	out := struct {
		Service  string   `json:"service"`
		Spaces   []string `json:"spaces"`
		Revision string   `json:"revision"`
		Cursor   string   `json:"cursor,omitempty"`
	}{Service: s.notificationService, Spaces: all[start:end], Revision: revision}
	if end < len(all) {
		raw, _ := json.Marshal(catalogueCursor{Revision: revision, After: all[end-1]})
		out.Cursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	body, err := json.Marshal(out)
	if err != nil || len(body) > catalogueResponseLimit {
		protocolError(w, http.StatusInternalServerError, "InternalServerError")
		return
	}
	writeJSON(w, body)
}

func strictQuery(r *http.Request, allowed ...string) (map[string]string, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(query))
	for name, values := range query {
		if !slices.Contains(allowed, name) || len(values) != 1 || values[0] == "" {
			return nil, errors.New("invalid query")
		}
		out[name] = values[0]
	}
	return out, nil
}
