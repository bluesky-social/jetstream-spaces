package archive

import (
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/pebble/v2"
)

const authorIndexPrefix = "archive/author/"

const sourceAuthorIndexPrefix = "archive/sourceAuthor/"

// sourceAuthorOf returns the encoded author and space that a source key
// indexes when it is written.
func sourceAuthorOf(key []byte) (did, space string, ok bool) {
	parts := strings.Split(string(key), "/")
	if len(parts) >= 5 && parts[0] == "source" && parts[1] == "space" && (parts[3] == "heads" || (parts[3] == "repo" && len(parts) >= 6 && (parts[5] == "head" || parts[5] == "receipt"))) {
		return parts[4], parts[2], true
	}
	return "", "", false
}

func stageSourceAuthor(b *pebble.Batch, key []byte) error {
	did, space, ok := sourceAuthorOf(key)
	if !ok {
		return nil
	}
	if err := b.Set([]byte(sourceAuthorIndexPrefix+did+"/"+space), []byte("1"), nil); err != nil {
		return err
	}
	return b.Set([]byte("archive/spaceAuthor/"+space+"/"+did), []byte("1"), nil)
}

func (s *State) recoverSourceAuthors(b *pebble.Batch) error {
	prefix := []byte("source/space/")
	it, err := s.store.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for it.First(); it.Valid(); {
		if err := stageSourceAuthor(b, it.Key()); err != nil {
			return err
		}
		parts := strings.Split(string(it.Key()), "/")
		if len(parts) >= 5 && parts[3] == "repo" {
			it.SeekGE(prefixEnd([]byte(strings.Join(parts[:5], "/") + "/")))
		} else {
			it.Next()
		}
	}
	return it.Error()
}

func authorKey(did, space string) []byte {
	return []byte(authorIndexPrefix + encodePart(did) + "/" + encodePart(space))
}

func retainAuthor(authors map[string]struct{}, ev segment.Event) {
	if ev.Kind.IsMaterialization() && ev.DID != "" {
		authors[string(authorKey(ev.DID, ev.Space))] = struct{}{}
	}
}

func stageAuthors(b *pebble.Batch, authors map[string]struct{}) error {
	for key := range authors {
		if err := b.Set([]byte(key), []byte("1"), nil); err != nil {
			return err
		}
		parts := strings.Split(key, "/")
		if err := b.Set([]byte("archive/spaceAuthor/"+parts[3]+"/"+parts[2]), []byte("1"), nil); err != nil {
			return err
		}
	}
	return nil
}

// HasAuthor reports whether materialized data for this author has been retained,
// including historical data for writers no longer in an authority inventory
// and admitted transactions that are not durable yet.
func (s *State) HasAuthor(did string) (bool, error) {
	encoded := encodePart(did)
	if retained, _ := s.coordinator.pendingAuthor(encoded); retained {
		return true, nil
	}
	return hasPrefix(s.store, []byte(authorIndexPrefix+encoded+"/"))
}

// HasSourceAuthor reports authenticated source interest, including a durable
// write receipt that has not yet materialized any archive records and an
// admitted transaction that is not durable yet.
func (s *State) HasSourceAuthor(did string) (bool, error) {
	encoded := encodePart(did)
	if _, source := s.coordinator.pendingAuthor(encoded); source {
		return true, nil
	}
	return hasPrefix(s.store, []byte(sourceAuthorIndexPrefix+encoded+"/"))
}

func hasPrefix(st *store.Store, prefix []byte) (bool, error) {
	it, err := st.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	if err != nil {
		return false, err
	}
	found := it.First()
	err = it.Error()
	closeErr := it.Close()
	if err != nil {
		return false, err
	}
	return found, closeErr
}

// RetainedAuthors returns every data-bearing author once, in durable index
// order, including authors of admitted transactions that are not durable yet.
func (s *State) RetainedAuthors() ([]string, error) {
	c := s.coordinator
	prefix := []byte(authorIndexPrefix)
	c.overlayMu.RLock()
	encoded := make(map[string]struct{}, len(c.overlay.authors))
	for did := range c.overlay.authors {
		encoded[did] = struct{}{}
	}
	// Opening the iterator under overlayMu gives one consistent view; see scan.
	it, err := s.store.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	c.overlayMu.RUnlock()
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	for it.First(); it.Valid(); {
		parts := strings.Split(string(it.Key()), "/")
		if len(parts) != 4 {
			return nil, errors.New("archive: invalid retained-author index")
		}
		encoded[parts[2]] = struct{}{}
		it.SeekGE(prefixEnd([]byte(authorIndexPrefix + parts[2] + "/")))
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	// Index keys order each author by "<encoded DID>/", not by the bare DID.
	keys := make([]string, 0, len(encoded))
	for did := range encoded {
		keys = append(keys, did+"/")
	}
	slices.Sort(keys)
	var authors []string
	for _, key := range keys {
		did, err := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(key, "/"))
		if err != nil {
			return nil, err
		}
		authors = append(authors, string(did))
	}
	return authors, nil
}

// StagingAuthorDirectory registers an author's staging location before payload
// creation. Purge can then find just that author's folders, not every space.
func StagingAuthorDirectory(dataDir, space, did string) (string, error) {
	spaceID, authorID := StagingSpaceID(space), StagingAuthorID(did)
	index := filepath.Join(dataDir, "staging", ".authors", authorID, spaceID)
	if err := os.MkdirAll(index, 0700); err != nil {
		return "", err
	}
	return filepath.Join(dataDir, "staging", spaceID, authorID), nil
}

func removeAuthorStaging(dataDir, did string) error {
	index := filepath.Join(dataDir, "staging", ".authors", StagingAuthorID(did))
	entries, err := os.ReadDir(index)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := removeStaging(filepath.Join(dataDir, "staging", entry.Name(), StagingAuthorID(did))); err != nil {
			return err
		}
	}
	return removeStaging(index)
}
