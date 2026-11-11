package spacesync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/jetstream/archive"
	"github.com/bluesky-social/space-sync/protocol"
)

const appCataloguePrefix = "source/appCatalogue/space/"
const appCatalogueMetaKey = "source/appCatalogue/meta"

type appCatalogueMeta struct {
	Revision string `json:"revision"`
	Scoped   bool   `json:"scoped"`
}

// loadCatalogue restores accepted membership independently of connected peers.
// Existing selected spaces seed the cache when this archive predates the cache.
func (b *appBroker) loadCatalogue(state *archive.State) error {
	b.refresh.Lock()
	defer b.refresh.Unlock()
	meta := appCatalogueMeta{}
	raw, exists, err := state.GetDurable([]byte(appCatalogueMetaKey))
	if err != nil {
		return err
	}
	if exists && (json.Unmarshal(raw, &meta) != nil || meta.Revision == "") {
		return errors.New("invalid durable app catalogue metadata")
	}
	prefix := appCataloguePrefix
	if !exists {
		prefix = "source/catalogue/"
	}
	rows, err := state.Scan([]byte(prefix))
	if err != nil {
		return err
	}
	spaces := make(map[syntax.SpaceRef]struct{}, len(rows))
	for _, row := range rows {
		ref, err := syntax.ParseSpaceRef(string(row.Value))
		if err != nil || string(row.Key) != prefix+encoded(string(ref)) {
			return errors.New("invalid durable app catalogue space")
		}
		spaces[ref] = struct{}{}
	}
	b.mu.Lock()
	b.state, b.cacheReady, b.scoped = state, exists, meta.Scoped
	b.cached = catalogue{revision: meta.Revision, spaces: spaces}
	b.mu.Unlock()
	return nil
}

// Catalogue replaces only the types owned by successful, complete traversals.
// Failed or disconnected scoped providers retain their previous membership.
// Plain /app keeps its original all-or-error catalogue contract.
func (b *appBroker) Catalogue(ctx context.Context) (catalogue, error) {
	b.refresh.Lock()
	defer b.refresh.Unlock()
	b.mu.Lock()
	var sessions []*appSession
	for session := range b.connections {
		if b.currentLocked(session) {
			sessions = append(sessions, session)
		}
	}
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return catalogue{}, &protocol.Error{Code: protocol.CodeUnavailable}
	}
	type reply struct {
		session *appSession
		cat     catalogue
		err     error
	}
	replies := make(chan reply, len(sessions))
	for _, session := range sessions {
		go func() {
			cat, err := fetchCatalogue(ctx, session.peer)
			if err == nil {
				for ref := range cat.spaces {
					if !session.scope.Allows(ref) {
						err = fmt.Errorf("catalogue contains a space outside connection scope: %s", ref)
						break
					}
				}
			}
			replies <- reply{session, cat, err}
		}()
	}
	results := make([]reply, 0, len(sessions))
	for range sessions {
		results = append(results, <-replies)
	}
	if err := ctx.Err(); err != nil {
		return catalogue{}, err
	}
	for _, result := range results {
		if result.err != nil && b.onCatalogueError != nil {
			b.onCatalogueError(result.err)
		}
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return catalogue{}, &protocol.Error{Code: protocol.CodeUnavailable}
	}
	// Accept replies only while their captured peer still owns the scope.
	// refresh serializes catalogue writers, so connection admission and calls
	// can continue while we build and durably commit the accepted snapshot.
	accepted := make([]reply, 0, len(results))
	for _, result := range results {
		if result.err == nil && b.currentLocked(result.session) {
			accepted = append(accepted, result)
		}
	}
	b.mu.Unlock()
	next := catalogue{spaces: make(map[syntax.SpaceRef]struct{}, len(b.cached.spaces))}
	for ref := range b.cached.spaces {
		next.spaces[ref] = struct{}{}
	}
	success, scoped := false, true
	for _, result := range accepted {
		success = true
		for ref := range next.spaces {
			if result.session.scope.Allows(ref) {
				delete(next.spaces, ref)
			}
		}
		for ref := range result.cat.spaces {
			next.spaces[ref] = struct{}{}
		}
		if result.session.scope == nil {
			scoped = false
			next.revision = result.cat.revision
		}
	}
	if !success {
		plain := len(sessions) == 1 && sessions[0].scope == nil
		if !plain && b.cacheReady && b.scoped {
			return b.cached, nil
		}
		for _, result := range results {
			if result.err != nil {
				return catalogue{}, result.err
			}
		}
		return catalogue{}, &protocol.Error{Code: protocol.CodeUnavailable}
	}
	if scoped {
		refs := make([]string, 0, len(next.spaces))
		for ref := range next.spaces {
			refs = append(refs, ref.String())
		}
		slices.Sort(refs)
		hash := sha256.New()
		for _, ref := range refs {
			_, _ = hash.Write([]byte(ref + "\n"))
		}
		next.revision = hex.EncodeToString(hash.Sum(nil))
	}
	if err := b.saveCatalogue(next, scoped); err != nil {
		return catalogue{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return catalogue{}, &protocol.Error{Code: protocol.CodeUnavailable}
	}
	b.cached, b.cacheReady, b.scoped = next, true, scoped
	return next, nil
}

// Caller holds refresh; journal completion precedes cache publication.
func (b *appBroker) saveCatalogue(next catalogue, scoped bool) error {
	if b.state == nil {
		// Broker-only embedding/tests have no archive.
		return nil
	}
	var mutations []archive.Mutation
	for ref := range b.cached.spaces {
		if _, ok := next.spaces[ref]; !ok {
			mutations = append(mutations, archive.Mutation{Key: []byte(appCataloguePrefix + encoded(ref.String())), Delete: true})
		}
	}
	for ref := range next.spaces {
		_, ok := b.cached.spaces[ref]
		if !ok || !b.cacheReady {
			mutations = append(mutations, archive.Mutation{Key: []byte(appCataloguePrefix + encoded(ref.String())), Value: []byte(ref.String())})
		}
	}
	if !b.cacheReady || next.revision != b.cached.revision || scoped != b.scoped {
		meta, err := json.Marshal(appCatalogueMeta{Revision: next.revision, Scoped: scoped})
		if err != nil {
			return err
		}
		mutations = append(mutations, archive.Mutation{Key: []byte(appCatalogueMetaKey), Value: meta})
	}
	if len(mutations) == 0 {
		return nil
	}
	return b.state.Journal(mutations)
}
