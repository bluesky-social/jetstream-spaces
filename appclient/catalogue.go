package appclient

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/internal/appwire"
	"github.com/bluesky-social/jetstream-spaces/protocol"
)

const (
	catalogueResponseLimit = 4 << 20
	catalogueSnapshotTTL   = time.Minute
)

type catalogueCursor struct {
	Snapshot string `json:"s"`
	Revision string `json:"r"`
	After    string `json:"a"`
}

type catalogueSnapshot struct {
	id       string
	revision string
	spaces   []string
}

// cataloguePages serves managed-space listings and owns all pagination state.
// gate admits one catalogue operation at a time without queuing other handlers.
// mu protects the snapshot and expiry timer. Never hold it during backend calls
// or response writes.
type cataloguePages struct {
	list func(context.Context) ([]syntax.SpaceRef, error)
	gate chan struct{}
	mu   sync.Mutex

	snapshot   *catalogueSnapshot
	generation uint64
	expires    time.Time
	timer      *time.Timer
}

func newCataloguePages(list func(context.Context) ([]syntax.SpaceRef, error)) cataloguePages {
	return cataloguePages{list: list, gate: make(chan struct{}, 1)}
}

func (c *cataloguePages) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clearLocked()
}

func (c *cataloguePages) discard(snapshotID string, generation uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.snapshot != nil && c.snapshot.id == snapshotID && c.generation == generation {
		c.clearLocked()
	}
}

func (c *cataloguePages) clearLocked() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.snapshot = nil
	c.expires = time.Time{}
}

func (c *cataloguePages) retainLocked(snapshot *catalogueSnapshot) uint64 {
	if c.timer != nil {
		c.timer.Stop()
	}
	c.snapshot = snapshot
	c.generation++
	generation := c.generation
	c.expires = time.Now().Add(catalogueSnapshotTTL)
	// Stopped timer callbacks must not retain the full catalogue.
	snapshotID := snapshot.id
	c.timer = time.AfterFunc(catalogueSnapshotTTL, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		// A previous timer can already be running when a page renews the expiry.
		if c.snapshot != nil && c.snapshot.id == snapshotID && c.generation == generation {
			c.clearLocked()
		}
	})
	return generation
}

// resume validates a continuation and renews its snapshot in the same critical
// section. Expiry cannot clear a snapshot between admission and renewal.
func (c *cataloguePages) resume(cursor catalogueCursor) (*catalogueSnapshot, int, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.snapshot != nil && !time.Now().Before(c.expires) {
		c.clearLocked()
	}
	snapshot := c.snapshot
	if snapshot == nil || cursor.Snapshot != snapshot.id || cursor.Revision != snapshot.revision {
		return nil, 0, 0
	}
	index, found := slices.BinarySearch(snapshot.spaces, cursor.After)
	if !found || index+1 == len(snapshot.spaces) {
		return nil, 0, 0
	}
	return snapshot, index + 1, c.retainLocked(snapshot)
}

func (c *cataloguePages) listManagedSpaces(ctx context.Context, raw json.RawMessage, respond func(any) error) error {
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
	select {
	case c.gate <- struct{}{}:
	default:
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	release := sync.OnceFunc(func() { <-c.gate })
	defer release()
	if ctx.Err() != nil {
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	var snapshot *catalogueSnapshot
	var generation uint64
	start := 0
	if input.Cursor == nil {
		// Starting a new traversal retires the previous one, even when its
		// membership hash is unchanged. Cursors belong to one traversal only.
		c.clear()
		var err error
		snapshot, err = c.loadSnapshot(ctx)
		if err != nil {
			return err
		}
	} else {
		if len(*input.Cursor) > 8192 {
			return invalid
		}
		var cursor catalogueCursor
		decoded, err := base64.RawURLEncoding.DecodeString(*input.Cursor)
		if err != nil || appwire.Decode(decoded, &cursor) != nil || cursor.Snapshot == "" || cursor.After == "" {
			return invalid
		}
		snapshot, start, generation = c.resume(cursor)
		if snapshot == nil {
			return invalid
		}
	}
	end := min(start+limit, len(snapshot.spaces))
	out := protocol.ListManagedSpacesResult{Spaces: snapshot.spaces[start:end], Revision: snapshot.revision}
	if end < len(snapshot.spaces) {
		encoded, _ := json.Marshal(catalogueCursor{Snapshot: snapshot.id, Revision: snapshot.revision, After: snapshot.spaces[end-1]})
		cursor := base64.RawURLEncoding.EncodeToString(encoded)
		out.Cursor = &cursor
	}
	body, err := json.Marshal(out)
	if err != nil || len(body) > catalogueResponseLimit {
		c.clear()
		return internal
	}
	if ctx.Err() != nil {
		c.clear()
		return &protocol.Error{Code: protocol.CodeUnavailable}
	}
	if out.Cursor == nil {
		c.clear()
	} else if input.Cursor == nil {
		c.mu.Lock()
		generation = c.retainLocked(snapshot)
		c.mu.Unlock()
	}
	// The daemon can request its next page as soon as it reads this reply,
	// before respond returns. Publish the page state and admit that next call.
	// Keep only the ID across the write so replaced snapshots can be collected.
	snapshotID := snapshot.id
	release()
	if err := respond(json.RawMessage(body)); err != nil {
		c.discard(snapshotID, generation)
		return err
	}
	return nil
}

func (c *cataloguePages) loadSnapshot(ctx context.Context) (*catalogueSnapshot, error) {
	internal := &protocol.Error{Code: protocol.CodeInternalServerError}
	managed, err := c.list(ctx)
	if err != nil {
		return nil, internal
	}
	all := make([]string, len(managed))
	for i, ref := range managed {
		if _, err := syntax.ParseSpaceRef(ref.String()); err != nil {
			return nil, internal
		}
		all[i] = ref.String()
	}
	slices.Sort(all)
	hash := sha256.New()
	for i, ref := range all {
		if i > 0 && all[i-1] == ref {
			return nil, internal
		}
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(ref))
	}
	return &catalogueSnapshot{id: rand.Text(), revision: hex.EncodeToString(hash.Sum(nil)), spaces: all}, nil
}
