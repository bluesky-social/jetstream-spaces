package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/cockroachdb/pebble/v2"
)

// defaultDurabilityInterval bounds how long an admitted ordinary source
// transaction waits for durability when its segment block has not filled.
const defaultDurabilityInterval = time.Second

// pendingWrite is a transaction's final mutation of one key. The value is
// owned by the transaction and never modified; readers receive copies.
type pendingWrite struct {
	key    string
	value  []byte
	delete bool
}

// repoID is the encoded (space, DID) identity of a repo metadata reset.
type repoID struct{ space, did string }

// repoReset is the applied keyspace that stageRepoMetadataReset clears.
type repoReset struct {
	id                  repoID
	head, lthash, heads string
	index               string // every key with this prefix
}

func newRepoReset(key tombstone.RepoKey) repoReset {
	id := repoID{space: encodePart(key.Space), did: encodePart(key.DID)}
	space := "source/space/" + id.space + "/"
	repo := space + "repo/" + id.did + "/"
	return repoReset{id: id, head: repo + "head", lthash: repo + "lthash", heads: space + "heads/" + id.did, index: repo + "index/"}
}

// overlaps reports whether a scan of prefix can reach a key this reset clears.
func (r repoReset) overlaps(prefix string) bool {
	return strings.HasPrefix(r.head, prefix) || strings.HasPrefix(r.lthash, prefix) || strings.HasPrefix(r.heads, prefix) ||
		strings.HasPrefix(r.index, prefix) || strings.HasPrefix(prefix, r.index)
}

// resetTarget returns the repo whose metadata reset clears key. It matches the
// keys of newRepoReset byte for byte; encoded identities never contain '/'.
func resetTarget(key string) (repoID, bool) {
	rest, ok := strings.CutPrefix(key, "source/space/")
	if !ok {
		return repoID{}, false
	}
	space, rest, ok := strings.Cut(rest, "/")
	if !ok {
		return repoID{}, false
	}
	if did, ok := strings.CutPrefix(rest, "heads/"); ok {
		return repoID{space, did}, !strings.Contains(did, "/")
	}
	if rest, ok = strings.CutPrefix(rest, "repo/"); !ok {
		return repoID{}, false
	}
	did, rest, ok := strings.Cut(rest, "/")
	if !ok {
		return repoID{}, false
	}
	return repoID{space, did}, rest == "head" || rest == "lthash" || strings.HasPrefix(rest, "index/")
}

// index prepares the read view of a transaction before it is queued.
func (tx *transaction) index() {
	writes := make([]pendingWrite, len(tx.mutations))
	for i, m := range tx.mutations {
		writes[i] = pendingWrite{key: string(m.Key), value: m.Value, delete: m.Delete}
	}
	// A Pebble batch applies mutations in order: the last write of a key wins.
	slices.SortStableFunc(writes, func(a, b pendingWrite) int { return strings.Compare(a.key, b.key) })
	kept := writes[:0]
	for i, w := range writes {
		if i+1 == len(writes) || writes[i+1].key != w.key {
			kept = append(kept, w)
		}
	}
	tx.writes = kept
	for key := range tx.resets {
		tx.resetKeys = append(tx.resetKeys, newRepoReset(key))
	}
	seen := make(map[string]struct{})
	for key := range tx.authors {
		did, _, _ := strings.Cut(strings.TrimPrefix(key, authorIndexPrefix), "/")
		if _, found := seen[did]; !found {
			seen[did] = struct{}{}
			tx.retained = append(tx.retained, did)
		}
	}
	clear(seen)
	// stageMutations indexes every non-delete write, even one a later write
	// of the same key deletes.
	for _, m := range tx.mutations {
		if m.Delete {
			continue
		}
		if did, _, ok := sourceAuthorOf(m.Key); ok {
			if _, found := seen[did]; !found {
				seen[did] = struct{}{}
				tx.sourceAuthors = append(tx.sourceAuthors, did)
			}
		}
	}
}

// pendingIndex lets readers observe queued transactions until their metadata
// commits or is dropped. It changes only together with coordinator.pending,
// under coordinator.mu and coordinator.overlayMu.
type pendingIndex struct {
	keys          map[string][]*transaction // writers of a key, in admission order
	resets        map[repoID][]*transaction // resets of a repo, in admission order
	authors       map[string]int            // encoded DID -> transactions retaining it
	sourceAuthors map[string]int            // encoded DID -> transactions indexing it
}

func (p *pendingIndex) add(tx *transaction) {
	if p.keys == nil {
		p.keys = make(map[string][]*transaction)
		p.resets = make(map[repoID][]*transaction)
		p.authors = make(map[string]int)
		p.sourceAuthors = make(map[string]int)
	}
	for _, w := range tx.writes {
		p.keys[w.key] = append(p.keys[w.key], tx)
	}
	for _, r := range tx.resetKeys {
		p.resets[r.id] = append(p.resets[r.id], tx)
	}
	for _, did := range tx.retained {
		p.authors[did]++
	}
	for _, did := range tx.sourceAuthors {
		p.sourceAuthors[did]++
	}
}

func (p *pendingIndex) remove(tx *transaction) {
	for _, w := range tx.writes {
		unlink(p.keys, w.key, tx)
	}
	for _, r := range tx.resetKeys {
		unlink(p.resets, r.id, tx)
	}
	for _, did := range tx.retained {
		release(p.authors, did)
	}
	for _, did := range tx.sourceAuthors {
		release(p.sourceAuthors, did)
	}
}

func unlink[K comparable](index map[K][]*transaction, key K, tx *transaction) {
	list := index[key]
	// Transactions usually retire oldest first, from the front of the list.
	switch i := slices.Index(list, tx); {
	case i == 0:
		list[0] = nil
		list = list[1:]
	case i > 0:
		list = slices.Delete(list, i, i+1)
	}
	if len(list) == 0 {
		delete(index, key)
	} else {
		index[key] = list
	}
}

func release(counts map[string]int, key string) {
	if counts[key] <= 1 {
		delete(counts, key)
	} else {
		counts[key]--
	}
}

func findWrite(writes []pendingWrite, key string) (int, bool) {
	return slices.BinarySearchFunc(writes, key, func(w pendingWrite, key string) int { return strings.Compare(w.key, key) })
}

// lookup resolves key against queued transactions. A write wins over an older
// reset; within one transaction, resets apply before mutations.
func (p *pendingIndex) lookup(key string) (pendingWrite, bool) {
	var writer, resetter *transaction
	if list := p.keys[key]; len(list) > 0 {
		writer = list[len(list)-1]
	}
	if id, ok := resetTarget(key); ok {
		if list := p.resets[id]; len(list) > 0 {
			resetter = list[len(list)-1]
		}
	}
	if writer != nil && (resetter == nil || writer.order >= resetter.order) {
		i, _ := findWrite(writer.writes, key)
		return writer.writes[i], true
	}
	if resetter != nil {
		return pendingWrite{key: key, delete: true}, true
	}
	return pendingWrite{}, false
}

// queueLocked makes tx eligible for the next durable batch and visible to
// readers. The caller holds c.mu.
func (c *coordinator) queueLocked(tx *transaction) {
	c.overlayMu.Lock()
	defer c.overlayMu.Unlock()
	c.admitted++
	tx.order, tx.admittedAt = c.admitted, time.Now()
	c.pending = append(c.pending, tx)
	c.overlay.add(tx)
}

// pendingConflictLocked reports whether a queued transaction changes one of
// these keys. The caller holds c.mu, which every queue change also holds.
func (c *coordinator) pendingConflictLocked(mutations []Mutation) bool {
	if len(c.pending) == 0 {
		return false
	}
	for _, m := range mutations {
		if _, ok := c.overlay.lookup(string(m.Key)); ok {
			return true
		}
	}
	return false
}

// pendingGet resolves key against queued transactions. ok is false when only
// durable state can answer. A durable read after this one is linearizable: a
// key absent here changes durably only by a later admission or a journal.
func (c *coordinator) pendingGet(key []byte) (value []byte, found, ok bool) {
	c.overlayMu.RLock()
	defer c.overlayMu.RUnlock()
	w, ok := c.overlay.lookup(string(key))
	if !ok || w.delete {
		return nil, false, ok
	}
	return bytes.Clone(w.value), true, true
}

func (c *coordinator) pendingAuthor(did string) (retained, source bool) {
	c.overlayMu.RLock()
	defer c.overlayMu.RUnlock()
	return c.overlay.authors[did] > 0, c.overlay.sourceAuthors[did] > 0
}

// scan merges queued transactions over one durable view, in key order.
func (c *coordinator) scan(st *store.Store, prefix []byte) ([]Mutation, error) {
	type staged struct {
		order uint64
		write pendingWrite
	}
	p := string(prefix)
	var writes map[string]staged
	var resets map[repoID]uint64
	c.overlayMu.RLock()
	for _, tx := range c.pending {
		for _, r := range tx.resetKeys {
			if r.overlaps(p) {
				if resets == nil {
					resets = make(map[repoID]uint64)
				}
				resets[r.id] = tx.order
			}
		}
		i, _ := findWrite(tx.writes, p)
		for ; i < len(tx.writes) && strings.HasPrefix(tx.writes[i].key, p); i++ {
			if writes == nil {
				writes = make(map[string]staged)
			}
			writes[tx.writes[i].key] = staged{tx.order, tx.writes[i]}
		}
	}
	// A Pebble iterator is a point-in-time view. Retiring a committed
	// transaction needs overlayMu, so this view is never newer than the queue.
	it, err := st.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	c.overlayMu.RUnlock()
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	hidden := func(key string, order uint64) bool {
		id, ok := resetTarget(key)
		reset, found := resets[id]
		return ok && found && reset > order
	}
	var rows []Mutation
	addPending := func(key string) {
		s := writes[key]
		if !s.write.delete && (len(resets) == 0 || !hidden(key, s.order)) {
			rows = append(rows, Mutation{Key: []byte(key), Value: bytes.Clone(s.write.value)})
		}
	}
	keys := slices.Sorted(maps.Keys(writes))
	next := 0
	for it.First(); it.Valid(); it.Next() {
		key := it.Key()
		for next < len(keys) && keys[next] < string(key) {
			addPending(keys[next])
			next++
		}
		if next < len(keys) && keys[next] == string(key) {
			addPending(keys[next])
			next++
			continue
		}
		if len(resets) != 0 && hidden(string(key), 0) {
			continue
		}
		rows = append(rows, Mutation{Key: bytes.Clone(key), Value: bytes.Clone(it.Value())})
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	for ; next < len(keys); next++ {
		addPending(keys[next])
	}
	return rows, nil
}

func (c *coordinator) durabilityDelay() time.Duration {
	if c.durabilityInterval > 0 {
		return c.durabilityInterval
	}
	return defaultDurabilityInterval
}

// scheduleDrainLocked arms at most one drain timer. The caller holds c.mu.
func (c *coordinator) scheduleDrainLocked(delay time.Duration) {
	if c.drainArmed {
		return
	}
	c.drainArmed = true
	time.AfterFunc(delay, c.drainDue)
}

// drainDue runs once the oldest queued transaction may have reached its
// durability deadline. It never drains an empty queue, because DrainDurability
// always forces a synced commit. The drain uses the current phase's sink: a
// finished phase's writer is closed, and its terminal commit already retired
// every transaction it covered.
func (c *coordinator) drainDue() {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	c.mu.Lock()
	c.drainArmed = false
	if c.fatal != nil || len(c.pending) == 0 {
		c.mu.Unlock()
		return
	}
	if wait := time.Until(c.pending[0].admittedAt.Add(c.durabilityDelay())); wait > 0 {
		// Flushed blocks retired the transactions this timer was armed for.
		c.scheduleDrainLocked(wait)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	// drainLocked records a real failure as fatal. ErrClosed means the
	// runtime is stopping; a closed writer cannot accept more work.
	_ = c.drainLocked(context.Background())
}

// drainLocked makes every queued transaction durable. The caller holds applyMu,
// so no transaction is between admission and queueing.
func (c *coordinator) drainLocked(ctx context.Context) error {
	if c.fatal != nil {
		return c.fatal
	}
	c.mu.Lock()
	idle := len(c.pending) == 0
	c.mu.Unlock()
	if idle {
		return nil
	}
	err := c.sink.writer.DrainDurability(ctx)
	if err == nil || errors.Is(err, ingest.ErrClosed) {
		return err
	}
	// As for a failed Apply after admission: admitted metadata can no longer
	// become durable, so stop publication until restart replays the work.
	c.fatal = fmt.Errorf("archive: source durability drain failed: %w", err)
	c.gate.SetReady(false)
	c.gate.CloseAdmission()
	return c.fatal
}

// Flush makes every admitted source transaction durable now, like the
// checkpoint drains of Jetstream's backfill. Call it before journaling progress
// that must not become durable ahead of admitted transactions.
func (s *Sink) Flush(ctx context.Context) error {
	c := s.coordinator
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if c.sink != s {
		return errors.New("archive: source sink belongs to an earlier runtime phase")
	}
	return c.drainLocked(ctx)
}
