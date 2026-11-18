package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/cockroachdb/pebble/v2"
)

// State owns only the producer's source/ keyspace in the engine's Pebble DB.
// Receipt journaling is synced independently. Applied heads/indexes belong to
// Sink.Apply: reads observe an admitted transaction at once, while its
// metadata commits with a later flushed block, never before its segment fsync.
// GetDurable reads committed state only.
type State struct {
	store       *store.Store
	coordinator *coordinator
}

func sourceKey(key []byte) error {
	if !bytes.HasPrefix(key, []byte("source/")) {
		return fmt.Errorf("archive: source key must begin source/: %q", key)
	}
	return nil
}

// Get reads source state, including admitted transactions that are not
// durable yet, in admission order.
func (s *State) Get(key []byte) ([]byte, bool, error) {
	if err := sourceKey(key); err != nil {
		return nil, false, err
	}
	if s.store == nil {
		return nil, false, errors.New("archive: source state has not started")
	}
	if value, found, ok := s.coordinator.pendingGet(key); ok {
		return value, found, nil
	}
	return getOwned(s.store, key)
}

// GetDurable reads committed source state only. It ignores admitted
// transactions whose metadata has not reached a durable batch yet.
func (s *State) GetDurable(key []byte) ([]byte, bool, error) {
	if err := sourceKey(key); err != nil {
		return nil, false, err
	}
	if s.store == nil {
		return nil, false, errors.New("archive: source state has not started")
	}
	return getOwned(s.store, key)
}

func getOwned(st *store.Store, key []byte) ([]byte, bool, error) {
	value, closer, err := st.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	owned := bytes.Clone(value)
	if err := closer.Close(); err != nil {
		return nil, false, err
	}
	return owned, true, nil
}

// Scan reads source state under prefix in key order, including admitted
// transactions that are not durable yet.
func (s *State) Scan(prefix []byte) ([]Mutation, error) {
	if err := sourceKey(prefix); err != nil {
		return nil, err
	}
	if s.store == nil {
		return nil, errors.New("archive: source state has not started")
	}
	return s.coordinator.scan(s.store, prefix)
}

func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

func scanOwned(st *store.Store, prefix []byte) ([]Mutation, error) {
	it, err := st.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var rows []Mutation
	for it.First(); it.Valid(); it.Next() {
		rows = append(rows, Mutation{Key: bytes.Clone(it.Key()), Value: bytes.Clone(it.Value())})
	}
	return rows, it.Error()
}

func copyMutations(mutations []Mutation) ([]Mutation, error) {
	out := make([]Mutation, len(mutations))
	for i, m := range mutations {
		if err := sourceKey(m.Key); err != nil {
			return nil, err
		}
		out[i] = Mutation{Key: bytes.Clone(m.Key), Value: bytes.Clone(m.Value), Delete: m.Delete}
	}
	return out, nil
}

func stageMutations(b *pebble.Batch, mutations []Mutation) error {
	for _, m := range mutations {
		var err error
		if m.Delete {
			err = b.Delete(m.Key, nil)
		} else {
			err = b.Set(m.Key, m.Value, nil)
		}
		if err != nil {
			return err
		}
		if !m.Delete {
			if err := stageSourceAuthor(b, m.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

// Journal durably records receipts before it returns. If an admitted
// transaction that is not durable yet changes a journaled key, that transaction
// commits first, so durable order matches admission order. An ordinary receipt
// batch is sequenced under the admission locks but waits for its WAL sync after
// releasing them, so concurrent receipts and row appends share fsyncs instead
// of queueing behind each one. Accepted deletions stay fully synchronous: they
// fence later admission only once durable.
func (s *State) Journal(mutations []Mutation) error {
	c := s.coordinator
	c.admissionMu.Lock()
	c.mu.Lock()
	if !c.pendingConflictLocked(mutations) {
		wait, err := s.journalLocked(mutations)
		c.mu.Unlock()
		c.admissionMu.Unlock()
		return finishJournal(wait, err)
	}
	c.mu.Unlock()
	c.admissionMu.Unlock()
	// Lock order is applyMu, admissionMu, mu. Holding applyMu also keeps new
	// transactions out until this journal commits.
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if err := c.drainLocked(context.Background()); err != nil {
		return err
	}
	c.admissionMu.Lock()
	c.mu.Lock()
	if c.pendingConflictLocked(mutations) {
		c.mu.Unlock()
		c.admissionMu.Unlock()
		return errors.New("archive: admitted source metadata did not become durable before journal")
	}
	wait, err := s.journalLocked(mutations)
	c.mu.Unlock()
	c.admissionMu.Unlock()
	return finishJournal(wait, err)
}

func finishJournal(wait func() error, err error) error {
	if err != nil || wait == nil {
		return err
	}
	return wait()
}

// journalLocked sequences receipts. The caller holds admissionMu and mu. A
// non-nil wait must be called after releasing them; Journal returns only after
// it reports the WAL sync.
func (s *State) journalLocked(mutations []Mutation) (wait func() error, err error) {
	c := s.coordinator
	if s.store == nil {
		return nil, errors.New("archive: source state has not started")
	}
	var accepted []pendingDeletion
	for _, m := range mutations {
		if err := sourceKey(m.Key); err != nil {
			return nil, err
		}
		parts := strings.Split(string(m.Key), "/")
		if len(parts) >= 6 && parts[1] == "space" && parts[3] == "repo" && (parts[5] == "head" || parts[5] == "index" || parts[5] == "lthash") {
			return nil, errors.New("archive: applied repo metadata must use Sink.Apply, not receipt Journal")
		}
		if string(m.Key) == "source/account/appliedCursor" {
			return nil, errors.New("archive: applied account cursor must use Sink.Apply")
		}
		if len(parts) >= 2 && (parts[1] == "catalogue" || parts[1] == "knownSpace") {
			return nil, errors.New("archive: applied space membership index must use Sink.Apply")
		}
		if len(parts) >= 4 && parts[1] == "space" && parts[3] == "heads" {
			return nil, errors.New("archive: applied author-head index must use Sink.Apply")
		}
		if len(parts) >= 2 && (parts[1] == "deletedSpace" || parts[1] == "deletedAccount") {
			deletion, err := acceptedDeletion(m, parts)
			if err != nil {
				return nil, err
			}
			if !c.deletionApplied(deletion) {
				accepted = append(accepted, deletion)
			}
		}
		if !m.Delete && c.blockedKey(m.Key) {
			return nil, ErrDeletedScope
		}
	}
	b := s.store.NewBatch()
	if err := stageMutations(b, mutations); err != nil {
		_ = b.Close()
		return nil, err
	}
	for _, deletion := range accepted {
		if err := b.Set(deletion.key(), []byte("1"), nil); err != nil {
			_ = b.Close()
			return nil, err
		}
	}
	if len(accepted) == 0 {
		if err := s.store.CommitNoSyncWait(b); err != nil {
			_ = b.Close()
			return nil, err
		}
		return func() error {
			defer func() { _ = b.Close() }()
			return b.SyncWait()
		}, nil
	}
	defer func() { _ = b.Close() }()
	// Close data serving before the receipt becomes readable. Committing first
	// leaves a window in which the deletion is durably accepted but payloads
	// are still served. A failed commit leaves the gate closed (fail closed).
	c.gate.CloseAdmission()
	if err := s.store.Commit(b, pebble.Sync); err != nil {
		return nil, err
	}
	c.acceptPending(accepted)
	return nil, nil
}
