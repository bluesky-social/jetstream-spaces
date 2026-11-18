package archive

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/pebble/v2"
)

type pendingDeletion struct{ scope, identity string }

// Retain only protected identities, never iterator-owned payload bytes.
// Canonical deletion markers remain admissible while their intent is pending;
// genuine unscoped public lifecycle rows retain their historical semantics.
func (tx *transaction) admitEvent(ev segment.Event, deletion tombstone.Snapshot) {
	if ev.Space != "" && len(deletion.Spaces) == 0 {
		if tx.spaces == nil {
			tx.spaces = make(map[string]struct{})
		}
		if _, found := tx.spaces[ev.Space]; !found {
			tx.spaces[strings.Clone(ev.Space)] = struct{}{}
		}
	}
	if ev.DID != "" && (ev.Space != "" || ev.Kind.IsMaterialization() || ev.Kind == segment.KindSync || ev.Kind == segment.KindDelete) {
		if tx.accounts == nil {
			tx.accounts = make(map[string]struct{})
		}
		if _, found := tx.accounts[ev.DID]; !found {
			tx.accounts[strings.Clone(ev.DID)] = struct{}{}
		}
	}
}

func (c *coordinator) blockedTransaction(tx *transaction) bool {
	for _, m := range tx.mutations {
		if !m.Delete && c.blockedKey(m.Key) {
			return true
		}
	}
	c.fenceMu.RLock()
	defer c.fenceMu.RUnlock()
	for space := range tx.spaces {
		if c.spaces[space] != 0 || c.pendingSpaces[space] {
			return true
		}
	}
	for did := range tx.accounts {
		if c.accounts[did] != 0 || c.pendingAccounts[did] {
			return true
		}
	}
	return false
}

func (d pendingDeletion) key() []byte {
	return []byte("archive/pending/" + d.scope + "/" + encodePart(d.identity))
}

func acceptedDeletion(m Mutation, parts []string) (pendingDeletion, error) {
	if len(parts) != 3 || m.Delete || !bytes.Equal(m.Value, []byte("1")) {
		return pendingDeletion{}, errors.New("archive: accepted deletion flags are immutable presence markers")
	}
	identity, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(identity) == 0 {
		return pendingDeletion{}, errors.New("archive: invalid accepted deletion identity")
	}
	scope := "space"
	if parts[1] == "deletedAccount" {
		scope = "account"
	}
	return pendingDeletion{scope, string(identity)}, nil
}

func (c *coordinator) deletionApplied(d pendingDeletion) bool {
	c.fenceMu.RLock()
	defer c.fenceMu.RUnlock()
	if d.scope == "space" {
		return c.spaces[d.identity] != 0
	}
	return c.accounts[d.identity] != 0
}

func (c *coordinator) acceptPending(deletions []pendingDeletion) {
	if len(deletions) == 0 {
		return
	}
	c.fenceMu.Lock()
	for _, d := range deletions {
		if d.scope == "space" {
			if c.pendingSpaces == nil {
				c.pendingSpaces = make(map[string]bool)
			}
			c.pendingSpaces[d.identity] = true
		} else {
			if c.pendingAccounts == nil {
				c.pendingAccounts = make(map[string]bool)
			}
			c.pendingAccounts[d.identity] = true
		}
	}
	c.fenceMu.Unlock()
	// This is receipt admission, NOT an applied ledger/tombstone sequence.
	// It closes every data transport immediately, without waiting for source
	// network confirmation or fabrication of a canonical lifecycle row.
	c.gate.CloseAdmission()
}

func (c *coordinator) loadPending() error {
	rows, err := scanOwned(c.state.store, []byte("archive/pending/"))
	if err != nil {
		return err
	}
	var pending []pendingDeletion
	for _, row := range rows {
		parts := strings.Split(string(row.Key), "/")
		if len(parts) != 4 || (parts[2] != "space" && parts[2] != "account") || !bytes.Equal(row.Value, []byte("1")) {
			return errors.New("archive: corrupt accepted deletion intent")
		}
		identity, err := base64.RawURLEncoding.DecodeString(parts[3])
		if err != nil || len(identity) == 0 {
			return errors.New("archive: corrupt accepted deletion identity")
		}
		pending = append(pending, pendingDeletion{parts[2], string(identity)})
	}
	c.acceptPending(pending)
	return nil
}

func stagePendingCompletion(b *pebble.Batch, snap tombstone.Snapshot) error {
	for space := range snap.Spaces {
		if err := b.Delete((pendingDeletion{"space", space}).key(), nil); err != nil {
			return err
		}
	}
	for did := range snap.DIDs {
		if err := b.Delete((pendingDeletion{"account", did}).key(), nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *coordinator) retirePending(snap tombstone.Snapshot) {
	c.fenceMu.Lock()
	defer c.fenceMu.Unlock()
	for space := range snap.Spaces {
		delete(c.pendingSpaces, space)
	}
	for did := range snap.DIDs {
		delete(c.pendingAccounts, did)
	}
}

func (c *coordinator) endPurgeIfReady() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fenceMu.RLock()
	pending := len(c.pendingSpaces) != 0 || len(c.pendingAccounts) != 0
	c.fenceMu.RUnlock()
	if !pending {
		c.gate.EndPurge()
	}
}
