package archive

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/jetstreamd"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/pebble/v2"
)

var ErrDeletedScope = errors.New("archive: source scope has been permanently deleted")

type coordinator struct {
	// applyMu owns streamed source transactions, durability drains and
	// writer/purge lifecycle.
	// admissionMu covers one row append or receipt admission, never iteration.
	// mu serializes receipt/purge metadata with durable source promotion.
	// overlayMu lets readers see pending; changes to pending hold mu as well.
	applyMu            sync.Mutex
	admissionMu        sync.Mutex
	mu                 sync.Mutex
	overlayMu          sync.RWMutex
	pending            []*transaction
	overlay            pendingIndex
	admitted           uint64
	durabilityInterval time.Duration
	drainArmed         bool
	fenceMu            sync.RWMutex
	spaces             map[string]uint64
	accounts           map[string]uint64
	deactivated        map[string]bool
	pendingSpaces      map[string]bool
	pendingAccounts    map[string]bool
	state              *State
	sink               *Sink
	runtime            *jetstreamd.Runtime
	gate               *jetstreamd.ServingGate
	dataDir            string
	fatal              error
}

type transaction struct {
	lastSeq    uint64
	mutations  []Mutation
	fences     tombstone.Snapshot
	resets     map[tombstone.RepoKey]struct{}
	spaces     map[string]struct{}
	accounts   map[string]struct{}
	authors    map[string]struct{}
	visibility map[string]bool
	err        error
	// Read view while queued; see transaction.index.
	order         uint64
	admittedAt    time.Time
	writes        []pendingWrite
	resetKeys     []repoReset
	retained      []string
	sourceAuthors []string
}

// Sink streams already-verified staged rows into the runtime's sole writer.
// Iteration must end cleanly before any source metadata is eligible to commit.
type Sink struct {
	coordinator *coordinator
	writer      *ingest.Writer
}

func (s *Sink) State() *State { return s.coordinator.state }

func encodePart(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
func seqBytes(seq uint64) []byte { var b [8]byte; binary.BigEndian.PutUint64(b[:], seq); return b[:] }
func readSeq(b []byte) (uint64, error) {
	if len(b) != 8 {
		return 0, errors.New("archive: corrupt lifecycle sequence")
	}
	return binary.BigEndian.Uint64(b), nil
}
func spacePrefix(space string) []byte { return []byte("source/space/" + encodePart(space) + "/") }

func (c *coordinator) blockedKey(key []byte) bool {
	c.fenceMu.RLock()
	defer c.fenceMu.RUnlock()
	if len(c.spaces) == 0 && len(c.accounts) == 0 && len(c.pendingSpaces) == 0 && len(c.pendingAccounts) == 0 {
		return false
	}
	parts := strings.Split(string(key), "/")
	if len(parts) >= 3 && parts[0] == "source" && (parts[1] == "space" || parts[1] == "catalogue" || parts[1] == "knownSpace" || parts[1] == "receipts") {
		space, err := base64.RawURLEncoding.DecodeString(parts[2])
		if err != nil {
			return true
		}
		if _, ok := c.spaces[string(space)]; ok || c.pendingSpaces[string(space)] {
			return true
		}
		if parts[1] == "space" && len(parts) >= 5 && (parts[3] == "repo" || parts[3] == "heads") {
			did, err := base64.RawURLEncoding.DecodeString(parts[4])
			if err != nil {
				return true
			}
			_, ok := c.accounts[string(did)]
			return ok || c.pendingAccounts[string(did)]
		}
		if parts[1] == "receipts" && len(parts) >= 4 && parts[3] != "" {
			did, err := base64.RawURLEncoding.DecodeString(parts[3])
			if err != nil {
				return true
			}
			_, ok := c.accounts[string(did)]
			return ok || c.pendingAccounts[string(did)]
		}
	}
	if len(parts) >= 4 && parts[0] == "source" && parts[1] == "account" && (parts[2] == "receipt" || parts[2] == "status") {
		did, err := base64.RawURLEncoding.DecodeString(parts[len(parts)-1])
		if err != nil {
			return true
		}
		_, ok := c.accounts[string(did)]
		return ok || c.pendingAccounts[string(did)]
	}
	return false
}

func (c *coordinator) blockedEvent(ev *segment.Event) bool {
	c.fenceMu.RLock()
	_, spaceDeleted := c.spaces[ev.Space]
	spacePending := c.pendingSpaces[ev.Space]
	_, accountDeleted := c.accounts[ev.DID]
	accountPending := c.pendingAccounts[ev.DID]
	c.fenceMu.RUnlock()
	if spaceDeleted {
		return true
	}
	if spacePending {
		if ev.Kind != segment.KindScope || ev.DID != "" {
			return true
		}
		scope, err := segment.UnmarshalScope(ev.Payload)
		return err != nil || scope.Operation != "spaceDeleted"
	}
	// Only genuine unscoped public lifecycle metadata may still be observed;
	// neither private metadata nor public/private records resurrect an author.
	if ev.Space != "" || ev.Kind.IsMaterialization() || ev.Kind == segment.KindDelete || ev.Kind == segment.KindSync {
		return accountDeleted || accountPending
	}
	return false
}

// Apply returns once its rows are appended and its transaction is admitted.
// State reads observe the transaction at once. Its metadata becomes durable
// with the next flushed block: a full block, the periodic drain due
// Config.DurabilityInterval after admission, or the writer's terminal commit
// at clean shutdown. A crash before then loses the transaction; its durable
// receipts or missing head make the producer replay it under new sequences.
// Transactions with deletion fences or visibility changes are durable, and
// their purge or serving change is complete, before Apply returns.
func (s *Sink) Apply(ctx context.Context, rows iter.Seq2[segment.Event, error], mutations []Mutation) (lastSeq uint64, err error) {
	c := s.coordinator
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if c.fatal != nil {
		return 0, c.fatal
	}
	if c.sink != s {
		return 0, errors.New("archive: source sink belongs to an earlier runtime phase")
	}
	owned, err := copyMutations(mutations)
	if err != nil {
		return 0, err
	}
	for _, m := range owned {
		if !m.Delete && c.blockedKey(m.Key) {
			return 0, ErrDeletedScope
		}
	}
	tx := &transaction{mutations: owned, authors: make(map[string]struct{})}
	var fences tombstone.Snapshot
	var resets map[tombstone.RepoKey]struct{}
	purging := false
	visibilityChanged := false
	appended := false
	defer func() {
		if err != nil && !errors.Is(err, ErrDeletedScope) && (appended || purging) {
			// A partial stream never receives its metadata/head. Stop publication
			// until restart can repair from the durable receipt/source journal.
			c.fatal = fmt.Errorf("archive: source transaction failed after admission: %w", err)
			c.gate.SetReady(false)
			c.gate.CloseAdmission()
		}
	}()
	if rows != nil {
		for ev, rowErr := range rows {
			if rowErr != nil {
				return lastSeq, rowErr
			}
			if err = ctx.Err(); err != nil {
				return lastSeq, err
			}
			if c.blockedEvent(&ev) {
				return lastSeq, ErrDeletedScope
			}
			if _, ok := fences.Spaces[ev.Space]; ok {
				return lastSeq, ErrDeletedScope
			}
			if _, ok := fences.DIDs[ev.DID]; ok && (ev.Kind.IsMaterialization() || ev.Kind == segment.KindSync || ev.Kind == segment.KindDelete) {
				return lastSeq, ErrDeletedScope
			}
			if err = segment.ValidateEventVersion(ev, segment.FormatVersion2); err != nil {
				return lastSeq, err
			}
			change, derr := lifecycleEvent(ev)
			if derr != nil {
				return lastSeq, derr
			}
			deletion := change.fences
			hidden := c.deactivated[ev.DID]
			if next, ok := tx.visibility[ev.DID]; ok {
				hidden = next
			}
			changingVisibility := change.account && hidden != change.deactivated
			if (!deletion.Empty() || changingVisibility) && !purging {
				purging = true
				if err = c.gate.BeginPurge(ctx); err != nil {
					return lastSeq, err
				}
			}
			if changingVisibility {
				visibilityChanged = true
				if tx.visibility == nil {
					tx.visibility = make(map[string]bool)
				}
				tx.visibility[strings.Clone(ev.DID)] = change.deactivated
			}
			c.admissionMu.Lock()
			if c.blockedEvent(&ev) {
				err = ErrDeletedScope
			} else {
				// A writer failure may follow the append itself (flush/hook).
				// Such persistence failures remain fatal even on the first row.
				appended = true
				err = s.writer.Append(ctx, &ev)
			}
			c.admissionMu.Unlock()
			if err != nil {
				return lastSeq, err
			}
			tx.admitEvent(ev, deletion)
			retainAuthor(tx.authors, ev)
			lastSeq = ev.Seq
			reset, rerr := scopedRepoReset(ev)
			if rerr != nil {
				return lastSeq, rerr
			}
			if reset {
				if resets == nil {
					resets = make(map[tombstone.RepoKey]struct{})
				}
				key := tombstone.RepoKey{Space: ev.Space, DID: ev.DID}
				if _, found := resets[key]; !found {
					resets[tombstone.RepoKey{Space: strings.Clone(ev.Space), DID: strings.Clone(ev.DID)}] = struct{}{}
				}
			}
			if !deletion.Empty() {
				for space, ts := range deletion.Spaces {
					ts.Seq = ev.Seq
					deletion.Spaces[space] = ts
				}
				for did, ts := range deletion.DIDs {
					ts.Seq = ev.Seq
					deletion.DIDs[did] = ts
				}
				fences.Merge(deletion)
			}
		}
	}
	if err = ctx.Err(); err != nil {
		return lastSeq, err
	}
	if !appended {
		lastSeq = s.writer.NextSeq() - 1
	}
	// Only a clean end-of-iteration makes this immutable group eligible. Hooks
	// during earlier full blocks could not see it.
	tx.lastSeq, tx.fences, tx.resets = lastSeq, fences, resets
	tx.index()
	c.mu.Lock()
	if !purging {
		// No deletion fence or visibility change (either starts a purge). A
		// later full block, the periodic drain or the terminal commit makes
		// this group durable. Admission-time suppression reports at once;
		// commit-time suppression drops the group without a caller to tell.
		defer c.mu.Unlock()
		if c.blockedTransaction(tx) {
			return lastSeq, ErrDeletedScope
		}
		c.queueLocked(tx)
		c.scheduleDrainLocked(c.durabilityDelay())
		return lastSeq, nil
	}
	c.queueLocked(tx)
	c.mu.Unlock()
	// Fences and visibility changes stay synchronous: the purge and serving
	// update below must follow their committed metadata.
	if err = s.writer.DrainDurability(ctx); err != nil {
		return lastSeq, err
	}
	if tx.err != nil {
		return lastSeq, tx.err
	}
	if !fences.Empty() {
		if err = s.finishPurge(ctx, fences); err != nil {
			return lastSeq, err
		}
	}
	if visibilityChanged && fences.Empty() && c.runtime != nil {
		if err = c.runtime.SetDeactivatedAccounts(ctx, c.deactivated); err != nil {
			return lastSeq, err
		}
	}
	if purging {
		c.endPurgeIfReady()
	}
	return lastSeq, nil
}

func (c *coordinator) onDurableBatch(ctx context.Context, b *pebble.Batch, nextSeq uint64, force bool, prepareValue any) (afterCommit func(), afterDone func(error), err error) {
	// Keep receipt admission ordered against the check AND the synced commit.
	// Returning suppression as a hook error would strand the writer after a
	// valid partial append, preventing the canonical marker and physical purge.
	c.mu.Lock()
	var eligible []*transaction
	defer func() {
		if err != nil || len(eligible) == 0 {
			c.mu.Unlock()
		}
	}()
	for _, tx := range c.pending {
		if tx.lastSeq >= nextSeq {
			continue
		}
		if c.blockedTransaction(tx) {
			tx.err = ErrDeletedScope
			eligible = append(eligible, tx)
			continue
		}
		for key := range tx.resets {
			if err := stageRepoMetadataReset(b, key); err != nil {
				return nil, nil, err
			}
		}
		if err := stageMutations(b, tx.mutations); err != nil {
			return nil, nil, err
		}
		if err := stageAuthors(b, tx.authors); err != nil {
			return nil, nil, err
		}
		if err := stageFences(b, tx.fences); err != nil {
			return nil, nil, err
		}
		if err := stageVisibility(b, tx.visibility); err != nil {
			return nil, nil, err
		}
		if err := b.Set([]byte("archive/recoveredThrough"), seqBytes(tx.lastSeq), nil); err != nil {
			return nil, nil, err
		}
		eligible = append(eligible, tx)
	}
	if len(eligible) == 0 {
		return nil, nil, nil
	}
	return func() {
		c.fenceMu.Lock()
		defer c.fenceMu.Unlock()
		for _, tx := range eligible {
			if tx.err != nil {
				continue
			}
			for space, ts := range tx.fences.Spaces {
				c.spaces[space] = max(c.spaces[space], ts.Seq)
			}
			for did, ts := range tx.fences.DIDs {
				c.accounts[did] = max(c.accounts[did], ts.Seq)
			}
			for did, hidden := range tx.visibility {
				c.setVisibility(did, hidden)
			}
		}
		c.overlayMu.Lock()
		defer c.overlayMu.Unlock()
		retired := make(map[*transaction]struct{}, len(eligible))
		for _, tx := range eligible {
			retired[tx] = struct{}{}
			c.overlay.remove(tx)
		}
		c.pending = slices.DeleteFunc(c.pending, func(tx *transaction) bool {
			_, done := retired[tx]
			return done
		})
	}, func(error) { c.mu.Unlock() }, nil
}

func stageFences(b *pebble.Batch, snap tombstone.Snapshot) error {
	for space, ts := range snap.Spaces {
		for _, prefix := range []string{"archive/fence/space/", "archive/purge/space/"} {
			if err := b.Set([]byte(prefix+encodePart(space)), seqBytes(ts.Seq), nil); err != nil {
				return err
			}
		}
		if err := b.Set([]byte("source/deletedSpace/"+encodePart(space)), []byte("1"), nil); err != nil {
			return err
		}
	}
	for did, ts := range snap.DIDs {
		for _, prefix := range []string{"archive/fence/account/", "archive/purge/account/"} {
			if err := b.Set([]byte(prefix+encodePart(did)), seqBytes(ts.Seq), nil); err != nil {
				return err
			}
		}
		if err := b.Set([]byte("source/deletedAccount/"+encodePart(did)), []byte("1"), nil); err != nil {
			return err
		}
	}
	return nil
}

func (s *Sink) PurgeSpace(ctx context.Context, space string) error {
	c := s.coordinator
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if c.sink != s {
		return errors.New("archive: source sink belongs to an earlier runtime phase")
	}
	c.fenceMu.RLock()
	seq, ok := c.spaces[space]
	c.fenceMu.RUnlock()
	if !ok {
		return errors.New("archive: PurgeSpace requires a durable spaceDeleted marker")
	}
	if _, pending, err := getOwned(c.state.store, []byte("archive/purge/space/"+encodePart(space))); err != nil {
		return err
	} else if !pending {
		return nil
	}
	if err := c.gate.BeginPurge(ctx); err != nil {
		return err
	}
	snap := tombstone.NewSnapshot()
	snap.Spaces[space] = tombstone.DIDTombstone{Seq: seq, Reason: "space"}
	if err := s.finishPurge(ctx, snap); err != nil {
		return err
	}
	c.endPurgeIfReady()
	return nil
}
