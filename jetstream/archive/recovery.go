package archive

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/pebble/v2"
)

// StagingSpaceID and StagingAuthorID are bounded, deterministic filesystem
// components. Their source/Pebble identities remain the original full strings.
func StagingSpaceID(space string) string {
	sum := sha256.Sum256([]byte(space))
	return hex.EncodeToString(sum[:])
}
func StagingAuthorID(did string) string {
	sum := sha256.Sum256([]byte(did))
	return hex.EncodeToString(sum[:])
}

func (c *coordinator) loadFences() error {
	rows, err := scanOwned(c.state.store, []byte("archive/fence/"))
	if err != nil {
		return err
	}
	c.fenceMu.Lock()
	defer c.fenceMu.Unlock()
	for _, row := range rows {
		parts := strings.Split(string(row.Key), "/")
		if len(parts) != 4 {
			return errors.New("archive: corrupt lifecycle fence key")
		}
		identity, err := base64.RawURLEncoding.DecodeString(parts[3])
		if err != nil {
			return err
		}
		seq, err := readSeq(row.Value)
		if err != nil || seq == 0 {
			return errors.New("archive: corrupt lifecycle fence sequence")
		}
		switch parts[2] {
		case "space":
			c.spaces[string(identity)] = seq
		case "account":
			c.accounts[string(identity)] = seq
		default:
			return errors.New("archive: unknown lifecycle fence scope")
		}
	}
	return nil
}

func (s *Sink) recover(ctx context.Context) error {
	c := s.coordinator
	through := uint64(0)
	if raw, found, err := getOwned(c.state.store, []byte("archive/recoveredThrough")); err != nil {
		return err
	} else if found {
		through, err = readSeq(raw)
		if err != nil {
			return err
		}
	}
	_, indexed, err := getOwned(c.state.store, []byte("archive/authorIndexVersion"))
	if err != nil {
		return err
	}
	visibilityVersion, visibilityIndexed, err := getOwned(c.state.store, []byte(visibilityVersionKey))
	if err != nil {
		return err
	}
	if visibilityIndexed && string(visibilityVersion) != "1" {
		return errors.New("archive: unsupported account visibility version")
	}
	authors := make(map[string]struct{})
	fences := tombstone.NewSnapshot()
	var resets map[tombstone.RepoKey]struct{}
	visit := func(events []segment.Event) error {
		for _, ev := range events {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !indexed || ev.Seq > through {
				retainAuthor(authors, ev)
			}
			if ev.Seq <= through && visibilityIndexed {
				continue
			}
			change, err := lifecycleEvent(ev)
			if err != nil {
				return err
			}
			if change.account {
				c.setVisibility(ev.DID, change.deactivated)
			}
			if ev.Seq <= through {
				continue
			}
			reset, err := scopedRepoReset(ev)
			if err != nil {
				return err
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
			fences.Merge(change.fences)
		}
		return nil
	}
	files, err := ingest.SegmentFiles(s.writer.SegmentsDir())
	if err != nil {
		return err
	}
	for _, file := range files {
		reader, err := segment.Open(segment.ReaderConfig{Path: file.Path})
		if errors.Is(err, segment.ErrActiveSegment) {
			if err := segment.WalkActive(file.Path, visit); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		for i, block := range reader.Blocks() {
			if indexed && visibilityIndexed && block.MaxSeq <= through {
				continue
			}
			events, err := reader.DecodeBlock(i)
			if err != nil {
				_ = reader.Close()
				return err
			}
			if err := visit(events); err != nil {
				_ = reader.Close()
				return err
			}
		}
		if err := reader.Close(); err != nil {
			return err
		}
	}
	// Segment.Open/WalkActive only visit complete durable blocks. Recovering a
	// deletion fence here repairs the crash between block fsync and Pebble sync,
	// without promoting any missing source head/index mutations.
	b := c.state.store.NewBatch()
	if !indexed {
		if err := c.state.recoverSourceAuthors(b); err != nil {
			_ = b.Close()
			return err
		}
	}
	if err := stageAuthors(b, authors); err != nil {
		_ = b.Close()
		return err
	}
	if err := b.Set([]byte("archive/authorIndexVersion"), []byte("1"), nil); err != nil {
		_ = b.Close()
		return err
	}
	if err := stageFences(b, fences); err != nil {
		_ = b.Close()
		return err
	}
	for key := range resets {
		if err := stageRepoMetadataReset(b, key); err != nil {
			_ = b.Close()
			return err
		}
	}
	if err := b.DeleteRange([]byte(deactivatedPrefix), prefixEnd([]byte(deactivatedPrefix)), nil); err != nil {
		_ = b.Close()
		return err
	}
	if err := stageVisibility(b, c.deactivated); err != nil {
		_ = b.Close()
		return err
	}
	if err := b.Set([]byte(visibilityVersionKey), []byte("1"), nil); err != nil {
		_ = b.Close()
		return err
	}
	if err := b.Set([]byte("archive/recoveredThrough"), seqBytes(s.writer.NextSeq()-1), nil); err != nil {
		_ = b.Close()
		return err
	}
	if err := c.state.store.Commit(b, pebble.Sync); err != nil {
		_ = b.Close()
		return err
	}
	if err := b.Close(); err != nil {
		return err
	}
	if err := c.loadFences(); err != nil {
		return err
	}
	intents, err := scanOwned(c.state.store, []byte("archive/purge/"))
	if err != nil {
		return err
	}
	pending := tombstone.NewSnapshot()
	for _, intent := range intents {
		parts := strings.Split(string(intent.Key), "/")
		if len(parts) != 4 {
			return errors.New("archive: corrupt purge intent")
		}
		identity, err := base64.RawURLEncoding.DecodeString(parts[3])
		if err != nil {
			return err
		}
		seq, err := readSeq(intent.Value)
		if err != nil || seq == 0 {
			return errors.New("archive: corrupt purge intent sequence")
		}
		switch parts[2] {
		case "space":
			pending.Spaces[string(identity)] = tombstone.DIDTombstone{Seq: seq, Reason: "space"}
		case "account":
			pending.DIDs[string(identity)] = tombstone.DIDTombstone{Seq: seq, Reason: "account"}
		default:
			return errors.New("archive: unknown purge intent scope")
		}
	}
	if pending.Empty() {
		if c.runtime != nil {
			return c.runtime.SetDeactivatedAccounts(ctx, c.deactivated)
		}
		return nil
	}
	if err := c.gate.BeginPurge(ctx); err != nil {
		return err
	}
	if err := s.finishPurge(ctx, pending); err != nil {
		return err
	}
	c.endPurgeIfReady()
	return nil
}

func (s *Sink) finishPurge(ctx context.Context, snap tombstone.Snapshot) error {
	c := s.coordinator
	if err := s.writer.DrainDurability(ctx); err != nil {
		return err
	}
	if err := c.runtime.PurgeScopes(ctx, s.writer, snap, c.deactivated); err != nil {
		return err
	}
	b := c.state.store.NewBatch()
	defer func() { _ = b.Close() }()
	for space := range snap.Spaces {
		index := []byte("archive/spaceAuthor/" + encodePart(space) + "/")
		authors, err := scanOwned(c.state.store, index)
		if err != nil {
			return err
		}
		for _, row := range authors {
			did := string(row.Key[len(index):])
			if err := b.Delete([]byte(authorIndexPrefix+did+"/"+encodePart(space)), nil); err != nil {
				return err
			}
			if err := b.Delete([]byte(sourceAuthorIndexPrefix+did+"/"+encodePart(space)), nil); err != nil {
				return err
			}
		}
		if err := b.DeleteRange(index, prefixEnd(index), nil); err != nil {
			return err
		}
		prefix := spacePrefix(space)
		if err := b.DeleteRange(prefix, prefixEnd(prefix), nil); err != nil {
			return err
		}
		if err := b.Delete([]byte("source/catalogue/"+encodePart(space)), nil); err != nil {
			return err
		}
		if err := b.Delete([]byte("source/knownSpace/"+encodePart(space)), nil); err != nil {
			return err
		}
		receipts := []byte("source/receipts/" + encodePart(space) + "/")
		if err := b.DeleteRange(receipts, prefixEnd(receipts), nil); err != nil {
			return err
		}
		if err := removeStaging(filepath.Join(c.dataDir, "staging", StagingSpaceID(space))); err != nil {
			return err
		}
		if err := b.Delete([]byte("archive/purge/space/"+encodePart(space)), nil); err != nil {
			return err
		}
	}
	if len(snap.DIDs) > 0 {
		// The retained-author index outlives repo withdrawal, so this also
		// finds historical data without scanning unrelated spaces.
		for did := range snap.DIDs {
			prefix := []byte(authorIndexPrefix + encodePart(did) + "/")
			rows, err := scanOwned(c.state.store, prefix)
			if err != nil {
				return err
			}
			sourcePrefix := []byte(sourceAuthorIndexPrefix + encodePart(did) + "/")
			sourceRows, err := scanOwned(c.state.store, sourcePrefix)
			if err != nil {
				return err
			}
			rows = append(rows, sourceRows...)
			if err := b.DeleteRange(sourcePrefix, prefixEnd(sourcePrefix), nil); err != nil {
				return err
			}
			for _, row := range rows {
				parts := strings.Split(string(row.Key), "/")
				if len(parts) != 4 {
					return errors.New("archive: invalid retained-author index")
				}
				if err := b.Delete([]byte("source/space/"+parts[3]+"/heads/"+encodePart(did)), nil); err != nil {
					return err
				}
				repo := []byte("source/space/" + parts[3] + "/repo/" + encodePart(did) + "/")
				if err := b.DeleteRange(repo, prefixEnd(repo), nil); err != nil {
					return err
				}
				if err := b.Delete([]byte("archive/spaceAuthor/"+parts[3]+"/"+encodePart(did)), nil); err != nil {
					return err
				}
			}
			if err := b.DeleteRange(prefix, prefixEnd(prefix), nil); err != nil {
				return err
			}
			if err := removeAuthorStaging(c.dataDir, did); err != nil {
				return err
			}
			if err := b.Delete([]byte("source/account/status/"+encodePart(did)), nil); err != nil {
				return err
			}
			if err := b.Delete([]byte("archive/purge/account/"+encodePart(did)), nil); err != nil {
				return err
			}
		}
		it, err := c.state.store.NewIter(&pebble.IterOptions{LowerBound: []byte("source/account/receipt/"), UpperBound: prefixEnd([]byte("source/account/receipt/"))})
		if err != nil {
			return err
		}
		for it.First(); it.Valid(); it.Next() {
			parts := strings.Split(string(it.Key()), "/")
			if len(parts) != 5 {
				_ = it.Close()
				return errors.New("archive: invalid account receipt key")
			}
			did, err := base64.RawURLEncoding.DecodeString(parts[4])
			if err != nil {
				_ = it.Close()
				return err
			}
			if _, deleted := snap.DIDs[string(did)]; deleted {
				if err := b.Delete(it.Key(), nil); err != nil {
					_ = it.Close()
					return err
				}
			}
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return err
		}
		if err := it.Close(); err != nil {
			return err
		}
		it, err = c.state.store.NewIter(&pebble.IterOptions{LowerBound: []byte("source/receipts/"), UpperBound: prefixEnd([]byte("source/receipts/"))})
		if err != nil {
			return err
		}
		for it.First(); it.Valid(); it.Next() {
			parts := strings.Split(string(it.Key()), "/")
			if len(parts) != 5 {
				_ = it.Close()
				return errors.New("archive: invalid scoped receipt pointer")
			}
			if parts[3] == "" {
				continue
			}
			did, err := base64.RawURLEncoding.DecodeString(parts[3])
			if err != nil {
				_ = it.Close()
				return err
			}
			if _, deleted := snap.DIDs[string(did)]; deleted {
				if err := b.Delete(it.Key(), nil); err != nil {
					_ = it.Close()
					return err
				}
			}
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return err
		}
		if err := it.Close(); err != nil {
			return err
		}
	}
	if err := stagePendingCompletion(b, snap); err != nil {
		return err
	}
	// Only the final synced commit and pending retirement serialize with
	// receipt admission; segment/staging rewrites and scans do not.
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.state.store.Commit(b, pebble.Sync); err != nil {
		return err
	}
	c.retirePending(snap)
	return nil
}

func removeStaging(path string) error {
	if err := os.RemoveAll(path); err != nil {
		return fmt.Errorf("archive: remove staged payload: %w", err)
	}
	// Sync the containing directory before retiring the intent. Missing parent
	// means there is no payload tree to recover after a power loss.
	parent, err := os.Open(filepath.Dir(path))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = parent.Close() }()
	return parent.Sync()
}

func scopedRepoReset(ev segment.Event) (bool, error) {
	if ev.Space == "" {
		return false, nil
	}
	if ev.Kind == segment.KindSync {
		return true, nil
	}
	if ev.Kind != segment.KindScope {
		return false, nil
	}
	scope, err := segment.UnmarshalScope(ev.Payload)
	return scope.Operation == "repoRemoved", err
}

func stageRepoMetadataReset(b *pebble.Batch, key tombstone.RepoKey) error {
	reset := newRepoReset(key)
	// Receipt admission runs during streamed resync/reset. Only applied state
	// belongs to this reset; retire the transaction's receipts explicitly so
	// newer authenticated hints cannot disappear before their refresh runs.
	for _, applied := range []string{reset.head, reset.lthash} {
		if err := b.Delete([]byte(applied), nil); err != nil {
			return err
		}
	}
	index := []byte(reset.index)
	if err := b.DeleteRange(index, prefixEnd(index), nil); err != nil {
		return err
	}
	return b.Delete([]byte(reset.heads), nil)
}
