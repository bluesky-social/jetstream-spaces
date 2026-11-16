package archive

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/cockroachdb/pebble/v2"
)

// MigrateRepoHeads atomically replaces existing head encodings and checkpoints
// the startup migration without claiming new event coverage. The caller must
// preserve every head's logical contents; ordinary head updates use Sink.Apply.
// Accepted or applied deletion fences suppress rewrites, never their progress.
func (s *State) MigrateRepoHeads(mutations []Mutation) error {
	if s.store == nil || s.coordinator == nil {
		return errors.New("archive: source state has not started")
	}
	c := s.coordinator
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	// Admitted heads commit first, so a rewrite never precedes them durably.
	if err := c.drainLocked(context.Background()); err != nil {
		return err
	}
	c.admissionMu.Lock()
	defer c.admissionMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	b := s.store.NewBatch()
	defer func() { _ = b.Close() }()
	for _, mutation := range mutations {
		key := string(mutation.Key)
		switch key {
		case "source/migration/repoHeads/progress":
			if mutation.Delete {
				if err := b.Delete(mutation.Key, nil); err != nil {
					return err
				}
				continue
			}
		case "source/migration/repoHeads/version":
			if mutation.Delete {
				return errors.New("archive: repo head migration version cannot be deleted")
			}
		default:
			parts := strings.Split(key, "/")
			if len(parts) != 6 || parts[0] != "source" || parts[1] != "space" || parts[3] != "repo" || parts[5] != "head" || mutation.Delete {
				return errors.New("archive: repo head migration accepts only existing head encodings and exact migration checkpoints")
			}
			for _, part := range []string{parts[2], parts[4]} {
				decoded, err := base64.RawURLEncoding.DecodeString(part)
				if err != nil || len(decoded) == 0 || encodePart(string(decoded)) != part {
					return errors.New("archive: invalid repo head migration identity")
				}
			}
			if c.blockedKey(mutation.Key) {
				continue
			}
			if _, exists, err := getOwned(s.store, mutation.Key); err != nil {
				return err
			} else if !exists {
				return errors.New("archive: repo head migration cannot create an applied head")
			}
		}
		if err := b.Set(mutation.Key, mutation.Value, nil); err != nil {
			return err
		}
	}
	return s.store.Commit(b, pebble.Sync)
}
