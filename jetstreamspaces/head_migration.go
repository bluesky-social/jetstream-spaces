package jetstreamspaces

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/spaces/lthash"
)

const (
	headMigrationVersionKey  = "source/migration/repoHeads/version"
	headMigrationProgressKey = "source/migration/repoHeads/progress"
	headMigrationBatchSize   = 1024
)

// This is a one-time encoding upgrade, never a dual-format live reader. Each
// synced batch promotes its binary heads and resume cursor atomically. The final
// version and cursor deletion share a batch, so a crash cannot mark partial work
// complete. Applied record revisions, receipts, lanes and deletion fences do not
// change, and no archive event or purge is produced by the migration.
func (m *Manager) migrateRepoHeads(ctx context.Context) error {
	version, complete, err := m.state.Get([]byte(headMigrationVersionKey))
	if err != nil {
		return localFailureOf(err)
	}
	progress, hasProgress, err := m.state.Get([]byte(headMigrationProgressKey))
	if err != nil {
		return localFailureOf(err)
	}
	if complete {
		if string(version) != "1" || hasProgress {
			return localFailureOf(errors.New("invalid repo head migration version/checkpoint"))
		}
		return nil
	}
	progressSpace := ""
	if hasProgress {
		ref, did, err := parseHeadMigrationCursor(progress)
		if err != nil {
			return localFailureOf(err)
		}
		progressSpace = spacePrefix(ref)
		deleted, err := m.headMigrationDeleted(ref, did)
		if err != nil {
			return err
		}
		if !deleted {
			index, exists, err := m.state.Get(progress)
			if err != nil {
				return localFailureOf(err)
			}
			if !exists || string(index) != did.String() {
				return localFailureOf(errors.New("repo head migration checkpoint has no committed author index"))
			}
			raw, exists, err := m.state.Get([]byte(repoPrefix(ref, did) + "head"))
			if err != nil {
				return localFailureOf(err)
			}
			head, legacy, decodeErr := decodeMigratingHead(raw)
			if !exists || decodeErr != nil || legacy || head.Author != did {
				return localFailureOf(errors.New("repo head migration checkpoint does not name a committed binary head"))
			}
		}
	}
	selected, err := m.state.Scan([]byte("source/catalogue/"))
	if err != nil {
		return localFailureOf(err)
	}
	batch := make([]archive.Mutation, 0, headMigrationBatchSize+1)
	processed := 0
	var last []byte
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if processed == 0 {
			return nil
		}
		batch = append(batch, archive.Mutation{Key: []byte(headMigrationProgressKey), Value: last})
		if err := m.state.MigrateRepoHeads(batch); err != nil {
			return localFailureOf(err)
		}
		batch = batch[:0]
		processed = 0
		return nil
	}
	for _, selection := range selected {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref, err := syntax.ParseSpaceRef(string(selection.Value))
		if err != nil || string(selection.Key) != "source/catalogue/"+encoded(ref.String()) {
			return localFailureOf(errors.New("invalid space index during repo head migration"))
		}
		if _, err := syntax.ParseDID(ref.SpaceAuthority().String()); err != nil {
			return localFailureOf(errors.New("invalid authority in repo head migration"))
		}
		if hasProgress && spacePrefix(ref) < progressSpace {
			continue
		}
		heads, err := m.state.Scan([]byte(spacePrefix(ref) + "heads/"))
		if err != nil {
			return localFailureOf(err)
		}
		for _, index := range heads {
			if err := ctx.Err(); err != nil {
				return err
			}
			if hasProgress && bytes.Compare(index.Key, progress) <= 0 {
				continue
			}
			did, err := syntax.ParseDID(string(index.Value))
			if err != nil || string(index.Key) != headIndexKey(ref, did) {
				return localFailureOf(errors.New("invalid author index during repo head migration"))
			}
			deleted, err := m.headMigrationDeleted(ref, did)
			if err != nil {
				return err
			}
			if !deleted {
				key := []byte(repoPrefix(ref, did) + "head")
				raw, exists, err := m.state.Get(key)
				if err != nil {
					return localFailureOf(err)
				}
				if !exists {
					return localFailureOf(errors.New("author index has no repo head during migration"))
				}
				head, legacy, err := decodeMigratingHead(raw)
				if err != nil || head.Author != did {
					return localFailureOf(errors.New("invalid durable repo head during binary migration"))
				}
				if legacy {
					batch = append(batch, archive.Mutation{Key: key, Value: marshalRepoHead(head)})
				}
			}
			last = index.Key
			processed++
			if processed == headMigrationBatchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return localFailureOf(m.state.MigrateRepoHeads([]archive.Mutation{
		{Key: []byte(headMigrationVersionKey), Value: []byte("1")},
		{Key: []byte(headMigrationProgressKey), Delete: true},
	}))
}

func decodeMigratingHead(raw []byte) (repoHead, bool, error) {
	var head repoHead
	legacy := len(raw) > 0 && raw[0] != '\x01'
	var err error
	if legacy {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		err = decoder.Decode(&head)
		if err == nil {
			if decoder.Decode(new(any)) != io.EOF {
				err = errors.New("multiple legacy head values")
			}
		}
		if err != nil {
			return head, legacy, err
		}
		if _, err := syntax.ParseDID(head.Author.String()); err != nil {
			return head, legacy, err
		}
		if _, err := syntax.ParseTID(head.Rev); err != nil {
			return head, legacy, err
		}
	} else {
		head, err = unmarshalRepoHead(raw)
		if err != nil {
			return head, legacy, err
		}
	}
	digest := lthash.Load(head.Lanes)
	if head.Epoch == 0 || digest.Sum256() != head.Hash {
		return head, legacy, errors.New("invalid migrated repo head lanes/epoch")
	}
	return head, legacy, nil
}

func parseHeadMigrationCursor(raw []byte) (syntax.SpaceRef, syntax.DID, error) {
	rest, ok := strings.CutPrefix(string(raw), "source/space/")
	if !ok {
		return "", "", errors.New("invalid repo head migration cursor")
	}
	spacePart, authorPart, ok := strings.Cut(rest, "/heads/")
	if !ok || strings.Contains(spacePart, "/") || strings.Contains(authorPart, "/") {
		return "", "", errors.New("invalid repo head migration cursor")
	}
	space, err := base64.RawURLEncoding.DecodeString(spacePart)
	if err != nil {
		return "", "", errors.New("invalid repo head migration space cursor")
	}
	ref, err := syntax.ParseSpaceRef(string(space))
	if err != nil {
		return "", "", errors.New("invalid repo head migration space cursor")
	}
	if _, err := syntax.ParseDID(ref.SpaceAuthority().String()); err != nil {
		return "", "", errors.New("invalid repo head migration authority cursor")
	}
	author, err := base64.RawURLEncoding.DecodeString(authorPart)
	if err != nil {
		return "", "", errors.New("invalid repo head migration author cursor")
	}
	did, err := syntax.ParseDID(string(author))
	if err != nil || string(raw) != headIndexKey(ref, did) {
		return "", "", errors.New("invalid repo head migration author cursor")
	}
	return ref, did, nil
}

func (m *Manager) headMigrationDeleted(ref syntax.SpaceRef, did syntax.DID) (bool, error) {
	for _, key := range []string{"source/deletedSpace/" + encoded(ref.String()), "source/deletedAccount/" + encoded(did.String())} {
		value, exists, err := m.state.Get([]byte(key))
		if err != nil {
			return false, localFailureOf(err)
		}
		if exists {
			if !bytes.Equal(value, []byte("1")) {
				return false, localFailureOf(errors.New("invalid accepted deletion flag during head migration"))
			}
			return true, nil
		}
	}
	return false, nil
}
