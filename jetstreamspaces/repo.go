package jetstreamspaces

import (
	"cmp"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/jetstream/archive"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/bluesky-social/jetstream-spaces/spaces"
	"github.com/bluesky-social/jetstream-spaces/spaces/lthash"
	"github.com/ipfs/go-cid"
)

type repoHead struct {
	Author syntax.DID
	Rev    string
	Hash   [32]byte
	Lanes  [2048]byte
	Epoch  uint64
}

type stagedRepo struct {
	file           *os.File
	directory      string
	head           repoHead
	mutations      []archive.Mutation
	reset          bool
	metrics        *Metrics
	accountManager *Manager
	accountAuthor  syntax.DID
}

func (stage *stagedRepo) close() {
	// Staged payload is disposable; cleanup must still release its account lease.
	_ = stage.file.Close()
	_ = os.RemoveAll(stage.directory)
	if stage.accountManager != nil {
		stage.accountManager.releaseAccountStage(stage.accountAuthor)
		stage.accountManager = nil
	}
}
func (w *worker) newStage(did syntax.DID) (*stagedRepo, error) {
	w.manager.admission.Lock()
	defer w.manager.admission.Unlock()
	if !w.manager.allowed(w.ref, did, w) {
		return nil, sourceFailure(archive.ErrDeletedScope)
	}
	parent, err := archive.StagingAuthorDirectory(w.manager.opts.DataDir, w.ref.String(), did.String())
	if err != nil {
		return nil, localFailureOf(err)
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return nil, localFailureOf(err)
	}
	directory, err := os.MkdirTemp(parent, "transaction-")
	if err != nil {
		return nil, localFailureOf(err)
	}
	file, err := os.OpenFile(filepath.Join(directory, "events"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		_ = os.RemoveAll(directory) // Preserve the file creation failure.
		return nil, localFailureOf(err)
	}
	w.manager.retainAccountStageLocked(did)
	return &stagedRepo{file: file, directory: directory, metrics: w.manager.metrics, accountManager: w.manager, accountAuthor: did}, nil
}

func (w *worker) head(did syntax.DID) (*repoHead, error) { return w.manager.loadHead(w.ref, did) }

func (m *Manager) loadHead(ref syntax.SpaceRef, did syntax.DID) (*repoHead, error) {
	value, exists, err := m.state.Get([]byte(repoPrefix(ref, did) + "head"))
	if err != nil || !exists {
		return nil, localFailureOf(err)
	}
	head, err := unmarshalRepoHead(value)
	if err != nil {
		return nil, localFailureOf(err)
	}
	return &head, nil
}

func indexElement(path string, c cid.Cid) []byte {
	text := c.String()
	element := make([]byte, 0, len(path)+1+len(text))
	element = append(element, path...)
	element = append(element, '/')
	return append(element, text...)
}

func (w *worker) refresh(parent context.Context, sink *archive.Sink, did syntax.DID, consume []archive.Mutation) (retErr error) {
	start := time.Now()
	kind := "oplog"
	attempted := false
	defer func() {
		if !attempted {
			return
		}
		w.manager.metrics.observeRepoRefresh(kind, start, retErr)
		switch {
		case retErr == nil:
			w.manager.log.Debug("repo refresh complete", "space", w.ref.String(), "did", did.String(), "kind", kind, "duration", time.Since(start))
		case retryableSourceFailure(retErr):
			w.manager.log.Debug("repo refresh retry", "space", w.ref.String(), "did", did.String(), "kind", kind, "err", retErr)
		default:
			w.manager.log.Error("repo refresh failed", "space", w.ref.String(), "did", did.String(), "kind", kind, "err", retErr)
		}
	}()
	unlock := w.manager.lockRepo(w.ref, did)
	defer unlock()
	if !w.manager.allowed(w.ref, did, w) {
		return nil
	}
	withdrawnKey := []byte(repoPrefix(w.ref, did) + "withdrawn")
	clearWithdrawal := false
	if revision, withdrawn, err := w.manager.state.Get(withdrawnKey); err != nil {
		return err
	} else if withdrawn {
		if _, err := syntax.ParseTID(string(revision)); err != nil {
			return localFailureOf(errors.New("invalid authority withdrawal revision"))
		}
		inventory, err := w.inventory(parent)
		if err != nil {
			return err
		}
		if info, present := inventory[did]; !present || info.Removed {
			if len(consume) == 0 {
				return nil
			}
			_, err := sink.Apply(parent, noEvents, consume)
			return err
		}
		// The fence is retired together with the verified replacement head,
		// never before a download that might still fail.
		clearWithdrawal = true
	}
	attempted = true
	previous, err := w.head(did)
	if err != nil {
		return err
	}
	// A callback token only requests a check. Confirm discovery at the authority
	// before accepting a new writer's repository.
	if previous == nil && len(consume) > 0 {
		inventory, err := w.inventory(parent)
		if err != nil {
			return err
		}
		if info, present := inventory[did]; !present || info.Removed {
			_, err := sink.Apply(parent, noEvents, consume)
			return err
		}
	}
	var stage *stagedRepo
	if previous != nil {
		stage, err = w.stageOps(parent, did, *previous)
		if err != nil {
			if authorizationStop(err) || !retryableSourceFailure(err) {
				return err
			}
			if refreshErr := w.manager.refreshDID(parent, did); refreshErr != nil {
				return errors.Join(err, refreshErr)
			}
			w.manager.log.Debug("repairing repo oplog", "space", w.ref.String(), "did", did.String(), "err", err)
		}
	}
	if stage == nil {
		reason := "first"
		if previous != nil {
			reason = "oplogFallback"
			w.manager.log.Debug("repo oplog fallback to snapshot", "space", w.ref.String(), "did", did.String(), "err", err)
		}
		kind = "snapshot"
		w.manager.metrics.repoSnapshot(reason)
		stage, err = w.stageSnapshot(parent, did, previous)
	}
	if apiErrorName(err) == "RepoNotFound" {
		// Empty and absent space repos are equivalent. Confirm at the current
		// DID endpoint before clearing any previously materialized records.
		if refreshErr := w.manager.refreshDID(parent, did); refreshErr != nil {
			return errors.Join(err, refreshErr)
		}
		stage, err = w.stageSnapshot(parent, did, previous)
		if apiErrorName(err) == "RepoNotFound" {
			if previous == nil {
				_, err := sink.Apply(parent, noEvents, consume)
				return err
			}
			return w.manager.removeRepoLocked(parent, sink, w.ref, did, "repoEmpty", previous.Rev, consume)
		}
	}
	if err != nil {
		if retryableSourceFailure(err) {
			err = errors.Join(err, w.manager.refreshDID(parent, did))
		}
		return err
	}
	defer stage.close()
	// Staging is process-local scratch: Start removes it, and a crash replays the
	// refresh from durable receipts or the missing head. It needs no fsync.
	if _, err := stage.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// Serialize source-generation checks and publication, not receipt admission.
	// Runtime admission can suppress this stream before its durable promotion.
	w.manager.apply.Lock()
	defer w.manager.apply.Unlock()
	if !w.manager.allowed(w.ref, did, w) {
		return nil
	}
	current, err := w.head(did)
	if err != nil {
		return err
	}
	if current != nil && (stage.head.Rev < current.Rev || (previous != nil && current.Epoch != previous.Epoch)) {
		return nil
	}
	if current != nil && stage.head.Rev == current.Rev && stage.head.Hash != current.Hash {
		return sourceFailure(errors.New("author supplied conflicting digest at same revision"))
	}
	mutations := append(stage.mutations, consume...)
	if clearWithdrawal {
		mutations = append(mutations, archive.Mutation{Key: withdrawnKey, Delete: true})
	}
	headKey := repoPrefix(w.ref, did) + "head"
	for _, mutation := range stage.mutations {
		if string(mutation.Key) == headKey && !mutation.Delete {
			w.manager.headWrites.Add(1)
		}
	}
	_, err = sink.Apply(parent, stage.rows(w.ref, did), mutations)
	if errors.Is(err, archive.ErrDeletedScope) {
		return nil
	}
	return err
}

func (stage *stagedRepo) countEvent(kind segment.Kind) {
	if stage.metrics != nil {
		stage.metrics.RepoPublishedEventsTotal.WithLabelValues(segmentKindLabel(kind)).Inc()
	}
}

func (stage *stagedRepo) rows(ref syntax.SpaceRef, did syntax.DID) iter.Seq2[segment.Event, error] {
	return func(yield func(segment.Event, error) bool) {
		witnessed := time.Now().UnixMicro()
		if stage.reset {
			payload, err := atdata.MarshalCBOR(map[string]any{"did": did.String(), "rev": stage.head.Rev, "seq": int64(0), "time": time.Now().UTC().Format(time.RFC3339Nano)})
			if err != nil {
				yield(segment.Event{}, err)
				return
			}
			if !yield(segment.Event{Kind: segment.KindSync, Space: ref.String(), DID: did.String(), Rev: stage.head.Rev, WitnessedAt: witnessed, Payload: payload}, nil) {
				return
			}
			stage.countEvent(segment.KindSync)
		}
		decoder := gob.NewDecoder(stage.file)
		for {
			var row segment.Event
			err := decoder.Decode(&row)
			if err == io.EOF {
				return
			}
			if err != nil {
				yield(segment.Event{}, err)
				return
			}
			row.WitnessedAt = witnessed
			if stage.reset {
				row.Rev = stage.head.Rev
			}
			if !yield(row, nil) {
				return
			}
			stage.countEvent(row.Kind)
		}
	}
}
func (w *worker) stageSnapshot(parent context.Context, did syntax.DID, previous *repoHead) (result *stagedRepo, retErr error) {
	stage, err := w.newStage(did)
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			stage.close()
			retErr = sourceFailure(retErr)
		}
	}()
	if err := w.prepareOperation(parent); err != nil {
		return nil, err
	}
	encoder := gob.NewEncoder(stage.file)
	verified, err := readCredential(w, parent, did, func(space *spaces.Space, ctx context.Context) (*spaces.RepoVerification, error) {
		download, err := space.Repo(did).GetRepo(ctx)
		if err != nil {
			return nil, err
		}
		verified, verifyErr := spaces.VerifyRepo(ctx, download, spaces.RepoVerificationOptions{Space: w.ref, Author: did, Authentication: download.Authentication}, func(block spaces.RecordBlock) error {
			row := segment.Event{Kind: segment.KindCreateResync, Space: w.ref.String(), DID: did.String(), Collection: block.Collection.String(), Rkey: block.Rkey.String(), Payload: block.CBOR}
			if err := segment.ValidateEventVersion(row, segment.FormatVersion2); err != nil {
				return err
			}
			return localFailureOf(encoder.Encode(row))
		})
		return verified, errors.Join(verifyErr, download.Close(), ctx.Err())
	})
	if err != nil {
		return nil, fmt.Errorf("verifying full repo: %w", err)
	}
	w.manager.metrics.repoSnapshotRecords(len(verified.Index))
	if previous != nil && verified.Commit.Revision.String() < previous.Rev {
		return nil, errors.New("snapshot regressed verified author revision")
	}
	hash := lthash.New()
	if previous != nil {
		oldRows, err := w.manager.state.Scan([]byte(repoPrefix(w.ref, did) + "index/"))
		if err != nil {
			return nil, localFailureOf(err)
		}
		for _, row := range oldRows {
			stage.mutations = append(stage.mutations, archive.Mutation{Key: row.Key, Delete: true})
		}
	}
	for _, entry := range verified.Index {
		path := entry.Collection.String() + "/" + entry.Rkey.String()
		hash.Add(indexElement(path, entry.CID))
		stage.mutations = append(stage.mutations, archive.Mutation{Key: []byte(repoPrefix(w.ref, did) + "index/" + path), Value: entry.CID.Bytes()})
	}
	if hash.Sum256() != verified.Commit.Data {
		return nil, localFailureOf(errors.New("staged snapshot hash differs from authenticated index"))
	}
	epoch := uint64(1)
	if previous != nil {
		epoch = previous.Epoch + 1
	}
	stage.head = repoHead{did, verified.Commit.Revision.String(), verified.Commit.Data, hash.Export(), epoch}
	stage.mutations = append(stage.mutations, archive.Mutation{Key: []byte(repoPrefix(w.ref, did) + "head"), Value: marshalRepoHead(stage.head)})
	stage.mutations = append(stage.mutations, archive.Mutation{Key: []byte(headIndexKey(w.ref, did)), Value: []byte(did.String())})
	stage.reset = true
	return stage, nil
}

// stageOps verifies a tentative complete index against a MAC-authenticated head.
// Missing superseded values are not history: only the final changed value and its last
// genuine preceding deletion are published, at their actual operation revisions.
// The deletion fences older materializations without rewriting recreate as update.
// A gap always repairs with a full snapshot.
func (w *worker) stageOps(parent context.Context, did syntax.DID, previous repoHead) (result *stagedRepo, retErr error) {
	stage, err := w.newStage(did)
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			stage.close()
			retErr = sourceFailure(retErr)
		}
	}()
	index := make(map[string]cid.Cid)
	loaded := make(map[string]bool)
	prefix := repoPrefix(w.ref, did) + "index/"
	hash := lthash.Load(previous.Lanes)
	if hash.Sum256() != previous.Hash {
		return nil, localFailureOf(errors.New("durable repo lanes/hash mismatch"))
	}
	type pathChange struct {
		final    spaces.Operation
		deletion spaces.Operation
	}
	changed := make(map[string]pathChange)
	type stagedSpan struct {
		offset int64
		size   int
	}
	spans := make(map[cid.Cid]stagedSpan)
	var valuesFile *os.File
	var valuesOffset int64
	defer func() {
		if valuesFile != nil {
			_ = valuesFile.Close()
		}
	}()
	seen := make(map[string]bool)
	since, err := syntax.ParseTID(previous.Rev)
	if err != nil {
		return nil, localFailureOf(err)
	}
	var cursor *string
	lastRev := previous.Rev
	var terminal *spaces.Commit
	for {
		if err := w.prepareOperation(parent); err != nil {
			return nil, err
		}
		page, err := readCredential(w, parent, did, func(space *spaces.Space, ctx context.Context) (*spaces.OpsPage, error) {
			return space.Repo(did).ListOps(ctx, spaces.ListOpsOptions{Since: &since, Cursor: cursor})
		})
		if err != nil {
			return nil, err
		}
		w.manager.metrics.repoOplogPage(len(page.Ops))
		for _, op := range page.Ops {
			rev := op.Revision.String()
			if rev <= previous.Rev || rev < lastRev {
				return nil, errors.New("oplog revision order or since gap")
			}
			lastRev = rev
			path := op.Collection.String() + "/" + op.Rkey.String()
			if !loaded[path] {
				raw, exists, err := w.manager.state.Get([]byte(prefix + path))
				if err != nil {
					return nil, localFailureOf(err)
				}
				if exists {
					c, err := cid.Cast(raw)
					if err != nil {
						return nil, localFailureOf(err)
					}
					index[path] = c
				}
				loaded[path] = true
			}
			current, exists := index[path]
			if op.Prev == nil {
				if exists {
					return nil, errors.New("oplog create does not match current index")
				}
			} else if !exists || !current.Equals(*op.Prev) {
				return nil, errors.New("oplog previous CID does not match verified index")
			}
			if exists {
				hash.Remove(indexElement(path, current))
			}
			if op.CID == nil {
				delete(index, path)
			} else {
				hash.Add(indexElement(path, *op.CID))
				index[path] = *op.CID
				if len(op.Value) > 0 {
					value, err := verifiedJSON(op.Value, *op.CID)
					if err != nil {
						return nil, err
					}
					if _, exists := spans[*op.CID]; !exists {
						if valuesFile == nil {
							valuesFile, err = os.OpenFile(filepath.Join(stage.directory, "values"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
							if err != nil {
								return nil, localFailureOf(err)
							}
						}
						if _, err := valuesFile.Write(value); err != nil {
							return nil, localFailureOf(err)
						}
						spans[*op.CID] = stagedSpan{offset: valuesOffset, size: len(value)}
						valuesOffset += int64(len(value))
					}
				}
			}
			op.Value = nil
			change := changed[path]
			change.final = op
			if op.CID == nil {
				change.deletion = op
			}
			changed[path] = change
		}
		if page.Cursor == nil {
			terminal = page.Head
			break
		}
		if seen[*page.Cursor] {
			return nil, errors.New("oplog repeated opaque pagination cursor")
		}
		seen[*page.Cursor] = true
		cursor = page.Cursor
	}
	if terminal == nil {
		return nil, errors.New("oplog terminal authenticated commit missing")
	}
	if terminal.Revision.String() < lastRev || terminal.Revision.String() < previous.Rev || terminal.Data != hash.Sum256() {
		return nil, errors.New("oplog terminal head/index digest mismatch")
	}
	operationCount := len(changed)
	for _, change := range changed {
		if change.final.CID != nil && change.deletion.Revision != "" {
			operationCount++
		}
	}
	type stagedOperation struct {
		path string
		op   spaces.Operation
	}
	operations := make([]stagedOperation, 0, operationCount)
	for path, change := range changed {
		if change.final.CID != nil && change.deletion.Revision != "" {
			operations = append(operations, stagedOperation{path, change.deletion})
		}
		operations = append(operations, stagedOperation{path, change.final})
		// Source state promotes only the final index; retained deletion rows
		// supply authenticated archive fences, not intermediate applied heads.
		mutation := archive.Mutation{Key: []byte(prefix + path), Delete: change.final.CID == nil}
		if change.final.CID != nil {
			mutation.Value = change.final.CID.Bytes()
		}
		stage.mutations = append(stage.mutations, mutation)
	}
	slices.SortFunc(operations, func(a, b stagedOperation) int {
		if c := cmp.Compare(a.op.Revision, b.op.Revision); c != 0 {
			return c
		}
		if c := cmp.Compare(a.path, b.path); c != 0 {
			return c
		}
		if a.op.CID == nil && b.op.CID != nil {
			return -1
		}
		if a.op.CID != nil && b.op.CID == nil {
			return 1
		}
		return 0
	})
	encoder := gob.NewEncoder(stage.file)
	for _, operation := range operations {
		op := operation.op
		row := segment.Event{Space: w.ref.String(), DID: did.String(), Collection: op.Collection.String(), Rkey: op.Rkey.String(), Rev: op.Revision.String(), Kind: segment.KindDelete}
		if op.CID != nil {
			var value []byte
			if span, ok := spans[*op.CID]; ok {
				value = make([]byte, span.size)
				if _, err := valuesFile.ReadAt(value, span.offset); err != nil {
					return nil, localFailureOf(err)
				}
				if err := spaces.VerifyRecord(value, *op.CID); err != nil {
					return nil, localFailureOf(err)
				}
			} else {
				if err := w.prepareOperation(parent); err != nil {
					return nil, err
				}
				record, err := readCredential(w, parent, did, func(space *spaces.Space, ctx context.Context) (*spaces.Record, error) {
					return space.Repo(did).GetRecord(ctx, op.Collection, op.Rkey)
				})
				if err != nil {
					return nil, err
				}
				expectedURI := spaces.NewSpaceURI(w.ref, did, op.Collection, op.Rkey)
				if record.URI != expectedURI || !record.CID.Equals(*op.CID) {
					return nil, errors.New("getRecord returned newer or different final value")
				}
				value, err = verifiedJSON(record.Value, *op.CID)
				if err != nil {
					return nil, err
				}
			}
			row.Payload = value
			row.Kind = segment.KindUpdate
			if op.Prev == nil {
				row.Kind = segment.KindCreate
			}
		}
		if err := segment.ValidateEventVersion(row, segment.FormatVersion2); err != nil {
			return nil, err
		}
		if err := encoder.Encode(row); err != nil {
			return nil, localFailureOf(err)
		}
	}
	stage.head = repoHead{did, terminal.Revision.String(), terminal.Data, hash.Export(), previous.Epoch + 1}
	if stage.head.Rev != previous.Rev || stage.head.Hash != previous.Hash {
		stage.mutations = append(stage.mutations, archive.Mutation{Key: []byte(repoPrefix(w.ref, did) + "head"), Value: marshalRepoHead(stage.head)})
	}
	stage.mutations = append(stage.mutations, archive.Mutation{Key: []byte(headIndexKey(w.ref, did)), Value: []byte(did.String())})
	return stage, nil
}

func verifiedJSON(raw []byte, c cid.Cid) ([]byte, error) {
	obj, err := atdata.UnmarshalJSON(raw)
	if err != nil {
		return nil, err
	}
	data, err := atdata.MarshalCBOR(obj)
	if err != nil {
		return nil, err
	}
	if err := spaces.VerifyRecord(data, c); err != nil {
		return nil, err
	}
	return data, nil
}
