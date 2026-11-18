package jetstreamd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
)

type servingProjection struct {
	ref    manifest.SegmentFileRef
	header segment.Header
}

// visibilitySource overlays only affected segments. Canonical planning remains
// a conservative superset: Rewrite preserves block indices and seq envelopes,
// so replacing its checksums is sufficient even for a block-mode plan.
// With no deactivated authors it delegates directly, retaining no second index.
// All changes to author visibility happen behind the drained ServingGate.
type visibilitySource struct {
	canonical *manifest.Manifest
	dir       string
	active    atomic.Bool
	mu        sync.RWMutex
	hidden    map[string]bool
	views     map[uint64]servingProjection
}

func newVisibilitySource(m *manifest.Manifest, dataDir string) (*visibilitySource, error) {
	s := &visibilitySource{canonical: m, dir: filepath.Join(dataDir, "serving-views")}
	// Projections are disposable, never a restart authority. This also removes
	// abandoned generations and rewrite/copy temps before deletion recovery.
	if err := s.clearLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *visibilitySource) allows(ev *segment.Event) bool {
	if !s.active.Load() || ev.Space == "" {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return !s.hidden[ev.DID]
}

func (s *visibilitySource) SegmentByIdx(idx uint64) (manifest.SegmentFileRef, bool) {
	if !s.active.Load() {
		return s.canonical.SegmentByIdx(idx)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if view, ok := s.views[idx]; ok {
		return view.ref, true
	}
	return s.canonical.SegmentByIdx(idx)
}

func (s *visibilitySource) ListFrom(start uint64, limit int) ([]manifest.SegmentListEntry, uint64, bool) {
	if !s.active.Load() {
		return s.canonical.ListFrom(start, limit)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows, next, more := s.canonical.ListFrom(start, limit)
	for i := range rows {
		if view, ok := s.views[rows[i].Idx]; ok {
			rows[i].Checksum = view.ref.Checksum
			rows[i].SizeBytes = view.ref.SizeBytes
			rows[i].EventCount = view.header.EventCount
		}
	}
	return rows, next, more
}

func (s *visibilitySource) PlanSnapshot(req manifest.PlanSnapshotRequest) (manifest.PlanSnapshotResult, error) {
	if !s.active.Load() {
		return s.canonical.PlanSnapshot(req)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	plan, err := s.canonical.PlanSnapshot(req)
	if err != nil {
		return plan, err
	}
	for i := range plan.Segments {
		if view, ok := s.views[plan.Segments[i].Idx]; ok {
			plan.Segments[i].Checksum = view.ref.Checksum
		}
	}
	return plan, nil
}

// publish prepares the new serving generation before its canonical metadata
// becomes visible. The same lock keeps list, plan and direct downloads coherent.
func (s *visibilitySource) publish(idx uint64, path string, compacted bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.hidden) > 0 {
		if err := s.projectLocked(idx, path); err != nil {
			return err
		}
	}
	if compacted {
		return s.canonical.OnSegmentCompacted(idx, path)
	}
	return s.canonical.OnSegmentSealed(idx, path)
}

func (s *visibilitySource) reset(ctx context.Context, hidden map[string]bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resetLocked(ctx, hidden)
}

func (s *visibilitySource) resetLocked(ctx context.Context, hidden map[string]bool) error {
	if err := s.clearLocked(); err != nil {
		return err
	}
	s.active.Store(len(hidden) > 0)
	if len(hidden) == 0 {
		s.hidden = nil
		return nil
	}
	s.hidden = maps.Clone(hidden)
	if err := s.canonical.Wait(ctx); err != nil {
		return err
	}
	for start := uint64(0); ; {
		rows, next, more := s.canonical.ListFrom(start, 256)
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			ref, ok := s.canonical.SegmentByIdx(row.Idx)
			if !ok {
				return fmt.Errorf("visibility: canonical segment %d disappeared", row.Idx)
			}
			if err := s.projectLocked(row.Idx, ref.Path); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		start = next
	}
}

func (s *visibilitySource) clearLocked() error {
	if err := os.RemoveAll(s.dir); err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(s.dir))
	if err != nil {
		return err
	}
	err = errors.Join(parent.Sync(), parent.Close())
	if err == nil {
		s.views = nil
	}
	return err
}

func (s *visibilitySource) projectLocked(idx uint64, path string) (err error) {
	reader, err := segment.Open(segment.ReaderConfig{Path: path})
	if err != nil {
		return err
	}
	candidate := reader.SegmentBloom() == nil
	if bloom := reader.SegmentBloom(); bloom != nil {
		for did := range s.hidden {
			if bloom.TestString(did) {
				candidate = true
				break
			}
		}
	}
	if err := reader.Close(); err != nil {
		return err
	}
	dest := filepath.Join(s.dir, ingest.SegmentFilename(idx))
	if !candidate {
		delete(s.views, idx)
		if err := os.Remove(dest); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, ".projection-*.jss")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() {
		for _, name := range []string{tmpPath, tmpPath + ".tmp"} {
			if cleanup := os.Remove(name); cleanup != nil && !os.IsNotExist(cleanup) {
				err = errors.Join(err, cleanup)
			}
		}
	}()
	src, err := os.Open(path)
	if err != nil {
		return errors.Join(err, tmp.Close())
	}
	_, copyErr := io.Copy(tmp, src)
	if err := errors.Join(copyErr, src.Close(), tmp.Close()); err != nil {
		return err
	}
	result, err := segment.Rewrite(tmpPath, func(ev *segment.Event) segment.RowDecision {
		if ev.Space != "" && s.hidden[ev.DID] {
			return segment.RowDrop
		}
		return segment.RowKeep
	}, segment.RewriteOptions{})
	if err != nil {
		return err
	}
	if !result.Rewritten {
		delete(s.views, idx)
		if err := os.Remove(dest); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	if err := os.Rename(tmpPath, dest); err != nil {
		return err
	}
	info, err := os.Stat(dest)
	if err != nil {
		return err
	}
	directory, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	if err := errors.Join(directory.Sync(), directory.Close()); err != nil {
		return err
	}
	if s.views == nil {
		s.views = make(map[uint64]servingProjection)
	}
	s.views[idx] = servingProjection{ref: manifest.SegmentFileRef{Path: dest, Checksum: result.Header.Checksum, SizeBytes: info.Size(), ModTime: info.ModTime()}, header: result.Header}
	return nil
}

// SetDeactivatedAccounts rebuilds disposable views while the caller owns the
// drained serving gate. Neither canonical records nor deletion fences change.
func (r *Runtime) SetDeactivatedAccounts(ctx context.Context, hidden map[string]bool) error {
	if r.visibility == nil {
		return errors.New("visibility: runtime has no authenticated source")
	}
	return r.visibility.reset(ctx, hidden)
}
