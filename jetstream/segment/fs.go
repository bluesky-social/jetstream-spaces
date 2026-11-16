package segment

import (
	"fmt"
	"io"
	"os"

	"github.com/cockroachdb/errors/oserror"
	"github.com/cockroachdb/pebble/v2/vfs"
)

func segmentFS(fs vfs.FS) vfs.FS {
	if fs == nil {
		return vfs.Default
	}
	return fs
}

func syncSegmentFile(fs vfs.FS, f interface{ Sync() error }) error {
	if fs == nil {
		return syncFile(f)
	}
	return f.Sync()
}

func openSegmentReadOnly(fs vfs.FS, path string) (vfs.File, error) {
	return segmentFS(fs).Open(path)
}

func openSegmentReadWrite(fs vfs.FS, path string) (vfs.File, error) {
	return segmentFS(fs).OpenReadWrite(path, vfs.WriteCategoryUnspecified)
}

type segmentWriteFile interface {
	io.WriterAt
	io.Closer
	Sync() error
}

// createSegmentFileExclusive creates path, failing loudly if it already
// exists. This backs the tmp-file step of Patch/Rewrite. Both callers
// unlink any leftover tmp immediately before calling this (a crashed
// prior run's tmp is expected debris the rename never consumed, so it is
// safe to reclaim); the exclusive create is then the loud backstop for a
// tmp that reappears between the unlink and the create — which, given the
// orchestrator's rewrite lock serializes all Patch/Rewrite on a path,
// should be impossible, so ErrExist here means our concurrency assumption
// was violated and we must not silently overwrite.
//
// Production (fs == nil) uses a real O_CREATE|O_EXCL open so the
// exclusivity is atomic at the syscall boundary — a concurrent creator
// loses the race and one caller gets ErrExist. The strict in-memory
// vfs.FS used by the power-loss oracle tier has no exclusive-create
// primitive (vfs.FS exposes only Create, which truncates, and
// OpenReadWrite, which creates-if-missing), so that path emulates
// exclusivity with Stat-then-Create. That emulation is non-atomic, but
// the tier is single-threaded and deterministic, so no racer exists to
// exploit the gap; the explicit Stat still fails loud on an unexpected
// pre-existing tmp.
func createSegmentFileExclusive(fs vfs.FS, path string) (segmentWriteFile, error) {
	if fs == nil {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return nil, err
		}
		return f, nil
	}
	if _, err := fs.Stat(path); err == nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: os.ErrExist}
	} else if !oserror.IsNotExist(err) {
		return nil, err
	}
	return fs.Create(path, vfs.WriteCategoryUnspecified)
}

func removeSegmentFile(fs vfs.FS, path string) error {
	return segmentFS(fs).Remove(path)
}

func isSegmentNotExist(err error) bool {
	return os.IsNotExist(err) || oserror.IsNotExist(err)
}

func renameSegmentFile(fs vfs.FS, oldPath, newPath string) error {
	return segmentFS(fs).Rename(oldPath, newPath)
}

func statSegmentFile(fs vfs.FS, path string) (os.FileInfo, error) {
	return segmentFS(fs).Stat(path)
}

func syncParentDirFS(fs vfs.FS, path string, faults IOFaultInjector) error {
	sfs := segmentFS(fs)
	dir, err := sfs.OpenDir(sfs.PathDir(path))
	if err != nil {
		return fmt.Errorf("segment: open parent dir: %w", err)
	}
	defer func() { _ = dir.Close() }()
	if faults != nil {
		if err := faults.BeforeSegmentIO(path, IOOpSync); err != nil {
			return fmt.Errorf("segment: fsync parent dir: %w", err)
		}
	}
	if err := syncSegmentFile(fs, dir); err != nil {
		return fmt.Errorf("segment: fsync parent dir: %w", err)
	}
	return nil
}

type truncatingFile interface {
	Truncate(size int64) error
}

func truncateSegmentFile(_ vfs.FS, f vfs.File, size int64) error {
	tf, ok := f.(truncatingFile)
	if !ok {
		return fmt.Errorf("segment: truncate unsupported by filesystem file %T", f)
	}
	return tf.Truncate(size)
}
