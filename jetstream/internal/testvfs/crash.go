// Package testvfs provides a crashable filesystem for durability tests.
package testvfs

import (
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2/vfs"
)

// FS wraps Pebble's crashable in-memory filesystem. SetIgnoreSyncs lets tests
// simulate writes whose sync calls appear to succeed but do not reach disk.
type FS struct {
	*vfs.MemFS
	ignoreSyncs atomic.Bool
}

func New() *FS {
	return &FS{MemFS: vfs.NewCrashableMem()}
}

func (fs *FS) SetIgnoreSyncs(ignore bool) {
	fs.ignoreSyncs.Store(ignore)
}

// CrashClone captures exactly the synced state at the instant it is called.
// It must be called before closing handles whose cleanup could sync more data.
func (fs *FS) CrashClone() *FS {
	return &FS{MemFS: fs.MemFS.CrashClone(vfs.CrashCloneCfg{})}
}

func (fs *FS) Unwrap() vfs.FS {
	return fs.MemFS
}

func (fs *FS) wrap(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return f, err
	}
	return &file{File: f, fs: fs}, nil
}

func (fs *FS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	return fs.wrap(fs.MemFS.Create(name, category))
}

func (fs *FS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	return fs.wrap(fs.MemFS.Open(name, opts...))
}

func (fs *FS) OpenReadWrite(name string, category vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return fs.wrap(fs.MemFS.OpenReadWrite(name, category, opts...))
}

func (fs *FS) OpenDir(name string) (vfs.File, error) {
	return fs.wrap(fs.MemFS.OpenDir(name))
}

func (fs *FS) ReuseForWrite(oldname, newname string, category vfs.DiskWriteCategory) (vfs.File, error) {
	return fs.wrap(fs.MemFS.ReuseForWrite(oldname, newname, category))
}

type file struct {
	vfs.File
	fs *FS
}

func (f *file) Sync() error {
	if f.fs.ignoreSyncs.Load() {
		return nil
	}
	return f.File.Sync()
}

func (f *file) SyncData() error {
	if f.fs.ignoreSyncs.Load() {
		return nil
	}
	return f.File.SyncData()
}

func (f *file) SyncTo(length int64) (bool, error) {
	if f.fs.ignoreSyncs.Load() {
		return false, nil
	}
	return f.File.SyncTo(length)
}

// Preserve the optional Flush method exposed by Pebble's in-memory files.
func (f *file) Flush() error {
	if flusher, ok := f.File.(interface{ Flush() error }); ok {
		return flusher.Flush()
	}
	return nil
}
