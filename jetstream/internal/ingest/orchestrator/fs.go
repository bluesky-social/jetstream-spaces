package orchestrator

import (
	"os"

	"github.com/cockroachdb/errors/oserror"
	"github.com/cockroachdb/pebble/v2/vfs"
)

func storageFS(fs vfs.FS) vfs.FS {
	if fs == nil {
		return vfs.Default
	}
	return fs
}

func statStorageFS(fs vfs.FS, path string) (os.FileInfo, error) {
	return storageFS(fs).Stat(path)
}

func isStorageNotExist(err error) bool {
	return os.IsNotExist(err) || oserror.IsNotExist(err)
}
