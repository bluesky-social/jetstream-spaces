package testvfs

import (
	"io"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
)

func TestCrashClonePreservesOnlySyncedData(t *testing.T) {
	t.Parallel()

	for _, syncFile := range []struct {
		name string
		sync func(vfs.File) error
	}{
		{name: "sync", sync: vfs.File.Sync},
		{name: "sync data", sync: vfs.File.SyncData},
	} {
		t.Run(syncFile.name, func(t *testing.T) {
			t.Parallel()
			fs := New()
			require.Same(t, fs.MemFS, vfs.Root(fs))
			require.NoError(t, fs.MkdirAll("/data", 0o755))
			root, err := fs.OpenDir("/")
			require.NoError(t, err)
			require.NoError(t, root.Sync())
			require.NoError(t, root.Close())

			f, err := fs.Create("/data/file", vfs.WriteCategoryUnspecified)
			require.NoError(t, err)
			_, err = f.WriteAt([]byte("saved"), 0)
			require.NoError(t, err)
			require.NoError(t, f.Sync())
			dir, err := fs.OpenDir("/data")
			require.NoError(t, err)
			require.NoError(t, dir.Sync())
			require.NoError(t, dir.Close())

			fs.SetIgnoreSyncs(true)
			_, err = f.WriteAt([]byte("lost!"), 0)
			require.NoError(t, err)
			require.NoError(t, syncFile.sync(f))
			crashed := fs.CrashClone()
			require.NoError(t, f.Close())

			recovered, err := crashed.Open("/data/file")
			require.NoError(t, err)
			got, err := io.ReadAll(recovered)
			require.NoError(t, err)
			require.NoError(t, recovered.Close())
			require.Equal(t, "saved", string(got))
		})
	}
}
