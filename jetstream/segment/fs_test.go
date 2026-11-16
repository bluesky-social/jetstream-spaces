package segment

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
)

func TestCreateSegmentFileExclusive(t *testing.T) {
	t.Parallel()

	t.Run("filesystem", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "segment.tmp")
		const writers = 8
		start := make(chan struct{})
		results := make(chan error, writers)
		for range writers {
			go func() {
				<-start
				f, err := createSegmentFileExclusive(nil, path)
				if err == nil {
					_, err = f.WriteAt([]byte("created"), 0)
					if closeErr := f.Close(); err == nil {
						err = closeErr
					}
				}
				results <- err
			}()
		}
		close(start)

		created := 0
		for range writers {
			err := <-results
			if err == nil {
				created++
			} else {
				require.ErrorIs(t, err, os.ErrExist)
			}
		}
		require.Equal(t, 1, created)
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "created", string(got))
	})

	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		fs := vfs.NewMem()
		f, err := createSegmentFileExclusive(fs, "/segment.tmp")
		require.NoError(t, err)
		_, err = f.WriteAt([]byte("created"), 0)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		_, err = createSegmentFileExclusive(fs, "/segment.tmp")
		require.ErrorIs(t, err, os.ErrExist)
		f2, err := fs.Open("/segment.tmp")
		require.NoError(t, err)
		got, err := io.ReadAll(f2)
		require.NoError(t, err)
		require.NoError(t, f2.Close())
		require.Equal(t, "created", string(got))
	})
}
