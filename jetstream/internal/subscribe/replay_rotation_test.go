package subscribe_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/store"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/subscribe"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// rotationSeamFS pauses the first active-file open after the writer range
// snapshot. observed closes once the reader sees the sealed file or open error.
type rotationSeamFS struct {
	vfs.FS
	ctx      context.Context
	target   string
	missing  bool
	reached  chan struct{}
	release  chan struct{}
	observed chan struct{}
	once     sync.Once
}

func (f *rotationSeamFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	first := false
	if name == f.target {
		f.once.Do(func() {
			first = true
			close(f.reached)
			select {
			case <-f.release:
			case <-f.ctx.Done():
			}
		})
	}
	if !first {
		return f.FS.Open(name, opts...)
	}
	if f.missing {
		close(f.observed)
		return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
	}
	file, err := f.FS.Open(name, opts...)
	if err != nil {
		close(f.observed)
		return nil, err
	}
	return &rotationSeamFile{File: file, observed: f.observed}, nil
}

type rotationSeamFile struct {
	vfs.File
	observed chan struct{}
}

func (f *rotationSeamFile) Close() error {
	err := f.File.Close()
	close(f.observed)
	return err
}

func TestWalkFromCursor_SealedActiveFileWaitsForManifestPublication(t *testing.T) {
	t.Parallel()
	for _, missing := range []bool{false, true} {
		name := "sealed-header"
		if missing {
			name = "missing-file"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			dir := t.TempDir()
			segDir := filepath.Join(dir, "segments")
			require.NoError(t, os.MkdirAll(segDir, 0o755))
			st, err := store.Open(dir, store.NewMetrics(prometheus.NewRegistry()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = st.Close() })
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			m, err := manifest.Open(manifest.Options{SegmentsDir: segDir, Logger: logger})
			require.NoError(t, err)
			require.NoError(t, m.Wait(ctx))

			sealed := make(chan struct{})
			publish := make(chan struct{})
			published := make(chan struct{})
			releasePublish := sync.OnceFunc(func() { close(publish) })
			w, err := ingest.Open(ingest.Config{
				SegmentsDir:       segDir,
				Store:             st,
				MaxEventsPerBlock: 4,
				MaxSegmentBytes:   1 << 20, // ForceRotate alone drives the seam.
				Logger:            logger,
				Metrics:           ingest.NewMetrics(prometheus.NewRegistry()),
				OnAfterSeal: func(idx uint64, path string) error {
					if idx == 0 {
						close(sealed)
						select {
						case <-publish:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					if err := m.OnSegmentSealed(idx, path); err != nil {
						return err
					}
					if idx == 0 {
						close(published)
					}
					return nil
				},
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = w.Close() })

			fs := &rotationSeamFS{
				FS:       vfs.Default,
				ctx:      ctx,
				target:   filepath.Join(segDir, ingest.SegmentFilename(0)),
				missing:  missing,
				reached:  make(chan struct{}),
				release:  make(chan struct{}),
				observed: make(chan struct{}),
			}
			releaseOpen := sync.OnceFunc(func() { close(fs.release) })
			var workers sync.WaitGroup
			t.Cleanup(func() {
				releaseOpen()
				releasePublish()
				cancel()
				workers.Wait()
			})
			wait := func(ch <-chan struct{}, state string) {
				t.Helper()
				select {
				case <-ch:
				case <-ctx.Done():
					t.Fatalf("waiting for %s: %v", state, ctx.Err())
				}
			}

			for range 8 {
				appendReplayEvent(t, w, "did:plc:seam")
			}
			floor := w.ReadLog().FloorSeq()
			require.Equal(t, uint64(9), floor)
			require.Equal(t, uint64(0), w.ActiveIndex())

			var emitted []uint64
			var retries int
			prematureRetry := make(chan uint64, 2)
			walkDone := make(chan error, 1)
			workers.Go(func() {
				walkDone <- subscribe.WalkFromCursor(ctx, subscribe.WalkInput{
					StartSeq: 1,
					StopSeq:  floor,
					Manifest: m,
					Writer:   w,
					FS:       fs,
					OnSeamRetry: func(seq uint64) {
						retries++
						select {
						case <-published:
						default:
							prematureRetry <- seq
						}
					},
				}, func(e *subscribe.Entry) error {
					emitted = append(emitted, e.Event.Seq)
					return nil
				})
			})
			wait(fs.reached, "active-file range snapshot")
			rotateDone := make(chan error, 1)
			workers.Go(func() { rotateDone <- w.ForceRotate(ctx) })
			wait(sealed, "finalized header before manifest publication")
			releaseOpen()
			wait(fs.observed, "reader observing the rotation seam")

			// The channels force a range snapshot before sealing, then a reader
			// open after sealing while publication still holds the writer lock.
			// The bounded observation below checks that no retry escapes that
			// lock; it does not establish the interleaving by sleeping.
			select {
			case seq := <-prematureRetry:
				t.Fatalf("retried seq %d before the sealed segment was published", seq)
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			releasePublish()
			select {
			case err := <-rotateDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-walkDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, 1, retries)
			require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8}, emitted)
		})
	}
}
