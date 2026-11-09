package jetstream

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/stretchr/testify/require"
)

func TestProviderArtifactFailureIsNotTerminal(t *testing.T) {
	t.Parallel()
	for _, provider := range providerCases() {
		t.Run(provider.name, func(t *testing.T) {
			t.Parallel()
			frame, err := segment.EncodeBlockFrameVersion([]segment.Event{makeCreate(t, 2, "did:plc:a", "app.bsky.feed.post", "two")}, 1)
			require.NoError(t, err)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case provider.prefix + "planSnapshot":
					w.Header().Set(protocolVersionHeader, "2")
					_, _ = fmt.Fprint(w, `{"plannedThroughSeq":2,"sealedTipSeq":2,"segments":[{"name":"missing.jss","index":0,"checksum":"aaaaaaaaaaaaaaaa","formatVersion":1,"minSeq":1,"maxSeq":1,"mode":"blocks","blocks":[{"first":0,"last":0}]},{"name":"good.jss","index":1,"checksum":"bbbbbbbbbbbbbbbb","formatVersion":1,"minSeq":2,"maxSeq":2,"mode":"blocks","blocks":[{"first":0,"last":0}]}],"stats":{"segmentsExamined":2,"segmentsMatched":2,"blocksMatched":2,"entries":2}}`)
				case provider.prefix + "getBlock":
					if r.URL.Query().Get("segment") == "missing.jss" {
						writeXRPCError(w, http.StatusNotFound, "SegmentNotFound")
						return
					}
					w.Header().Set(protocolVersionHeader, "2")
					w.Header().Set(formatVersionHeader, "1")
					_, _ = w.Write(frame)
				default:
					t.Errorf("unexpected provider request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			options := append([]Option{WithAfterSeq(0), WithSnapshotOnly(), WithProgress(), WithBatchSize(1), WithMaxDownloadAttempts(1)}, provider.options...)
			client, err := Subscribe(srv.URL, options...)
			require.NoError(t, err)
			defer func() { _ = client.Close() }()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var failures []error
			var cursors []uint64
			for batch, err := range client.Events(ctx) {
				if err != nil {
					failures = append(failures, err)
					continue
				}
				_, covered := batch.Progress()
				require.False(t, covered, "a missing artifact must block later coverage")
				cursors = append(cursors, batch.LastCursor())
			}
			require.Equal(t, []uint64{2}, cursors)
			require.Len(t, failures, 1)
			require.False(t, errors.Is(failures[0], ErrFatal))
			var rpcErr *xrpc.Error
			require.ErrorAs(t, failures[0], &rpcErr)
			require.Equal(t, "SegmentNotFound", rpcErr.Name)
			require.Equal(t, http.StatusNotFound, rpcErr.StatusCode)
			u, err := url.Parse(srv.URL)
			require.NoError(t, err)
			require.Equal(t, u.Host, rpcErr.Host)
		})
	}
}

type failingProviderTransport struct{ err error }

func (t failingProviderTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, t.err }

func TestProviderNetworkCauseSurvivesTerminalPlanFailure(t *testing.T) {
	t.Parallel()
	for _, provider := range providerCases() {
		t.Run(provider.name, func(t *testing.T) {
			t.Parallel()
			cause := &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}
			options := append([]Option{WithAfterSeq(0), WithSnapshotOnly(), WithMaxDownloadAttempts(1), WithHTTPClient(&http.Client{Transport: failingProviderTransport{err: cause}})}, provider.options...)
			client, err := Subscribe("https://jetstream.example", options...)
			require.NoError(t, err)
			defer func() { _ = client.Close() }()
			var failures []error
			for batch, err := range client.Events(t.Context()) {
				require.Nil(t, batch)
				failures = append(failures, err)
			}
			require.Len(t, failures, 1)
			require.ErrorIs(t, failures[0], ErrFatal)
			require.ErrorIs(t, failures[0], cause)
			var network net.Error
			require.ErrorAs(t, failures[0], &network)
			require.True(t, network.Timeout())
		})
	}
}
