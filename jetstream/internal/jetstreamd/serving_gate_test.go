package jetstreamd

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream-spaces/internal/testhttp"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/endpoint"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/xrpcapi"
	"github.com/stretchr/testify/require"
)

func TestServingPurgeCancelsAndDrainsStalledArtifactWrites(t *testing.T) {
	gate := NewServingGate()
	gate.SetReady(true)
	entered := make(chan struct{})
	exited := make(chan struct{})
	server := httptest.NewServer(gate.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		defer close(exited)
		chunk := make([]byte, 64<<10)
		for {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	})))
	defer server.Close()
	connection, err := net.Dial("tcp", server.Listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = connection.Close() }()
	_, err = connection.Write([]byte("GET /xrpc/network.bsky.jetstream.getSegment HTTP/1.1\r\nHost: archive\r\n\r\n"))
	require.NoError(t, err)
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, gate.BeginPurge(ctx), "cancelled artifact request must not retain a readable old inode")
	<-exited
	require.False(t, gate.Ready())
	gate.EndPurge()
	require.True(t, gate.Ready())
}

func TestServingPurgeFailureStaysClosedUntilExplicitCompletion(t *testing.T) {
	t.Parallel()

	gate := NewServingGate()
	gate.SetReady(true)
	entered := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	server := httptest.NewServer(gate.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-release; close(exited) })))
	defer server.Close()
	connection, err := net.Dial("tcp", server.Listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = connection.Close() }()
	_, err = connection.Write([]byte("GET /artifact HTTP/1.1\r\nHost: archive\r\n\r\n"))
	require.NoError(t, err)
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = gate.BeginPurge(ctx)
	require.True(t, errors.Is(err, context.Canceled))
	require.False(t, gate.Ready(), "failed drain is not evidence that copied payloads are safe to serve")
	response, err := testhttp.Client(t).Get(server.URL + "/another-artifact")
	require.NoError(t, err)
	_ = response.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	close(release)
	<-exited
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, gate.BeginPurge(ctx))
	gate.EndPurge()
	require.True(t, gate.Ready())
}

func TestRequestValidationCannotAdmitUntrackedRequestAfterPurgeFinishes(t *testing.T) {
	gate := NewServingGate()
	handler := gate.WrapValidated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("name") == "" {
			http.Error(w, "InvalidRequest", http.StatusBadRequest)
			return
		}
		// A purge completing between outer admission and inner validation must
		// not allow this untracked request to start reading artifacts.
		gate.SetReady(true)
		if err := gate.CheckReady(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	invalid := httptest.NewRecorder()
	handler.ServeHTTP(invalid, httptest.NewRequest(http.MethodGet, "/artifact", nil))
	require.Equal(t, http.StatusBadRequest, invalid.Code, "request validation precedes readiness")
	valid := httptest.NewRecorder()
	handler.ServeHTTP(valid, httptest.NewRequest(http.MethodGet, "/artifact?name=segment", nil))
	require.Equal(t, http.StatusServiceUnavailable, valid.Code, "denied request cannot become an untracked artifact lease")
}

func TestSpacesDictionaryAvailableBeforeReadinessAndDuringPurge(t *testing.T) {
	t.Parallel()
	gate := NewServingGate()
	s := xrpcapi.New(xrpcapi.Config{
		Endpoints: endpoint.Spaces,
		Ready:     gate.CheckReady,
		Dictionary: xrpcapi.DictionaryConfig{
			ID:    subscribe.DictionaryV2ID,
			Bytes: subscribe.DictionaryV2(),
		},
	})
	handler := gate.Wrap(s.Handler())
	for _, phase := range []string{"recovery", "purge"} {
		t.Run(phase, func(t *testing.T) {
			if phase == "purge" {
				gate.SetReady(true)
				require.NoError(t, gate.BeginPurge(t.Context()))
			}
			dict := httptest.NewRecorder()
			handler.ServeHTTP(dict, httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint.Spaces.Path(endpoint.GetZstdDictionary), nil))
			require.Equal(t, http.StatusOK, dict.Code)
			require.Equal(t, subscribe.DictionaryV2(), dict.Body.Bytes())
			artifact := httptest.NewRecorder()
			handler.ServeHTTP(artifact, httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint.Spaces.Path(endpoint.ListSegments), nil))
			require.Equal(t, http.StatusServiceUnavailable, artifact.Code)
		})
	}
}
