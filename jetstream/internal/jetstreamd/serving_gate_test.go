package jetstreamd

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bluesky-social/space-sync/internal/testhttp"
	"github.com/bluesky-social/space-sync/jetstream/internal/endpoint"
	"github.com/bluesky-social/space-sync/jetstream/internal/subscribe"
	"github.com/bluesky-social/space-sync/jetstream/internal/xrpcapi"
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

func TestProtocolValidationCannotAdmitUntrackedRequestAfterPurgeFinishes(t *testing.T) {
	gate := NewServingGate()
	handler := gate.WrapValidated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("protocolVersion") != "2" {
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
	legacy := httptest.NewRecorder()
	handler.ServeHTTP(legacy, httptest.NewRequest(http.MethodGet, "/artifact", nil))
	require.Equal(t, http.StatusBadRequest, legacy.Code, "version rejection precedes readiness")
	modern := httptest.NewRecorder()
	handler.ServeHTTP(modern, httptest.NewRequest(http.MethodGet, "/artifact?protocolVersion=2", nil))
	require.Equal(t, http.StatusServiceUnavailable, modern.Code, "denied request cannot become an untracked artifact lease")
}

func TestSpacesDictionaryAvailableBeforeReadinessAndDuringPurge(t *testing.T) {
	t.Parallel()
	gate := NewServingGate()
	s := xrpcapi.New(xrpcapi.Config{
		Endpoints:               endpoint.Spaces,
		RequiredProtocolVersion: 2,
		Ready:                   gate.CheckReady,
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
			handler.ServeHTTP(artifact, httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint.Spaces.Path(endpoint.ListSegments)+"?protocolVersion=2", nil))
			require.Equal(t, http.StatusServiceUnavailable, artifact.Code)
		})
	}
}
